"""Time one child from a small, fresh Linux parent.

Linux can include the fork parent's resident size in wait4's peak. Run this
launcher in a separate interpreter, especially when serving a large tree.
"""

import ctypes
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def run_command(command):
    with open("/proc/self/status") as stream:
        floor = int(
            next(line for line in stream if line.startswith("VmRSS:")).split()[1]
        )
    # Some standalone CPython builds omit os.pidfd_open on Linux.
    pidfd_open = ctypes.CDLL(None, use_errno=True).pidfd_open
    pidfd_open.argtypes = (ctypes.c_int, ctypes.c_uint)
    pidfd_open.restype = ctypes.c_int
    begin = now()
    with subprocess.Popen(command) as child:
        try:
            # wait4 supplies this command's own peak RSS, including process exit.
            pidfd = pidfd_open(child.pid, 0)
            if pidfd < 0:
                code = ctypes.get_errno()
                raise OSError(code, os.strerror(code))
            try:
                if not select.select([pidfd], [], [], 90)[0]:
                    raise TimeoutError("Summary command timed out")
            finally:
                os.close(pidfd)
            pid, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
            end = now()
        except BaseException:
            child.kill()
            raise
    return dict(
        pid=pid,
        launcher_kib=floor,
        begin=begin,
        end=end,
        wall_ns=end - begin,
        cpu_s=usage.ru_utime + usage.ru_stime,
        rss_kib=usage.ru_maxrss,
        exit=child.returncode,
    )


if __name__ == "__main__":
    path = Path(sys.argv[1])
    record = run_command(sys.argv[2:])
    with path.open("x") as out:
        json.dump(record, out)
    sys.exit(record["exit"] if record["exit"] >= 0 else 1)
