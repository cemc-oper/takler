"""Launch the installed candidate from a private scenario environment."""

from importlib.metadata import version
import os
from pathlib import Path
import runpy
import sys


def main():
    if "TAKLER_CORE_BACKEND" in os.environ:
        raise RuntimeError("the default-owner check requires an unset backend")
    import takler
    import takler_core_native as native
    import takler_summary_kernel as summary
    from takler.server import scheduler
    from takler.server.cli import main as serve

    site = Path(sys.prefix).resolve()
    modules = (takler, native.takler_core_native, summary.takler_summary_kernel)
    files = [Path(module.__file__).resolve().relative_to(site) for module in modules]
    print("candidate", version("takler"), native.SERVICE_API, site, *files, flush=True)

    service_core = scheduler.ServiceCore

    def checked(bunch):
        backend = service_core(bunch)
        if (
            backend.native is not native
            or backend.state_owner != "takler_core_native.LiveCore"
        ):
            raise RuntimeError("scenario did not attach the installed Rust core")
        print("owner", backend.name, backend.state_owner, flush=True)
        return backend

    scheduler.ServiceCore = checked
    if sys.argv[1:2] == ["--sample"]:
        del sys.argv[1]
        runpy.run_path(str(Path(__file__).with_name("observe.py")))["install"]()
    return serve()


if __name__ == "__main__":
    sys.exit(main())
