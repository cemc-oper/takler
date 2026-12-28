"""Read-only checks for synchronous control-command logging.

Unknown configurations use full effect evidence. Never call a filter, a
formatter or a user-provided equality method to decide eligibility.
"""

import io
import sys

from takler._run_effect import matches_class


def original(value, cls, members, *, allowed=()):
    return (
        type(value) is cls
        and matches_class(cls, members)
        and (vars(value).keys() & members.keys()) <= set(allowed)
    )


def console_stream(stream):
    """Only the builtin console or an unmodified in-memory text stream."""
    if stream is not sys.stderr:
        return False
    if type(stream) is io.StringIO:
        return not vars(stream)
    if type(stream) is not io.TextIOWrapper or not vars(stream).keys() <= {"mode"}:
        return False
    buffer = stream.buffer
    if type(buffer) is io.BufferedWriter and not vars(buffer):
        buffer = buffer.raw
    return type(buffer) is io.FileIO and vars(buffer).keys() <= {"name"}
