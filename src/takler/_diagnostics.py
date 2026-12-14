"""Render failure details without exposing credentials or traceback source."""

import os
import re
import traceback


_CREDENTIAL = re.compile(
    r"""(?ix)
    (\b(?:takler[_-](?:pass|secret)|job_password|password|secret|authorization|token)
    ["']?\s*[:=]\s*(?:(?:bearer|basic)\s+)?)
    (?:"[^"]*"|'[^']*'|[^\s,;]+)
    """
)


def redact_credentials(text: str, *secrets: str | None) -> str:
    """Remove known values and labelled fields before formatting a diagnostic."""
    values = (
        *secrets,
        os.environ.get("TAKLER_PASS"),
        os.environ.get("TAKLER_SECRET"),
    )
    for secret in sorted(filter(None, values), key=len, reverse=True):
        text = text.replace(secret, "<redacted>")
    return _CREDENTIAL.sub(r"\1<redacted>", text)


def trace_locations(exc: BaseException) -> str:
    """Report code locations only. Source, variables and chained errors can contain input."""
    lines = ["Traceback (most recent call last)"]
    for frame, line in traceback.walk_tb(exc.__traceback__):
        code = frame.f_code
        lines.append(f"  {os.path.basename(code.co_filename)}:{line} in {code.co_name}")
    return "\n".join(lines)
