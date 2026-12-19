"""Read regular files through pinned directories. Never follow a symlink."""

from contextlib import contextmanager
import errno
import hashlib
import os
from pathlib import Path
import stat

from takler.tasks.shell.shell_render import MAX_TEMPLATE_BYTES

from ._definition import PATHS, _require
from ._report import Issue


def _absolute(value) -> Path:
    _require(value, str, *PATHS)
    if not str(value) or "\0" in str(value):
        raise Issue("invalid_path")
    path = Path(value).absolute()
    if ".." in path.parts or path.anchor != os.sep:
        raise Issue("outside_roots")
    return path


@contextmanager
def _directory(path):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(os.sep, flags)
    try:
        for part in path.parts[1:]:
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _read(path):
    try:
        with _directory(path.parent) as directory:
            before = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
            if not stat.S_ISREG(before.st_mode):
                raise Issue("unsafe_file")
            if before.st_size > MAX_TEMPLATE_BYTES:
                raise Issue("template_too_large")
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            fd = os.open(path.name, flags, dir_fd=directory)
            try:
                actual = os.fstat(fd)
                if not stat.S_ISREG(actual.st_mode) or not os.path.samestat(
                    before, actual
                ):
                    raise Issue("unsafe_file")
                with open(fd, "rb", closefd=False) as stream:
                    content = stream.read(MAX_TEMPLATE_BYTES + 1)
                if len(content) > MAX_TEMPLATE_BYTES:
                    raise Issue("template_too_large")
                after = os.fstat(fd)
                if (
                    len(content) != actual.st_size
                    or after.st_mtime_ns != actual.st_mtime_ns
                ):
                    raise Issue("source_changed", unverified=True)
                return (actual.st_dev, actual.st_ino), content
            finally:
                os.close(fd)
    except FileNotFoundError:
        raise Issue("missing_file") from None
    except (ValueError, UnicodeError):
        raise Issue("invalid_path") from None
    except OSError as exc:
        code = (
            "unsafe_file"
            if exc.errno in (errno.ELOOP, errno.ENOTDIR)
            else "unreadable_file"
        )
        raise Issue(code) from None


class Sources:
    def __init__(self, roots, definition_sha256):
        if (
            os.name != "posix"
            or not hasattr(os, "O_NOFOLLOW")
            or os.open not in os.supports_dir_fd
        ):
            raise Issue("unsupported_platform", unverified=True)
        if type(roots) is not tuple and type(roots) is not list:
            roots = (roots,)
        if not roots:
            raise Issue("missing_root")
        self.roots = tuple(_absolute(root) for root in roots)
        self._digest = hashlib.sha256(definition_sha256.encode("ascii"))
        for path in self.roots:
            self._record(str(path).encode())
        for root in self.roots:
            try:
                with _directory(root):
                    pass
            except OSError:
                raise Issue("unsafe_root") from None

    def _record(self, data):
        self._digest.update(len(data).to_bytes(8, "big"))
        self._digest.update(data)

    @property
    def digest(self):
        return self._digest.hexdigest()

    def checked(self, path):
        resolved = _absolute(path)
        if not any(resolved.is_relative_to(root) for root in self.roots):
            raise Issue("outside_roots")
        return resolved

    def read(self, name, directories):
        relative = Path(name)
        if not relative.parts or relative.is_absolute() or ".." in relative.parts:
            raise Issue("outside_roots")
        for directory in directories:
            path = self.checked(directory / relative)
            try:
                identity, raw = _read(path)
            except Issue as exc:
                if exc.code == "missing_file":
                    continue
                raise
            self._record(str(path).encode())
            self._record(raw)
            try:
                return identity, raw.decode("utf-8"), len(raw)
            except UnicodeError:
                raise Issue("invalid_encoding") from None
        raise Issue("missing_file")
