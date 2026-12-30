"""Ordered, scoped observations. Only an explicit ack advances a reader."""

from __future__ import annotations

from collections.abc import Callable, Iterator

from .snapshot import Snapshot


class WatchReset(RuntimeError):
    """The reader needs a new authorization and a complete baseline."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(f"rebuild the watch ({reason})")


class Watch:
    """One cursor shared by the reader and its reconnecting clients."""

    def __init__(
        self,
        token: str,
        read: Callable,
        release: Callable | None = None,
        *,
        after: str | None = None,
    ):
        self._token = token
        self._read = read
        self._release = release
        self._after = after

    @property
    def token(self) -> str:
        """Delegate reads and acknowledgements for this scope only."""
        if self._token is None:
            raise RuntimeError("watch is closed")
        return self._token

    @property
    def cursor(self) -> str | None:
        """The last batch acknowledged from this client."""
        return self._after

    def __enter__(self):
        if self._token is None:
            raise RuntimeError("watch is closed")
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            self.close()
        except Exception as error:
            if exc is None:
                raise
            exc.add_note(f"watch release also failed ({type(error).__name__})")

    def close(self):
        """Release the lease as a manager, or forget the delegated token."""
        if self._token is not None and self._release is not None:
            self._release(self._token)
        self._token = None

    def _request(self, kind, **fields):
        try:
            item = self._read(self.token, {"kind": kind, **fields})
        except RuntimeError as exc:
            if str(exc) == "watch unavailable":
                raise WatchReset("unavailable") from exc
            raise
        if item.get("state") == "rebuild":
            raise WatchReset(item["reason"])
        return item

    def poll(self) -> WatchBatch | None:
        """Fetch or repeat the next batch, or return None when caught up."""
        r = self._request("poll", after=self._after)
        if r.get("after") != self._after:
            raise RuntimeError("wrong watch position")
        if r["state"] == "unchanged":
            return None
        if r["state"] != "batch" or not r["batch"]:
            raise RuntimeError("invalid watch batch")
        return WatchBatch(self, r)

    def ack(self, batch_id: str) -> str:
        """Repeat with the original ID if the acknowledgement reply is lost."""
        answer = self._request("ack", batch=batch_id)
        if answer.get("state") != "acked" or answer.get("after") != batch_id:
            raise RuntimeError("inconsistent watch acknowledgement")
        self._after = batch_id
        return batch_id


class WatchBatch:
    """One full baseline or a set of changed rows, frozen until acknowledgement."""

    def __init__(self, watch: Watch, header: dict):
        self._watch = watch
        self._id = header["batch"]
        initial = self.initial = header["initial"]
        self.changed = header["changed"]
        self.service = header["service"]
        self.service_changed = header["service_changed"]

        def page(batch, start, limit):
            reply = watch._request("page", batch=batch, start=start, limit=limit)
            if reply.get("batch") != batch:
                raise RuntimeError("wrong watch batch")
            if not initial and len(reply.get("hints", ())) != len(reply["rows"]):
                raise RuntimeError("missing change hints")
            return reply

        def detail(batch, path, start, limit):
            return watch._request(
                "detail", batch=batch, path=path, start=start, limit=limit
            )

        self._view = Snapshot(self._id, header["stamp"], page, detail=detail)

    @property
    def id(self) -> str:
        return self._id

    @property
    def stamp(self) -> dict:
        return self._view.stamp

    def page(self, start: int = 0, limit: int = 256) -> dict:
        return self._view.page(start, limit)

    def pages(self, *, start: int = 0, limit: int = 256) -> Iterator[dict]:
        return self._view.pages(start=start, limit=limit)

    def __iter__(self) -> Iterator[dict]:
        return iter(self._view)

    def detail(self, node) -> dict:
        return self._view.detail(node)

    def detail_chunk(self, node, *, start: int = 0, limit: int = 65536) -> dict:
        return self._view.detail_chunk(node, start=start, limit=limit)

    def ack(self) -> str:
        """Acknowledge only after installing the entire batch."""
        return self._watch.ack(self._id)
