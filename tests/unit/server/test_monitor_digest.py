"""The digest covers the original bytes across update and transport boundaries."""

import hashlib

import pytest

from takler.server import full_snapshot as snapshots
from takler.server import monitor_codec as codec


@pytest.mark.parametrize("length", [0, 1, 2047, 2048, 2049, 4094, 4095, 65536])
def test_digest_updates_are_bounded_and_byte_exact(length):
    data = ("候选☀".encode() * (length // 3 + 1))[:length]
    chunks = []

    class Collector:
        @staticmethod
        def update(part):
            chunks.append(part)

    snapshots._update_digest(Collector(), data)
    assert b"".join(chunks) == data
    assert all(len(block) < 2048 for block in chunks)
    if length < 2048:
        assert len(chunks) == 1 and chunks[0] is data
    else:
        assert all(
            isinstance(block, memoryview) and block.obj is data for block in chunks
        )
    digest = hashlib.sha256(b"prefix")
    snapshots._update_digest(digest, data)
    digest.update(b"\n")
    assert digest.digest() == hashlib.sha256(b"prefix" + data + b"\n").digest()


def test_record_digest_spans_inline_pages_and_blob_boundaries():
    sizes = [2047, 2048, 2049, codec.PAGE_PAYLOAD, codec.PAGE_PAYLOAD + 1, 1]
    records = [bytes([i + 65]) * (n - 1) + b"\n" for i, n in enumerate(sizes)]
    original = b"".join(records)
    charges = []
    encoded = codec.assemble(iter(records), reserve=charges.append)
    assert b"".join(page.data for page in encoded.pages) == original
    assert [p.count for p in encoded.pages] == [3, 1, 1, 1]
    assert [p.blob is not None for p in encoded.pages] == [False, False, True, False]
    assert encoded.pages[2].blob.sha256 == hashlib.sha256(records[4]).hexdigest()
    assert encoded.proof.sha256 == hashlib.sha256(original).hexdigest()
    assert encoded.proof.size == len(original)
    assert encoded.proof.count == len(sizes)
    assert charges == [sum(sizes[:i]) for i in range(1, len(sizes) + 1)]
