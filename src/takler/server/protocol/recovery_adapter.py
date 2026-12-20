"""The sole protobuf carrier for operator requests and replies."""

from takler.protocol import recovery_v1
from takler.server.protocol import takler_pb2


def to_pb2(document: recovery_v1.Document) -> takler_pb2.RecoveryDocumentPayload:
    return takler_pb2.RecoveryDocumentPayload(json=recovery_v1.encode(document))


def from_pb2(
    message: takler_pb2.RecoveryDocumentPayload, *, request: bool, expected=None
):
    return recovery_v1.decode(message.json, request=request, expected=expected)
