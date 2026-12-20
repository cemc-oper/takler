"""Fixed Python and Go recovery vectors, independent of the legacy contracts."""

import json
from pathlib import Path

import pytest

from takler.client.exit_code import exit_code_for_error_code
from takler.protocol import recovery_v1 as r
from takler.protocol.wire import WireError
from takler.server import auth
from takler.server.protocol import recovery_adapter as adapter, takler_pb2 as pb

ROOT = Path(__file__).parents[3]
CONTRACT = json.loads(
    (ROOT / "tests/protocol/fixtures/recovery_v1_vectors.json").read_bytes()
)
CASES = CONTRACT["cases"]
EXAMPLES = {c["id"]: c["raw"].encode() for c in CASES if c["valid"]}


@pytest.mark.parametrize("case", CASES, ids=lambda c: c["id"])
def test_shared_document_and_both_transports(case):
    raw = case["raw"].encode().ljust(case.get("pad", 0))
    request = case["request"]
    message = pb.RecoveryDocumentPayload(json=raw)
    if not case["valid"]:
        with pytest.raises(WireError):
            r.decode(raw, request=request)
        with pytest.raises(WireError):
            adapter.from_pb2(message, request=request)
        return
    document = r.decode(raw, request=request)
    assert r.decode(r.encode(document), request=request) == document
    assert (
        adapter.from_pb2(
            adapter.to_pb2(document), request=request, expected=document.op
        )
        == document
    )
    assert adapter.from_pb2(message, request=request) == document
    if "exit" in case:
        assert exit_code_for_error_code(document.flag) == case["exit"]
        assert document == r.failure(document.code)
    with pytest.raises(WireError):
        r.decode(raw, request=not request)
    with pytest.raises(WireError):
        r.decode(raw, request=request, expected="not_this_method")


def test_frozen_schema_capabilities_routes_and_permissions():
    assert r.contract() == json.loads(
        (ROOT / "src/takler/protocol/recovery_v1_schema.json").read_bytes()
    )
    assert CONTRACT["http"]["prefix"] == r.PREFIX
    assert CONTRACT["methods"] == r.METHODS
    service = pb.DESCRIPTOR.services_by_name["TaklerRecovery"]
    assert set(service.methods_by_name) == set(r.METHODS.values())
    assert {f"/{service.full_name}/{method.name}" for method in service.methods} == set(
        auth.RECOVERY_PRIVILEGE_BY_METHOD
    )
    assert all(
        method.input_type == method.output_type == pb.RecoveryDocumentPayload.DESCRIPTOR
        for method in service.methods
    )
    for path in auth.RECOVERY_PRIVILEGE_BY_METHOD:
        assert (
            path not in auth.PRIVILEGE_BY_METHOD
            and path not in auth.QUERY_PRIVILEGE_BY_METHOD
        )
        assert auth.privilege_for_method(path) == auth.PrivilegeLevel.OPERATOR
    assert "cancel" not in r.BASE_OPERATIONS
    supported = r.decode(EXAMPLES["supported"], request=False)
    r.insist_supported(supported, "confirm")
    with pytest.raises(WireError, match="unsupported"):
        r.insist_supported(supported, "cancel")


@pytest.mark.parametrize(
    "request_id,reply_id",
    [
        ("capabilities", "supported"),
        ("inspect", "inventory"),
        ("resolve", "resolved"),
        ("confirm", "approved"),
        ("cancel", "accepted"),
        ("operation", "settled"),
        ("operation", "unresolved"),
    ],
)
def test_corresponding_reply(request_id, reply_id):
    req = r.decode(EXAMPLES[request_id], request=True)
    assert r.response_to(req, EXAMPLES[reply_id]) == r.decode(
        EXAMPLES[reply_id], request=False
    )
    with pytest.raises(WireError):
        r.response_to(
            req, EXAMPLES["inventory" if request_id != "inspect" else "supported"]
        )
    with pytest.raises(WireError):
        r.response_to(
            req,
            r.encode(
                r.failure("invalid_request", "a" * 8 + "-aaaa-aaaa-aaaa-" + "a" * 12)
            ),
        )


def test_never_emit_mutated_or_unrelated_decisions():
    req = r.decode(EXAMPLES["resolve"], request=True)
    with pytest.raises(WireError):
        r.encode(req.model_copy(update={"item": "*"}))
    with pytest.raises(WireError):
        r.encode(r.Selection(**json.loads(EXAMPLES["inventory"])["selected"]))
    for field, value in (("operation", req.session), ("session", req.operation)):
        with pytest.raises(WireError, match="unrelated_reply"):
            r.response_to(
                req,
                json.dumps(
                    dict(json.loads(EXAMPLES["resolved"]), **{field: value})
                ).encode(),
            )
    with pytest.raises(WireError):
        r.response_to(req, EXAMPLES["approved"])
    with pytest.raises(WireError):
        r.decode(b"\xff", request=False)
