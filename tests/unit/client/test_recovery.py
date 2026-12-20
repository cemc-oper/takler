"""Do not transmit a decision before negotiating and checking its exact target."""

import json
from pathlib import Path

import pytest

from takler.client import TaklerServiceClient
from takler.exceptions import InvalidRequestError, ServerResponseError


EXAMPLES = {
    row["id"]: json.loads(row["raw"])
    for row in json.loads(
        (
            Path(__file__).parents[2] / "protocol/fixtures/recovery_v1_vectors.json"
        ).read_bytes()
    )["cases"]
    if row["valid"]
}


@pytest.fixture
def receiver(monkeypatch):
    messages = []
    response = [EXAMPLES["supported"].copy()]

    def send(transport, request, raw, credentials):
        messages.append(json.loads(raw))
        return json.dumps(response.pop(0)).encode()

    monkeypatch.setattr("takler.client.recovery._grpc", send)
    api = TaklerServiceClient().recovery
    args = {k: v for k, v in EXAMPLES["confirm"].items() if k not in ("op", "version")}
    return api, messages, response, args


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        (dict(operations=["capabilities"], access="disabled"), "forbidden"),
        (dict(operations=["capabilities"]), "unsupported"),
        (dict(request_bytes=1), "oversize"),
        (dict(instance="11111111-1111-1111-1111-111111111111"), "stale_session"),
    ],
)
def test_no_write_after_incompatible_handshake(receiver, overrides, reason):
    api, messages, response, args = receiver
    response[0].update(overrides)
    assert api.confirm(**args).code == reason
    assert messages == [EXAMPLES["capabilities"]]


def test_unrelated_decision_and_bad_identity(receiver):
    api, messages, response, args = receiver
    for key in ("revision", "session", "operation", "evidence"):
        with pytest.raises(InvalidRequestError):
            api.confirm(**{**args, key: "invalid"})
    assert not messages
    response.append(EXAMPLES["resolved"])
    with pytest.raises(ServerResponseError, match=args["operation"]):
        api.confirm(**args)
    assert messages == [EXAMPLES["capabilities"], EXAMPLES["confirm"]]


def test_page_cannot_change_server_or_exceed_advertised_limits(receiver):
    api, _, response, _ = receiver
    response[0].update(page_bytes=16)
    response.append(EXAMPLES["inventory"])
    with pytest.raises(ServerResponseError):
        api.inspect()
    response.extend(
        [
            EXAMPLES["supported"],
            dict(EXAMPLES["inventory"], session="11111111-1111-1111-1111-111111111111"),
        ]
    )
    with pytest.raises(ServerResponseError):
        api.inspect()


def test_cancel_requires_a_capable_instance_and_matching_response(receiver):
    api, messages, response, _ = receiver
    fields = {
        key: value
        for key, value in EXAMPLES["cancel"].items()
        if key not in ("version", "op")
    }
    for key in ("operation", "instance", "generation", "attempt", "reason", "path"):
        with pytest.raises(InvalidRequestError):
            api.cancel(**{**fields, key: ""})
    assert not messages
    assert api.cancel(**fields).code == "unsupported_backend"
    capable = dict(
        EXAMPLES["supported"],
        operations=["capabilities", "operation", "cancel"],
        backend="local",
    )
    response.append(dict(capable, instance=fields["attempt"]))
    assert api.cancel(**fields).code == "stale_session"
    assert messages == [EXAMPLES["capabilities"]] * 2
    response.extend([capable, EXAMPLES["accepted"]])
    assert api.cancel(**fields).model_dump() == EXAMPLES["accepted"]
    assert (
        messages[-1] == EXAMPLES["cancel"] and api.last_operation == fields["operation"]
    )
    response.extend([capable, dict(EXAMPLES["settled"], operation=fields["attempt"])])
    with pytest.raises(ServerResponseError, match=fields["operation"]):
        api.cancel(**fields)
    assert messages.count(EXAMPLES["cancel"]) == 2
