"""The optional API key, over REST and WebSocket."""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from mdp import api as api_module
from mdp.cli import uvicorn_log_level
from mdp.config import Settings
from mdp.storage.memory import MemoryStore
from tests.test_api import CHANNEL, harness

KEY = "s3cret-key"
SUBSCRIBE = {"op": "subscribe", "channel": CHANNEL}


@pytest.fixture
def client() -> Iterator[TestClient]:
    for h in harness(MemoryStore(), api_key=KEY):
        yield h.client


@pytest.mark.parametrize("path", ["/v1/symbols", "/v1/candles?symbol=BTC-USDT&tf=1m"])
def test_rest_needs_the_key(client: TestClient, path: str) -> None:
    assert client.get(path).status_code == 401
    assert client.get(path, headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get(path, headers={"X-API-Key": KEY}).status_code == 200


def test_health_and_metrics_stay_open(client: TestClient) -> None:
    for path in ("/healthz", "/readyz", "/metrics/"):
        assert client.get(path).status_code == 200


def test_websocket_accepts_the_key_as_a_header(client: TestClient) -> None:
    with client.websocket_connect("/v1/ws", headers={"X-API-Key": KEY}) as ws:
        ws.send_json(SUBSCRIBE)
        assert ws.receive_json()["op"] == "subscribed"


def test_websocket_refuses_a_wrong_header(client: TestClient) -> None:
    with (
        pytest.raises(WebSocketDisconnect) as refused,
        client.websocket_connect("/v1/ws", headers={"X-API-Key": "wrong"}),
    ):
        pass
    assert refused.value.code == 1008


def test_websocket_accepts_the_key_as_the_first_message(client: TestClient) -> None:
    """Browsers cannot set headers on a WebSocket."""
    with client.websocket_connect("/v1/ws") as ws:
        ws.send_json({"op": "auth", "key": KEY})
        assert ws.receive_json() == {"op": "authenticated"}
        ws.send_json(SUBSCRIBE)
        assert ws.receive_json()["op"] == "subscribed"


@pytest.mark.parametrize(
    "first",
    [SUBSCRIBE, {"op": "auth", "key": "wrong"}, {"op": "auth", "key": 5}, {"op": "auth"}, []],
)
def test_websocket_closes_without_the_key(client: TestClient, first: object) -> None:
    with client.websocket_connect("/v1/ws") as ws:
        ws.send_json(first)
        assert ws.receive_json() == {"op": "error", "error": "unauthorized"}
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 1008


def test_a_silent_websocket_is_closed(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(api_module, "AUTH_TIMEOUT_S", 0.05)
    with client.websocket_connect("/v1/ws") as ws:
        assert ws.receive_json()["error"] == "unauthorized"


def test_the_key_is_never_logged(client: TestClient, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="mdp")
    client.get("/v1/symbols", headers={"X-API-Key": KEY})
    with client.websocket_connect("/v1/ws") as ws:
        ws.send_json({"op": "auth", "key": KEY})
        ws.receive_json()

    assert KEY not in caplog.text


def test_the_setting_is_masked_and_keeps_uvicorn_from_logging_frames(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MDP_API_KEY", KEY)
    monkeypatch.setenv("MDP_LOG_LEVEL", "DEBUG")
    settings = Settings()

    assert KEY not in repr(settings)
    assert uvicorn_log_level(settings) == "info"  # debug would print headers and frames
    assert uvicorn_log_level(settings.model_copy(update={"log_level": "ERROR"})) == "error"
    monkeypatch.delenv("MDP_API_KEY")
    assert uvicorn_log_level(Settings()) == "debug"
