"""Named keys, the rate limit, connection limits, compression and request metrics."""

from __future__ import annotations

import time
from typing import Any

import pytest
from prometheus_client import REGISTRY
from pydantic import ValidationError
from redis.exceptions import ConnectionError as RedisDownError
from starlette.websockets import WebSocketDisconnect

from mdp.access import WINDOW_S
from mdp.cli import uvicorn_log_level
from mdp.config import Settings
from mdp.storage.memory import MemoryStore
from tests.test_api import CHANNEL, candle, harness

SYMBOLS = "/v1/symbols"


def metric(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0


def key(value: str) -> dict[str, str]:
    return {"X-API-Key": value}


def test_each_named_key_works_and_is_counted_by_name() -> None:
    keys = {"web": "key-1", "bot": "key-2"}
    for api in harness(MemoryStore(), api_key="old", api_keys=keys):
        before = metric("mdp_api_client_requests_total", client="bot")
        for value in ("key-1", "key-2", "old"):
            assert api.client.get(SYMBOLS, headers=key(value)).status_code == 200
        assert api.client.get(SYMBOLS, headers=key("key-3")).status_code == 401
        assert metric("mdp_api_client_requests_total", client="bot") == before + 1
        with api.client.websocket_connect("/v1/ws") as ws:
            ws.send_json({"op": "auth", "key": "key-2"})
            assert ws.receive_json() == {"op": "authenticated"}


def test_key_settings_are_checked_and_never_shown(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MDP_API_KEYS", "web:s3cret-1, bot:s3cret:2")
    monkeypatch.setenv("MDP_LOG_LEVEL", "DEBUG")
    settings = Settings()
    assert settings.api_keys["bot"].get_secret_value() == "s3cret:2"
    assert "s3cret" not in repr(settings)
    assert uvicorn_log_level(settings) == "info"
    for bad in ("s3cret", "web:", "a b:s3cret", "web:s3cret,web:x", "default:s3cret"):
        monkeypatch.setenv("MDP_API_KEYS", bad)
        with pytest.raises(ValidationError) as error:
            Settings()
        assert "s3cret" not in str(error.value)


def test_requests_over_the_limit_wait_for_the_next_minute(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [1_000_000 * WINDOW_S + 20.0]
    monkeypatch.setattr("mdp.access.time.time", lambda: now[0])
    for api in harness(MemoryStore(), api_keys={"a": "1", "b": "2"}, rate_limit=2):
        api.publisher.flushdb()
        assert [api.client.get(SYMBOLS, headers=key("1")).status_code for _ in range(3)] == [
            200,
            200,
            429,
        ]
        refused = api.client.get(SYMBOLS, headers=key("1"))
        assert refused.headers["Retry-After"] == "40"
        assert api.client.get(SYMBOLS, headers=key("2")).status_code == 200  # counted apart
        assert api.client.get("/healthz").status_code == 200
        now[0] += 40
        assert api.client.get(SYMBOLS, headers=key("1")).status_code == 200


def test_history_is_served_while_redis_is_down(monkeypatch: pytest.MonkeyPatch) -> None:
    for api in harness(MemoryStore(), rate_limit=1):

        def down(**_: Any) -> None:
            raise RedisDownError

        monkeypatch.setattr(api.client.app.state.redis, "pipeline", down)  # type: ignore[attr-defined]
        assert [api.client.get(SYMBOLS).status_code for _ in range(2)] == [200, 200]


def test_only_listed_origins_may_open_a_websocket() -> None:
    for api in harness(MemoryStore(), ws_origins=["https://charts.example"]):
        with api.client.websocket_connect("/v1/ws", headers={"Origin": "https://charts.example"}):
            pass
        with api.client.websocket_connect("/v1/ws"):  # not a browser
            pass
        with (
            pytest.raises(WebSocketDisconnect) as refused,
            api.client.websocket_connect("/v1/ws", headers={"Origin": "https://evil.example"}),
        ):
            pass
        assert refused.value.code == 1008


def test_live_clients_are_limited() -> None:
    for api in harness(MemoryStore(), ws_max_clients=1):
        with api.client.websocket_connect("/v1/ws") as first:
            first.send_json({"op": "ping"})
            first.receive_json()
            with (
                api.client.websocket_connect("/v1/ws") as second,
                pytest.raises(WebSocketDisconnect) as refused,
            ):
                second.receive_json()
            assert refused.value.code == 1013
            full = api.client.get("/v1/stream", params={"channel": CHANNEL})
            assert (full.status_code, full.headers["Retry-After"]) == (503, "10")
        hub = api.client.app.state.hub  # type: ignore[attr-defined]
        deadline = time.monotonic() + 5
        while hub.clients and time.monotonic() < deadline:
            time.sleep(0.01)  # the server learns of the close a moment later
        with api.client.websocket_connect("/v1/ws") as next_one:
            next_one.send_json({"op": "ping"})
            assert next_one.receive_json()["op"] == "pong"


@pytest.mark.parametrize("on", [True, False])
def test_answers_are_compressed_only_if_configured(on: bool) -> None:
    store = MemoryStore()
    store.candles.update({c.key: c for c in (candle(m) for m in range(50))})
    query = {"symbol": "BTC-USDT", "tf": "1m", "order": "desc"}
    for api in harness(store, gzip=on):
        response = api.client.get("/v1/candles", params=query)
        assert response.headers.get("content-encoding") == ("gzip" if on else None)
        assert len(response.json()["candles"]) == 50
        same = {"If-None-Match": response.headers["etag"]}
        assert api.client.get("/v1/candles", params=query, headers=same).status_code == 304


def test_requests_are_counted_and_timed_by_route() -> None:
    for api in harness(MemoryStore()):
        route = {"route": "/v1/ticker", "status": "404"}
        before = metric("mdp_http_requests_total", **route)
        other = metric("mdp_http_requests_total", route="other", status="404")
        api.client.get("/v1/ticker?symbol=DOGE-USDT")
        api.client.get("/no/such/page")
        assert metric("mdp_http_requests_total", **route) == before + 1
        assert metric("mdp_http_requests_total", route="other", status="404") == other + 1
        assert metric("mdp_http_request_seconds_count", route="/v1/ticker") >= 1
