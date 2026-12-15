"""The CORS allow-list: off by default."""

from __future__ import annotations

from typing import Any

import pytest

from mdp.config import Settings
from mdp.storage.memory import MemoryStore
from tests.test_api import harness

CHART = "https://charts.example.com"


def preflight(options: dict[str, Any], origin: str) -> Any:
    [response] = [
        h.client.options(
            "/v1/symbols",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "GET",
                "Access-Control-Request-Headers": "X-API-Key",
            },
        )
        for h in harness(MemoryStore(), **options)
    ]
    return response


def test_without_an_allow_list_no_cors_headers_are_sent() -> None:
    for h in harness(MemoryStore()):
        response = h.client.get("/v1/symbols", headers={"Origin": CHART})

        assert "access-control-allow-origin" not in response.headers


def test_a_listed_origin_is_allowed_even_with_an_api_key_set() -> None:
    response = preflight({"cors_origins": [CHART], "api_key": "k"}, CHART)

    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == CHART
    assert "access-control-allow-credentials" not in response.headers


def test_an_unlisted_origin_is_refused() -> None:
    response = preflight({"cors_origins": [CHART]}, "https://evil.example.com")

    assert "access-control-allow-origin" not in response.headers


def test_the_setting_is_a_comma_separated_list(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings().cors_origins == []
    monkeypatch.setenv("MDP_CORS_ORIGINS", f"{CHART}/, http://localhost:5173")

    assert Settings().cors_origins == [CHART, "http://localhost:5173"]
