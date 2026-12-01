from contextlib import contextmanager
from types import SimpleNamespace
import time
from unittest.mock import AsyncMock

import httpx
import pytest

from src import youtube_proxy
from src.main import create_app
from src.config import Config


@pytest.mark.parametrize(("http_status", "expected"), [(204, True), (403, False)])
def test_proxy_probe_checks_youtube_through_configured_proxy(monkeypatch, http_status, expected):
    seen = {}
    monkeypatch.setattr(youtube_proxy, "proxy_configured", lambda _config: True)
    monkeypatch.setattr(youtube_proxy, "base_proxy_params", lambda **_kwargs: {"proxy": "configured"})

    @contextmanager
    def fake_proxy_client(options):
        seen["options"] = options

        class Client:
            @staticmethod
            def urlopen(request):
                seen["url"] = request.url

                @contextmanager
                def response():
                    yield SimpleNamespace(status=http_status)

                return response()

        yield Client()

    monkeypatch.setattr(youtube_proxy, "_proxy_client", fake_proxy_client)
    assert youtube_proxy.probe_youtube_proxy(2, Config()) is expected
    assert seen["url"] == "https://www.youtube.com/generate_204"
    assert seen["options"]["_youtube_deadline"] > time.monotonic()


@pytest.mark.parametrize("heartbeat,status", [(b"arq heartbeat", 200), (None, 503)])
async def test_worker_health_requires_live_heartbeat(heartbeat, status):
    pool = SimpleNamespace(get=AsyncMock(return_value=heartbeat))
    adapter = SimpleNamespace(get_pool=AsyncMock(return_value=pool))
    app = create_app(config=Config(), queue_adapter=adapter)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/worker")
    assert response.status_code == status
    pool.get.assert_awaited_once_with("supoclip_tasks:health-check")


async def test_worker_health_does_not_leak_redis_connection_error():
    adapter = SimpleNamespace(get_pool=AsyncMock(side_effect=RuntimeError("secret connection string")))
    app = create_app(config=Config(), queue_adapter=adapter)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/worker")
    assert response.status_code == 503
    assert response.json() == {"status": "unhealthy", "worker": "unavailable"}


@pytest.mark.parametrize(
    ("configured", "probe_result", "status_code", "expected"),
    [
        (True, True, 200, {"status": "healthy", "proxy": "connected"}),
        (True, False, 503, {"status": "unhealthy", "proxy": "unavailable"}),
        (False, False, 503, {"status": "unhealthy", "proxy": "unavailable"}),
    ],
)
async def test_youtube_proxy_health_reports_only_safe_connection_status(
    monkeypatch, configured, probe_result, status_code, expected,
):
    monkeypatch.setattr(youtube_proxy, "proxy_configured", lambda: configured)
    monkeypatch.setattr(youtube_proxy, "probe_youtube_proxy", lambda *_args: probe_result)
    app = create_app(config=Config())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/youtube-proxy")
    assert response.status_code == status_code
    assert response.json() == expected


async def test_youtube_proxy_health_hides_probe_exception(monkeypatch):
    monkeypatch.setattr(youtube_proxy, "proxy_configured", lambda: True)
    monkeypatch.setattr(
        youtube_proxy, "probe_youtube_proxy",
        lambda *_args: (_ for _ in ()).throw(RuntimeError("proxy-password")),
    )
    app = create_app(config=Config())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get("/health/youtube-proxy")
    assert response.status_code == 503
    assert response.json() == {"status": "unhealthy", "proxy": "unavailable"}
