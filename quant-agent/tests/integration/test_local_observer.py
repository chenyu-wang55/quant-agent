import pytest
from fastapi.testclient import TestClient

from apps.observer.main import app


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("QUANT_OBSERVER_REFRESH_MINUTES", "0")
    with TestClient(app, base_url="http://127.0.0.1:8001", client=("127.0.0.1", 44000)) as client:
        yield client


def test_observer_requires_no_password_and_serves_local_chart_assets(client):
    response = client.get("/")
    assert response.status_code == 200 and "策略观察站" in response.text
    assert "password" not in response.text
    assert client.get("/dashboard/observer.js").status_code == 200
    assert client.get("/dashboard/observer.css").status_code == 200
    status = client.get("/observer/status").json()
    assert status["password_required"] is False and status["real_trading_available"] is False
    assert response.headers["x-frame-options"] == "DENY"


@pytest.mark.parametrize("path", ["/paper-orders", "/execution/autopilot-policy", "/execution/kill-switch", "/portfolio", "/auth/login", "/openapi.json"])
def test_operational_routes_are_not_loaded_in_observer(client, path):
    assert client.get(path).status_code == 404
    assert client.post(path, json={"enabled": True}).status_code == 405


def test_observer_denies_remote_hosts_and_cross_site_data_reads(client):
    assert client.get("/observer/status", headers={"Host": "evil.example"}).status_code == 403
    assert client.get("/research/paper/overview", headers={"sec-fetch-site": "cross-site"}).status_code == 403
    assert client.get("/dashboard/price-research", headers={"sec-fetch-site": "cross-site", "sec-fetch-mode": "navigate"}).status_code == 200
    with TestClient(app, base_url="http://127.0.0.1", client=("192.0.2.1", 9000)) as remote:
        assert remote.get("/observer/status").status_code == 403


def test_observer_archive_integrity_errors_are_not_hidden(client, tmp_path, monkeypatch):
    from services.research import paper_runtime
    monkeypatch.setattr(paper_runtime, "ROOT", tmp_path)
    # The route resolves the runtime default, so patch its read facade too.
    monkeypatch.setattr(paper_runtime, "overview", lambda: (_ for _ in ()).throw(ValueError("tampered")))
    assert client.get("/research/paper/overview").status_code == 503
