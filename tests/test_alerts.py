import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

URL = "https://hooks.example.com/services/SECRET"
FILE = Path(__file__).parents[1] / "airflow" / "dags" / "alerts.py"
CONTEXT = {
    "task_instance": SimpleNamespace(
        dag_id="vn30_daily",
        task_id="quality",
        try_number=4,
        run_id="scheduled__2026-12-25",
        log_url="http://localhost:8080/log",
    ),
    "exception": RuntimeError("database is down"),
}


@pytest.fixture
def alerts():
    spec = importlib.util.spec_from_file_location("alerts", FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_failure_is_sent_to_the_webhook(alerts, monkeypatch):
    sent = []

    def urlopen(request, timeout):
        sent.append((request.full_url, json.loads(request.data)["text"]))
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setenv("ALERT_WEBHOOK_URL", URL)
    monkeypatch.setattr(alerts.urllib.request, "urlopen", urlopen)
    alerts.notify_failure(CONTEXT)

    [(url, text)] = sent
    assert url == URL
    assert "vn30_daily.quality failed after 4 attempt(s)" in text
    assert "database is down" in text


def test_broken_webhook_does_not_leak_its_url(alerts, monkeypatch, caplog):
    def urlopen(request, timeout):
        raise OSError(f"cannot reach {request.full_url}")

    monkeypatch.setenv("ALERT_WEBHOOK_URL", URL)
    monkeypatch.setattr(alerts.urllib.request, "urlopen", urlopen)
    alerts.notify_failure(CONTEXT)

    assert "could not be sent" in caplog.text
    assert "SECRET" not in caplog.text


def test_without_a_webhook_the_failure_is_only_logged(alerts, monkeypatch, caplog):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(alerts.urllib.request, "urlopen", None)
    alerts.notify_failure(CONTEXT)
    assert "quality failed" in caplog.text
