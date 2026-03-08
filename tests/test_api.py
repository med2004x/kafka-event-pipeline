from __future__ import annotations

from time import sleep

from fastapi.testclient import TestClient

from event_pipeline.config import get_settings
from event_pipeline.main import build_application


def test_healthz_reports_ready_broker_in_embedded_mode() -> None:
    get_settings.cache_clear()

    with TestClient(build_application()) as client:
        response = client.get("/healthz")

    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "ok"
    assert payload["broker_ready"] is True
    assert response.headers["x-request-id"]
    assert float(response.headers["x-response-time-ms"]) >= 0.0


def test_publish_event_flows_to_processed_history() -> None:
    get_settings.cache_clear()

    with TestClient(build_application()) as client:
        publish_response = client.post(
            "/events",
            json={
                "event_type": "lead.enriched",
                "tenant_id": "tenant-acme",
                "payload": {
                    "lead_id": "lead-99",
                    "fail_until_attempt": 0,
                    "metadata": {"source": "crm-sync"},
                },
            },
        )

        assert publish_response.status_code == 202

        processed_events: list[dict[str, object]] = []
        for _ in range(20):
            processed_response = client.get("/events/processed")
            assert processed_response.status_code == 200
            processed_events = processed_response.json()
            if processed_events:
                break
            sleep(0.1)

    assert processed_events
    assert processed_events[0]["payload"]["lead_id"] == "lead-99"
