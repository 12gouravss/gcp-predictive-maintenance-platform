"""The Cloud Run service: what it accepts, what it refuses, and what happens on a repeat."""
import base64
import json

import pytest

import ai4i_rules as rules

BASE = dict(product_serial="L47181", product_type="L", air_temp_k=298.1, process_temp_k=308.6,
            rotational_speed_rpm=1551, torque_nm=42.8, tool_wear_min=100, machine_failure_raw=0,
            twf=0, hdf=0, pwf=0, osf=0, rnf=0)


@pytest.fixture
def event():
    return rules.simulate_event(BASE, 10_001)


def send(service, event):
    data = base64.b64encode(json.dumps(event).encode()).decode()
    return service.client.post("/events", json={"message": {"data": data, "messageId": "1"}})


def test_a_good_event_is_stored_with_every_column(service, event):
    assert send(service, event).status_code == 200
    row = service.bq.rows[event["event_id"]]
    assert set(rules.FACT_COLUMNS) <= set(row) and row["loaded_at"]


def test_the_same_event_twice_is_one_row(service, event):
    send(service, event)
    send(service, event)
    assert len(service.bq.rows) == 1


@pytest.mark.parametrize("change", [
    {"product_type": "X"}, {"torque_nm": None}, {"torque_nm": "hot"}, {"wear_band_id": 9},
    {"machine_id": "MC-H01"}, {"machine_id": "MC-L99"}, {"event_ts": "yesterday"}, {"risk_level": "MAYBE"}])
def test_a_bad_event_is_refused_so_it_reaches_the_dead_letter_topic(service, event, change):
    assert send(service, {**event, **change}).status_code == 400
    assert service.bq.rows == {}


def test_not_a_message(service):
    assert service.client.post("/events", json={"hello": 1}).status_code == 400
    assert service.client.post("/events", data="x").status_code == 400


def test_if_bigquery_fails_pubsub_must_try_again(service, event):
    service.bq.errors = [{"index": 0}]
    assert send(service, event).status_code == 500


def test_generate_needs_a_number(service):
    assert service.client.post("/generate?count=many").status_code == 400
