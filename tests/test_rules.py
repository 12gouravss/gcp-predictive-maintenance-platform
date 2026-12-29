"""Batch (Spark) and streaming (plain Python) must judge a machine in exactly the same way."""
import pytest

import ai4i_rules as rules


def test_streaming_gives_the_same_result_as_spark_for_all_batch_rows(warehouse):
    result = warehouse.execute("SELECT * FROM ai4i_warehouse.fact_machine_cycle WHERE event_id IS NULL")
    names = [c[0] for c in result.description]
    rows = [dict(zip(names, r)) for r in result.fetchall()]
    assert len(rows) == 10_000
    different = []
    for r in rows:
        mine = rules.build_fact_row(
            r["cycle_id"], r["product_serial"], r["product_type"], r["air_temp_k"], r["process_temp_k"],
            r["rotational_speed_rpm"], r["torque_nm"], r["tool_wear_min"], r["machine_failure_raw"],
            {m: r[m] for m in rules.MODES}, None, None)
        different += [(r["cycle_id"], k, v, r[k]) for k, v in mine.items()
                      if k in r and not k.startswith("event") and
                      (abs(v - r[k]) > 1e-9 if isinstance(v, float) else v != r[k])]
    assert different == []


@pytest.mark.parametrize("hour, shift", [(5, "NIGHT"), (6, "MORNING"), (13, "MORNING"), (14, "AFTERNOON"),
                                         (21, "AFTERNOON"), (22, "NIGHT"), (0, "NIGHT")])
def test_shift_borders(hour, shift):
    assert rules.shift_for(hour) == shift


def test_date_and_shift_use_berlin_time_in_summer_and_winter():
    def at(ts):
        row = rules.enrich({"event_ts": ts, "event_id": "a", "product_type": "L"})
        return row["cycle_date"], row["shift"]
    assert at("2026-07-01T22:30:00Z") == ("2026-07-02", "NIGHT")
    assert at("2026-12-01T05:30:00Z") == ("2026-12-01", "MORNING")
    assert at("2026-07-01T05:30:00Z") == ("2026-07-01", "MORNING")


def test_same_event_always_gets_the_same_machine():
    machines = {rules.machine_for("event-1", "H") for _ in range(5)}
    assert len(machines) == 1 and machines.pop() in {f"MC-H{i:02d}" for i in range(1, 6)}


def test_both_copies_of_the_rules_are_the_same():
    from conftest import ROOT
    assert (ROOT / "consumer/ai4i_rules.py").read_text() == (ROOT / "demo/ai4i_rules.py").read_text()
