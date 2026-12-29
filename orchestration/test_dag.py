"""Runs the real DAG with Airflow, Spark and DuckDB on this computer."""
import importlib
import os
import sys
from pathlib import Path

import duckdb
import pytest

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "dags")]
import sample  # noqa: E402

FACT = "ai4i_warehouse.fact_machine_cycle"
ORDER = ["check_source", "clean", "enrich", "load_staging", "check_staging", "merge", "check_warehouse"]


def load(monkeypatch, target, folder="."):
    monkeypatch.setenv("BATCH_TARGET", target)
    monkeypatch.setenv("BATCH_DATA", str(folder))
    sys.modules.pop("machine_batch", None)
    return importlib.import_module("machine_batch").dag


def run(dag):
    for task in dag.tasks:
        task.retries = 0                                          # a test should fail at once
    done = dag.test()
    return done.state, {t.task_id: t.state for t in done.get_task_instances()}


def rows(folder, query):
    with duckdb.connect(str(folder / "warehouse.duckdb"), read_only=True) as con:
        return con.execute(query).fetchall()


@pytest.mark.parametrize("target", ["local", "gcp"])
def test_both_versions_have_the_same_steps_in_the_same_order(monkeypatch, target):
    dag = load(monkeypatch, target)
    assert [t.task_id for t in dag.topological_sort()] == ORDER
    assert all(dag.get_task(t).retries == (0 if t.startswith("check") else 2) for t in ORDER)


def test_the_cloud_version_uses_the_same_sql(monkeypatch):
    import sqlglot
    dag = load(monkeypatch, "gcp")
    assert "event_id IS NULL" in dag.get_task("merge").configuration["query"]["query"]
    for name in ("check_staging", "check_warehouse"):
        text = dag.get_task(name).configuration["query"]["query"]
        for line in text.splitlines():
            assert line.startswith("ASSERT (") and sqlglot.parse_one(line[8:line.rindex(") = 0 AS")], read="bigquery")


def test_a_run_adds_the_missing_cycles_and_a_second_run_changes_nothing(monkeypatch, tmp_path):
    sample.build(tmp_path)
    dag = load(monkeypatch, "local", tmp_path)
    values = f"SELECT * EXCLUDE (loaded_at) FROM {FACT} WHERE event_id IS NULL ORDER BY cycle_id"
    live = rows(tmp_path, f"SELECT * FROM {FACT} WHERE event_id IS NOT NULL")
    assert len(rows(tmp_path, values)) == 9000

    assert run(dag)[0] == "success"
    after = rows(tmp_path, values)
    saved = duckdb.sql(f"SELECT * EXCLUDE (loaded_at) FROM '{HERE.parent}/demo/data/fact_machine_cycle/*.parquet' ORDER BY cycle_id").fetchall()
    assert [r[:len(saved[0])] for r in after] == saved            # the 10,000 rows of the real warehouse, value by value

    assert run(dag)[0] == "success"
    assert rows(tmp_path, values) == after
    assert rows(tmp_path, f"SELECT * FROM {FACT} WHERE event_id IS NOT NULL") == live


@pytest.mark.parametrize("damage, stops_at", [("no torque column", "check_source"), ("half of the file", "check_staging"),
                                              ("wrong unit", "check_staging")])
def test_bad_data_never_reaches_the_fact_table(monkeypatch, tmp_path, damage, stops_at):
    sample.build(tmp_path)
    raw = tmp_path / "raw/ai4i2020.csv"
    lines = raw.read_text().splitlines()
    if damage == "no torque column":
        lines[0] = lines[0].replace("Torque [Nm]", "Torque")
    elif damage == "half of the file":
        lines = lines[:5000]
    else:                                                         # degrees Celsius instead of Kelvin in 100 rows
        for i in range(1, 101):
            cells = lines[i].split(",")
            cells[3] = str(round(float(cells[3]) - 273.15, 1))
            lines[i] = ",".join(cells)
    raw.write_text("\n".join(lines) + "\n")
    before = rows(tmp_path, f"SELECT * FROM {FACT} ORDER BY cycle_id, event_id")
    state, tasks = run(load(monkeypatch, "local", tmp_path))
    assert state == "failed" and tasks[stops_at] == "failed" and tasks["merge"] == "upstream_failed"
    assert rows(tmp_path, f"SELECT * FROM {FACT} ORDER BY cycle_id, event_id") == before
