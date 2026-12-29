"""Runs the real SQL files on a saved copy of the warehouse, in DuckDB instead of BigQuery."""
import json

import sqlglot
from conftest import ROOT

FACT = "ai4i_warehouse.fact_machine_cycle"
STAGE = "ai4i_warehouse.stg_fact_machine_cycle"


def sql(path):
    return sqlglot.transpile((ROOT / "sql" / path).read_text(), read="bigquery", write="duckdb")[0]


def one(con, query):
    return con.execute(query).fetchone()


def state(con):
    return one(con, f"SELECT COUNT(*), SUM(hash(t)) FROM (SELECT * FROM {FACT} ORDER BY cycle_id) t")


def stage(con):
    con.execute(f"CREATE OR REPLACE TABLE {STAGE} AS SELECT * EXCLUDE (event_id, event_ts) "
                f"FROM {FACT} WHERE event_id IS NULL")


def test_every_row_finds_its_dimensions(warehouse):
    for table, key in (("dim_machine", "machine_id"), ("dim_product_type", "product_type"),
                       ("dim_failure_mode", "failure_mode_code"), ("dim_wear_band", "wear_band_id")):
        assert one(warehouse, f"SELECT COUNT(*) FROM {FACT} ANTI JOIN ai4i_warehouse.{table} USING ({key})") == (0,)
    assert one(warehouse, f"SELECT COUNT(*) FROM (SELECT cycle_id FROM {FACT} "
                          "GROUP BY 1 HAVING COUNT(*) > 1)") == (0,)


def test_the_main_result_in_the_readme(warehouse):
    high, all_failures, share = one(warehouse, f"""
        SELECT SUM(is_failure) FILTER (risk_level = 'HIGH'), SUM(is_failure), AVG((risk_level = 'HIGH')::INT)
        FROM {FACT} WHERE event_id IS NULL""")
    assert (high, all_failures) == (322, 357)
    assert 0.095 < share < 0.105


def test_the_merge_can_run_twice(warehouse):
    stage(warehouse)
    before = state(warehouse)
    for _ in range(2):
        warehouse.execute(sql("scripts/06_merge_fact_from_curated.sql"))
        assert state(warehouse) == before


def test_the_merge_corrects_and_adds_rows_but_never_touches_live_rows(warehouse):
    warehouse.execute(f"UPDATE {FACT} SET event_id = 'live' WHERE cycle_id = 5")
    live = one(warehouse, f"SELECT * FROM {FACT} WHERE cycle_id = 5")
    stage(warehouse)
    warehouse.execute(f"UPDATE {STAGE} SET torque_nm = 99 WHERE cycle_id = 7")
    warehouse.execute(f"INSERT INTO {STAGE} SELECT * REPLACE (20001 AS cycle_id) FROM {STAGE} WHERE cycle_id = 8")
    rows = one(warehouse, f"SELECT COUNT(*) FROM {FACT}")[0]
    warehouse.execute(sql("scripts/06_merge_fact_from_curated.sql"))
    assert one(warehouse, f"SELECT torque_nm FROM {FACT} WHERE cycle_id = 7") == (99,)
    assert one(warehouse, f"SELECT COUNT(*) FROM {FACT}")[0] == rows + 1
    assert one(warehouse, f"SELECT * FROM {FACT} WHERE cycle_id = 5") == live


def test_all_views_run(warehouse):
    for view in sorted((ROOT / "sql/views").glob("*.sql")):
        assert warehouse.execute(sql(f"views/{view.name}")).fetchall(), view.name


def test_the_service_and_the_table_have_the_same_columns():
    import ai4i_rules
    table = {c["name"] for c in json.loads((ROOT / "sql/schemas/fact_machine_cycle.json").read_text())}
    assert table == {*ai4i_rules.FACT_COLUMNS, "loaded_at"}
