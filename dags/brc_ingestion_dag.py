"""
BRC Data Ingestion DAG — Hybrid TaskFlow API + SQLExecuteQueryOperator

Orchestrates the 28 ingestion scripts from brc/pipeline/src/db_pipeline/
using three operator strategies:

  - SQLExecuteQueryOperator for cleanup (pure SQL DELETE + RESEED)
  - @task with fine-grained extract/transform/validate/load phases for 21 ETL scripts
  - @task wrapping main() for 5 predefined-data scripts and 2 responsibility matrix scripts

Tier structure:
  0: delete_and_reseed (cleanup via SQL)
  1: 16 independent reference data tables (parallel)
  2: 2 derived reference tables (parallel)
  3: 3 entity tables (parallel)
  4: 2 operational tables (parallel)
  5: 2 event tables (parallel)
  6: 1 detail table
  7: 2 responsibility matrix tables (parallel, branches from tier 3)
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup

STAGING_DIR = "/tmp/airflow/brc_pipeline"

default_args = {
    "owner": "aitx",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}


# ── Helpers ──────────────────────────────────────────────────────────────────

def _staging_path(table: str, phase: str) -> str:
    """Return a deterministic staging path for inter-task Parquet files."""
    return f"{STAGING_DIR}/{table}_{phase}.parquet"


def _nan_to_none(df):
    """Convert NaN values to None for SQL NULL handling (matches pipeline pattern)."""
    return df.astype(object).where(df.notnull(), None)


# ── Factory: fine-grained ETL TaskGroup ──────────────────────────────────────

def etl_task_group(
    group_id: str,
    module_name: str,
    table_name: str,
    has_transform: bool = True,
    transform_takes_config: bool = False,
    validate_returns_tuple: bool = False,
    pre_validate_dedup_key: str | None = None,
    extra_post_load_fn: str | None = None,
):
    """Create a TaskGroup with fine-grained extract/transform/validate/load tasks.

    Args:
        group_id: Airflow TaskGroup ID.
        module_name: Python module name under db_pipeline (e.g. "ingest_users").
        table_name: Target table name (used for staging file paths).
        has_transform: Whether the module has a transform_data() function.
        transform_takes_config: Whether transform_data() requires a Config arg.
        validate_returns_tuple: Whether validate_data() returns tuple[bool, DataFrame].
        pre_validate_dedup_key: If set, deduplicate on this column before validation
            (used by ingest_railcars which deduplicates in main() before calling validate).
        extra_post_load_fn: If set, name of an extra function to call after load
            (e.g. "update_shop_network_ids" for ingest_shop_locations).
    """
    with TaskGroup(group_id) as tg:

        @task(task_id="extract")
        def do_extract(mod_name: str, tbl: str) -> str:
            import importlib
            from common.config import Config

            os.makedirs(STAGING_DIR, exist_ok=True)
            module = importlib.import_module(f"db_pipeline.{mod_name}")
            config = Config()
            df = module.extract_from_source(config)
            path = _staging_path(tbl, "extracted")
            df.to_parquet(path, index=False)
            return path

        @task(task_id="transform")
        def do_transform(extracted_path: str, mod_name: str, tbl: str, takes_config: bool) -> str:
            import importlib
            import pandas as pd
            from common.config import Config

            module = importlib.import_module(f"db_pipeline.{mod_name}")
            df = pd.read_parquet(extracted_path)
            if takes_config:
                config = Config()
                df = module.transform_data(df, config)
            else:
                df = module.transform_data(df)
            path = _staging_path(tbl, "transformed")
            df.to_parquet(path, index=False)
            return path

        @task(task_id="validate")
        def do_validate(
            input_path: str,
            mod_name: str,
            tbl: str,
            returns_tuple: bool,
            dedup_key: str | None,
        ) -> str:
            import importlib
            import pandas as pd

            module = importlib.import_module(f"db_pipeline.{mod_name}")
            df = pd.read_parquet(input_path)

            # Some scripts deduplicate in main() before calling validate_data()
            if dedup_key:
                before = len(df)
                df = df.drop_duplicates(subset=[dedup_key], keep="first")
                after = len(df)
                if before != after:
                    print(f"Dropped {before - after} duplicate rows on {dedup_key}")

            if returns_tuple:
                passed, df = module.validate_data(df)
            else:
                passed = module.validate_data(df)

            if not passed:
                raise ValueError(f"Validation failed for {tbl}")

            df = _nan_to_none(df)
            path = _staging_path(tbl, "validated")
            df.to_parquet(path, index=False)
            return path

        @task(task_id="load")
        def do_load(validated_path: str, mod_name: str, tbl: str) -> dict:
            import importlib
            import pandas as pd
            from common.config import Config

            module = importlib.import_module(f"db_pipeline.{mod_name}")
            df = pd.read_parquet(validated_path)
            df = _nan_to_none(df)
            config = Config()
            rows = module.load_to_target(df, config)
            return {"table": tbl, "rows_loaded": rows}

        @task(task_id="post_load")
        def do_post_load(load_result: dict, mod_name: str, fn_name: str) -> dict:
            import importlib
            from common.config import Config

            module = importlib.import_module(f"db_pipeline.{mod_name}")
            config = Config()
            fn = getattr(module, fn_name)
            rows_updated = fn(config)
            return {**load_result, "rows_updated": rows_updated}

        # ── Wire the tasks ───────────────────────────────────────────────
        extracted = do_extract(module_name, table_name)

        if has_transform:
            transformed = do_transform(extracted, module_name, table_name, transform_takes_config)
            validated = do_validate(
                transformed, module_name, table_name, validate_returns_tuple, pre_validate_dedup_key,
            )
        else:
            validated = do_validate(
                extracted, module_name, table_name, validate_returns_tuple, pre_validate_dedup_key,
            )

        loaded = do_load(validated, module_name, table_name)

        if extra_post_load_fn:
            do_post_load(loaded, module_name, extra_post_load_fn)

    return tg


# ── DAG Definition ───────────────────────────────────────────────────────────

@dag(
    dag_id="brc_data_ingestion",
    default_args=default_args,
    description="BRC pipeline: delete, reseed, and ingest all 28 tables from seed data",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["brc", "pipeline", "ingestion"],
    template_searchpath=[os.path.join(os.path.dirname(__file__))],
)
def brc_data_ingestion():

    # ── Tier 0: Cleanup via SQL ──────────────────────────────────────────
    cleanup = SQLExecuteQueryOperator(
        task_id="delete_and_reseed",
        conn_id="mssql_brc",
        sql="sql/cleanup_tables.sql",
        autocommit=True,
        split_statements=True,
    )

    # ── Tier 1: Independent reference data (16 tasks, all parallel) ──────

    # Category A: Predefined data scripts (5) — single @task wrapping main()
    @task(task_id="ingest_responsibility_types")
    def ingest_responsibility_types() -> dict:
        from db_pipeline.ingest_responsibility_types import main
        return main() or {"status": "success", "table": "responsibility_types"}

    @task(task_id="ingest_cost_buckets")
    def ingest_cost_buckets() -> dict:
        from db_pipeline.ingest_cost_buckets import main
        return main() or {"status": "success", "table": "cost_buckets"}

    @task(task_id="ingest_railcar_categories")
    def ingest_railcar_categories() -> dict:
        from db_pipeline.ingest_railcar_categories import main
        return main() or {"status": "success", "table": "railcar_categories"}

    @task(task_id="ingest_shop_networks")
    def ingest_shop_networks() -> dict:
        from db_pipeline.ingest_shop_networks import main
        return main() or {"status": "success", "table": "shop_networks"}

    @task(task_id="ingest_brc_statuses")
    def ingest_brc_statuses() -> dict:
        from db_pipeline.ingest_brc_statuses import main
        return main() or {"status": "success", "table": "brc_statuses"}

    # Category B: Standard ETL scripts (11 in Tier 1) — fine-grained TaskGroups
    users_tg = etl_task_group("ingest_users", "ingest_users", "users")
    shopping_types_tg = etl_task_group("ingest_shopping_types", "ingest_shopping_types", "shopping_types")
    job_code_groups_tg = etl_task_group("ingest_brc_job_code_groups", "ingest_brc_job_code_groups", "brc_job_code_groups")
    reason_codes_tg = etl_task_group("ingest_reason_codes", "ingest_reason_codes", "reason_codes")
    railcar_statuses_tg = etl_task_group("ingest_railcar_statuses", "ingest_railcar_statuses", "railcar_statuses")
    lessees_tg = etl_task_group("ingest_lessees", "ingest_lessees", "lessees")
    why_made_codes_tg = etl_task_group("ingest_brc_why_made_codes", "ingest_brc_why_made_codes", "brc_why_made_codes")
    qualifiers_tg = etl_task_group(
        "ingest_brc_qualifiers", "ingest_brc_qualifiers", "brc_qualifiers",
        has_transform=False,
    )
    group_descriptions_tg = etl_task_group(
        "ingest_railcar_group_descriptions", "ingest_railcar_group_descriptions", "railcar_group_descriptions",
    )
    class_codes_tg = etl_task_group(
        "ingest_railcar_class_codes", "ingest_railcar_class_codes", "railcar_class_codes",
        has_transform=False,
    )
    railcar_types_tg = etl_task_group("ingest_railcar_types", "ingest_railcar_types", "railcar_types")

    # Instantiate the predefined @task functions
    t1_responsibility_types = ingest_responsibility_types()
    t1_cost_buckets = ingest_cost_buckets()
    t1_railcar_categories = ingest_railcar_categories()
    t1_shop_networks = ingest_shop_networks()
    t1_brc_statuses = ingest_brc_statuses()

    t1_predefined = [
        t1_responsibility_types, t1_cost_buckets, t1_railcar_categories,
        t1_shop_networks, t1_brc_statuses,
    ]
    t1_etl = [
        users_tg, shopping_types_tg, job_code_groups_tg, reason_codes_tg,
        railcar_statuses_tg, lessees_tg, why_made_codes_tg, qualifiers_tg,
        group_descriptions_tg, class_codes_tg, railcar_types_tg,
    ]
    tier1_all = t1_predefined + t1_etl

    # ── Tier 2: Derived reference data (depends on Tier 1) ──────────────
    job_code_categories_tg = etl_task_group(
        "ingest_brc_job_code_categories", "ingest_brc_job_code_categories", "brc_job_code_categories",
        transform_takes_config=True,
    )
    railcar_type_details_tg = etl_task_group(
        "ingest_railcar_type_details", "ingest_railcar_type_details", "railcar_type_details",
    )
    tier2_all = [job_code_categories_tg, railcar_type_details_tg]

    # ── Tier 3: Entity tables (depends on Tier 2) ───────────────────────
    job_codes_tg = etl_task_group(
        "ingest_brc_job_codes", "ingest_brc_job_codes", "brc_job_codes",
        transform_takes_config=True,
    )
    railcars_tg = etl_task_group(
        "ingest_railcars", "ingest_railcars", "railcars",
        pre_validate_dedup_key="legacy_railcar_key_id",
    )
    shop_locations_tg = etl_task_group(
        "ingest_shop_locations", "ingest_shop_locations", "shop_locations",
        extra_post_load_fn="update_shop_network_ids",
    )
    tier3_all = [job_codes_tg, railcars_tg, shop_locations_tg]

    # ── Tier 4: Operational data (depends on Tier 3) ────────────────────
    shop_location_contacts_tg = etl_task_group(
        "ingest_shop_location_contacts", "ingest_shop_location_contacts", "shop_location_contacts",
    )
    shoppings_tg = etl_task_group(
        "ingest_shoppings", "ingest_shoppings", "shoppings",
    )
    tier4_all = [shop_location_contacts_tg, shoppings_tg]

    # ── Tier 5: Event data (depends on Tier 4) ──────────────────────────
    pod_dates_tg = etl_task_group(
        "ingest_shop_pod_dates", "ingest_shop_pod_dates", "shop_pod_dates",
    )
    brc_headers_tg = etl_task_group(
        "ingest_brc_headers", "ingest_brc_headers", "brc_headers",
        validate_returns_tuple=True,
    )
    tier5_all = [pod_dates_tg, brc_headers_tg]

    # ── Tier 6: BRC details (depends on Tier 5) ─────────────────────────
    brc_details_tg = etl_task_group(
        "ingest_brc_details", "ingest_brc_details", "brc_details",
    )

    # ── Tier 7: Responsibility matrices (depends on Tier 3, parallel with 4-6)
    @task(task_id="ingest_resp_matrix_general")
    def ingest_resp_matrix_general() -> dict:
        from db_pipeline.ingest_responsibility_matrix_general_tank_freight import main
        return main() or {"status": "success", "table": "brc_responsibility_matrix"}

    @task(task_id="ingest_resp_matrix_special")
    def ingest_resp_matrix_special() -> dict:
        from db_pipeline.ingest_responsibility_matrix_special_cases import main
        return main() or {"status": "success", "table": "brc_responsibility_matrix"}

    t7_general = ingest_resp_matrix_general()
    t7_special = ingest_resp_matrix_special()
    tier7_all = [t7_general, t7_special]

    # ── DAG wiring ───────────────────────────────────────────────────────

    # Tier 0 → Tier 1
    for t1 in tier1_all:
        cleanup >> t1

    # Tier 1 → Tier 2
    for t1 in tier1_all:
        for t2 in tier2_all:
            t1 >> t2

    # Tier 2 → Tier 3
    for t2 in tier2_all:
        for t3 in tier3_all:
            t2 >> t3

    # Tier 3 → Tier 4
    for t3 in tier3_all:
        for t4 in tier4_all:
            t3 >> t4

    # Tier 4 → Tier 5
    for t4 in tier4_all:
        for t5 in tier5_all:
            t4 >> t5

    # Tier 5 → Tier 6
    for t5 in tier5_all:
        t5 >> brc_details_tg

    # Tier 3 → Tier 7 (branches off, runs parallel with Tiers 4-6)
    for t3 in tier3_all:
        for t7 in tier7_all:
            t3 >> t7


brc_data_ingestion()
