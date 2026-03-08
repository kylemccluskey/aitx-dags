"""
BRC File Orchestrator DAG

Receives a file path, calls the parser service POST /parse-grouped,
then triggers one brc_process_single DAG run per grouped BRC.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

PARSER_SERVICE_URL = os.environ.get(
    "PARSER_SERVICE_URL", "http://aitx-parser-local:8001"
)


@dag(
    dag_id="brc_file_orchestrator",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["brc", "orchestrator"],
    default_args={
        "owner": "aitx",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    params={
        "file_path": Param(type="string", description="Path to the BRC file to parse"),
    },
    doc_md="""
    ### BRC File Orchestrator

    Parses a BRC file via the parser service and fans out one
    `brc_process_single` DAG run per grouped BRC in the file.

    **Trigger with:**
    ```json
    {"file_path": "/path/to/file.brc"}
    ```
    """,
)
def brc_file_orchestrator():
    @task
    def parse_file(**context) -> list[dict]:
        """
        Read file_path from dag_run.conf, send to the parser service
        POST /parse-grouped, and return the list of grouped BRCs.
        """
        conf = context["dag_run"].conf or {}
        file_path = conf.get("file_path")
        if not file_path:
            raise AirflowFailException(
                "No file_path provided in dag_run.conf"
            )

        url = f"{PARSER_SERVICE_URL}/parse-grouped"

        try:
            with open(file_path, "rb") as f:
                response = requests.post(
                    url,
                    files={"file": (os.path.basename(file_path), f)},
                    timeout=120,
                )
        except FileNotFoundError:
            raise AirflowFailException(f"BRC file not found: {file_path}")
        except requests.RequestException as e:
            raise AirflowFailException(
                f"Failed to reach parser service at {url}: {e}"
            )

        if response.status_code != 200:
            raise AirflowFailException(
                f"Parser returned {response.status_code}: {response.text}"
            )

        data = response.json()

        # Check for mandatory reject validation errors
        validation_errors = data.get("validation_errors", [])
        mandatory_rejects = [
            e for e in validation_errors if e.get("severity") == "mandatory_reject"
        ]
        if mandatory_rejects:
            error_msgs = "; ".join(
                e.get("message", str(e)) for e in mandatory_rejects
            )
            raise AirflowFailException(
                f"Parser returned mandatory reject validation errors: {error_msgs}"
            )

        brcs = data.get("brcs", [])
        if not brcs:
            raise AirflowFailException(
                "Parser returned no grouped BRCs from the file"
            )

        print(f"Parsed {len(brcs)} grouped BRC(s) from {file_path}")
        return brcs

    @task
    def trigger_brc_runs(brcs: list[dict], **context) -> list[str]:
        """
        Trigger one brc_process_single DAG run per grouped BRC.

        Uses the Airflow API to trigger DAG runs programmatically,
        since dynamic task generation with TriggerDagRunOperator
        requires knowing the count at parse time.
        """
        from airflow.api.common.trigger_dag import trigger_dag

        dag_run = context["dag_run"]
        triggered_run_ids = []

        for i, grouped_brc in enumerate(brcs):
            run_id = f"orchestrator_{dag_run.run_id}_brc_{i}"
            trigger_dag(
                dag_id="brc_process_single",
                run_id=run_id,
                conf=grouped_brc,
                execution_date=None,
                replace_microseconds=False,
            )
            car = f"{grouped_brc.get('car_initial', '')}{grouped_brc.get('car_number', '')}"
            print(f"Triggered brc_process_single run {run_id} for car {car}")
            triggered_run_ids.append(run_id)

        print(f"Triggered {len(triggered_run_ids)} brc_process_single run(s)")
        return triggered_run_ids

    parsed_brcs = parse_file()
    trigger_brc_runs(parsed_brcs)


brc_file_orchestrator()
