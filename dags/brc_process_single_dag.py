"""
BRC Process Single DAG

Processes a single grouped BRC received via dag_run.conf.
Branches into either the new-BRC or revision path based on
railcar/shopping lookups, then converges to predict and persist.

DAG graph:
    lookup_context → route → [create_new_brc | process_revision]
                                    → predict_codes → persist_predictions
"""

from __future__ import annotations

import logging
import os
import re
from datetime import timedelta

import pendulum
import pyodbc
import requests
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException, AirflowSkipException

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
MODEL_SERVICE_URL = os.environ.get(
    "MODEL_SERVICE_URL", "http://aitx-prediction-local:8000"
)
DATABASE_CONNECTION_STRING = os.environ.get("DATABASE_CONNECTION_STRING", "")
SHOPPING_LOOKBACK_DAYS = 90


def _get_connection() -> pyodbc.Connection:
    """Get a pyodbc connection to the SQL Server database."""
    return pyodbc.connect(DATABASE_CONNECTION_STRING, autocommit=False)


# ---------------------------------------------------------------------------
# Charge conversion — replicates parserClientService.ts convertChargeToDecimal
# ---------------------------------------------------------------------------
def _convert_charge(charge_str: str, sign: str) -> float:
    """Convert a charge string (in cents) to a float dollar amount.

    Replicates the TypeScript ``convertChargeToDecimal`` function:
    ``parseInt(chargeInCents || '0', 10) / 100`` with sign inversion
    when ``sign == 'C'``.
    """
    value = int(charge_str or "0") / 100.0
    return -value if sign == "C" else value


# ---------------------------------------------------------------------------
# Car number parsing — replicates shoppingLookupService.ts parseCarNumber
# ---------------------------------------------------------------------------
_CAR_RE = re.compile(r"^([A-Z]{2,4})(\d+)$", re.IGNORECASE)


def _parse_car_number(car_initial: str, car_number: str) -> tuple[str | None, str | None]:
    """Parse car_initial + car_number into (rptg_mark, car_number).

    Returns (None, None) if the combined value doesn't match the expected
    pattern of 2-4 alpha chars followed by digits.
    """
    combined = f"{car_initial.strip()}{car_number.strip()}"
    m = _CAR_RE.match(combined)
    if not m:
        return None, None
    return m.group(1).upper(), m.group(2)


# ===================================================================
# DAG definition
# ===================================================================
@dag(
    dag_id="brc_process_single",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["brc", "processor"],
    default_args={
        "owner": "aitx",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    doc_md="""
    ### BRC Process Single

    Processes a single grouped BRC received via ``dag_run.conf``.

    1. **lookup_context** — railcar / shopping / shop location lookups
    2. **route** — branch to ``create_new_brc`` or ``process_revision``
    3. **create_new_brc** OR **process_revision**
    4. **predict_codes** — call model service
    5. **persist_predictions** — write to ``brc_detail_predictions``
    """,
)
def brc_process_single():

    # ---------------------------------------------------------------
    # Task 1: lookup_context
    # ---------------------------------------------------------------
    @task
    def lookup_context(**context) -> dict:
        """Look up railcar, shopping, and shop location for this grouped BRC.

        Returns a dict with:
        - railcar_id (int | None)
        - shopping_id (int | None)
        - shopping_brc_id (int | None)  — the branching signal
        - shop_location_id (int | None)
        - grouped_brc (dict) — the original grouped BRC data
        """
        conf = context["dag_run"].conf or {}
        car_initial = conf.get("car_initial", "")
        car_number = conf.get("car_number", "")
        splc = (conf.get("records", [{}])[0]).get("splc", "") if conf.get("records") else ""

        result = {
            "railcar_id": None,
            "shopping_id": None,
            "shopping_brc_id": None,
            "shop_location_id": None,
            "grouped_brc": conf,
        }

        rptg_mark, parsed_car_num = _parse_car_number(car_initial, car_number)

        if not rptg_mark:
            log.warning(
                "Could not parse car number from '%s%s' — creating BRC with NULL foreign keys",
                car_initial, car_number,
            )
            return result

        conn = _get_connection()
        try:
            cursor = conn.cursor()

            # --- Railcar lookup ---
            cursor.execute(
                "SELECT railcar_id FROM brc.railcars WHERE rptg_mark = ? AND car_number = ?",
                rptg_mark, parsed_car_num,
            )
            row = cursor.fetchone()
            if not row:
                log.warning(
                    "Railcar not found for rptg_mark=%s car_number=%s", rptg_mark, parsed_car_num
                )
                return result

            railcar_id = row.railcar_id
            result["railcar_id"] = railcar_id

            # --- Shopping lookup (most recent within 90 days) ---
            cursor.execute(
                """
                SELECT TOP 1
                    shopping_id, brc_id, shop_location_id
                FROM brc.shoppings
                WHERE railcar_id = ?
                  AND arrival_date >= DATEADD(DAY, ?, GETDATE())
                ORDER BY arrival_date DESC, shopping_id DESC
                """,
                railcar_id, -SHOPPING_LOOKBACK_DAYS,
            )
            shopping_row = cursor.fetchone()
            if not shopping_row:
                log.warning(
                    "No shopping within %d days for railcar_id=%d (%s%s)",
                    SHOPPING_LOOKBACK_DAYS, railcar_id, rptg_mark, parsed_car_num,
                )
                return result

            result["shopping_id"] = shopping_row.shopping_id
            result["shopping_brc_id"] = shopping_row.brc_id

            # --- Shop location lookup by SPLC ---
            if splc:
                cursor.execute(
                    "SELECT shop_location_id FROM brc.shop_locations WHERE splc = ?",
                    splc,
                )
                loc_row = cursor.fetchone()
                if loc_row:
                    result["shop_location_id"] = loc_row.shop_location_id
                else:
                    log.warning("Shop location not found for SPLC=%s", splc)
            elif shopping_row.shop_location_id:
                # Fall back to shopping's shop_location_id
                result["shop_location_id"] = shopping_row.shop_location_id

        finally:
            conn.close()

        return result

    # ---------------------------------------------------------------
    # Task 2: route (branch)
    # ---------------------------------------------------------------
    @task.branch
    def route(ctx: dict) -> str:
        """Decide new-BRC vs revision based on shopping_brc_id.

        Also validates for duplicate line numbers before branching.
        """
        grouped_brc = ctx["grouped_brc"]
        records = grouped_brc.get("records", [])

        # Validate: no duplicate line numbers (line_number comes as str from parser)
        line_numbers = [
            int(r["line_number"])
            for r in records
            if r.get("line_number") is not None and str(r["line_number"]).strip()
        ]
        if len(line_numbers) != len(set(line_numbers)):
            dupes = [ln for ln in line_numbers if line_numbers.count(ln) > 1]
            raise AirflowFailException(
                f"Duplicate line numbers in grouped BRC: {sorted(set(dupes))}"
            )

        if ctx.get("shopping_brc_id") is None:
            log.info("shopping_brc_id is NULL — routing to create_new_brc")
            return "create_new_brc"
        else:
            log.info(
                "shopping_brc_id=%s — routing to process_revision",
                ctx["shopping_brc_id"],
            )
            return "process_revision"

    # ---------------------------------------------------------------
    # Task 3: create_new_brc
    # ---------------------------------------------------------------
    @task
    def create_new_brc(ctx: dict) -> dict:
        """Create a new BRC header + details (revision 1).

        Returns {brc_header_id, details: [{brc_detail_id, narrative}]}.
        """
        grouped_brc = ctx["grouped_brc"]
        records = grouped_brc.get("records", [])
        railcar_id = ctx.get("railcar_id")
        shopping_id = ctx.get("shopping_id")
        shop_location_id = ctx.get("shop_location_id")

        conn = _get_connection()
        try:
            cursor = conn.cursor()

            # Auto-generate legacy_estimate_brc_id
            cursor.execute(
                "SELECT ISNULL(MAX(legacy_estimate_brc_id), 0) + 1 FROM brc.brc_headers"
            )
            legacy_brc_id = cursor.fetchone()[0]

            # INSERT header
            cursor.execute(
                """
                INSERT INTO brc.brc_headers (
                    legacy_estimate_brc_id, status_id, revision_number,
                    is_finalized, railcar_id, shopping_id, shop_location_id,
                    enter_date, status_at, created_at, updated_at
                )
                OUTPUT INSERTED.brc_header_id
                VALUES (?, 4, 1, 0, ?, ?, ?, GETDATE(), GETDATE(), GETDATE(), GETDATE())
                """,
                legacy_brc_id, railcar_id, shopping_id, shop_location_id,
            )
            brc_header_id = cursor.fetchone()[0]

            # INSERT details
            details = []
            for rec in records:
                line_num_raw = rec.get("line_number")
                line_num = int(line_num_raw) if line_num_raw is not None and str(line_num_raw).strip() else None
                material_sign = rec.get("material_sign", "")
                labor = _convert_charge(rec.get("labor_charge", "0"), material_sign)
                material = _convert_charge(rec.get("material_charge", "0"), material_sign)
                total = labor + material
                narrative = rec.get("narrative") or None

                cursor.execute(
                    """
                    INSERT INTO brc.brc_details (
                        brc_header_id, legacy_estimate_brc_id,
                        legacy_estimate_brc_detail_id, line_number,
                        line_status_id, line_category_id, chargeback_flag,
                        quantity,
                        legacy_applied_job_code, legacy_applied_qualifier,
                        legacy_why_made_code,
                        labor_charge, material_charge, total_charge,
                        responsibility, narrative, location_on_car,
                        created_at, updated_at
                    )
                    OUTPUT INSERTED.brc_detail_id
                    VALUES (
                        ?, ?, ?, ?,
                        4, 1, 0,
                        ?,
                        ?, ?, ?,
                        ?, ?, ?,
                        ?, ?, ?,
                        GETDATE(), GETDATE()
                    )
                    """,
                    brc_header_id,
                    legacy_brc_id,
                    line_num,  # legacy_estimate_brc_detail_id = line_number
                    line_num,
                    int(rec.get("quantity", "0")),
                    rec.get("applied_job_code", ""),
                    rec.get("applied_qualifier") or None,
                    rec.get("why_made", ""),
                    labor,
                    material,
                    total,
                    rec.get("responsibility_code", ""),
                    narrative,
                    rec.get("location_on_car") or None,
                )
                detail_id = cursor.fetchone()[0]
                details.append({
                    "brc_detail_id": detail_id,
                    "narrative": narrative or "",
                })

            # Link shopping to new header
            if shopping_id is not None:
                cursor.execute(
                    """
                    UPDATE brc.shoppings
                    SET brc_id = ?, brc_date = GETDATE()
                    WHERE shopping_id = ?
                    """,
                    brc_header_id, shopping_id,
                )

            conn.commit()
            log.info(
                "Created new BRC header_id=%d with %d details (revision 1)",
                brc_header_id, len(details),
            )
            return {"brc_header_id": brc_header_id, "details": details}

        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ---------------------------------------------------------------
    # Task 4: process_revision
    # ---------------------------------------------------------------
    @task
    def process_revision(ctx: dict) -> dict:
        """Process a revision to an existing BRC.

        If no changes detected, raises AirflowSkipException to cascade-skip
        downstream predict and persist tasks.

        Returns {brc_header_id, details: [{brc_detail_id, narrative}]}.
        """
        grouped_brc = ctx["grouped_brc"]
        records = grouped_brc.get("records", [])
        brc_header_id = ctx["shopping_brc_id"]

        conn = _get_connection()
        try:
            cursor = conn.cursor()

            # Fetch current header revision_number
            cursor.execute(
                "SELECT revision_number FROM brc.brc_headers WHERE brc_header_id = ?",
                brc_header_id,
            )
            header_row = cursor.fetchone()
            if not header_row:
                raise AirflowFailException(
                    f"BRC header not found: brc_header_id={brc_header_id}"
                )
            current_rev = header_row.revision_number

            # Fetch active (non-removed) details with line_number
            cursor.execute(
                """
                SELECT brc_detail_id, line_number,
                       legacy_applied_job_code, legacy_applied_qualifier,
                       legacy_why_made_code, quantity,
                       labor_charge, material_charge,
                       responsibility, narrative, location_on_car
                FROM brc.brc_details
                WHERE brc_header_id = ?
                  AND (removed_at_revision IS NULL)
                  AND (line_number IS NOT NULL)
                """,
                brc_header_id,
            )
            existing_details = {
                row.line_number: row for row in cursor.fetchall()
            }

            # ----- Change detection -----
            parsed_line_numbers = set()
            has_changes = False

            for rec in records:
                ln_raw = rec.get("line_number")
                ln = int(ln_raw) if ln_raw is not None and str(ln_raw).strip() else None
                if ln is not None:
                    parsed_line_numbers.add(ln)

                existing = existing_details.get(ln)
                if existing is None:
                    # New line — that's a change
                    has_changes = True
                    continue

                material_sign = rec.get("material_sign", "")
                labor = _convert_charge(rec.get("labor_charge", "0"), material_sign)
                material = _convert_charge(rec.get("material_charge", "0"), material_sign)

                # Compare fields (matching brcRevisionService.ts recordHasChanges)
                if (
                    int(rec.get("quantity", "0")) != int(existing.quantity)
                    or rec.get("applied_job_code", "") != (existing.legacy_applied_job_code or "")
                    or (rec.get("applied_qualifier") or None) != existing.legacy_applied_qualifier
                    or rec.get("why_made", "") != (existing.legacy_why_made_code or "")
                    or abs(labor - float(existing.labor_charge)) > 0.001
                    or abs(material - float(existing.material_charge)) > 0.001
                    or rec.get("responsibility_code", "") != (existing.responsibility or "")
                    or (rec.get("narrative") or None) != existing.narrative
                    or (rec.get("location_on_car") or None) != existing.location_on_car
                ):
                    has_changes = True

            # Check for orphaned lines (in DB but not in parsed file)
            existing_line_numbers = set(existing_details.keys())
            orphaned = existing_line_numbers - parsed_line_numbers
            if orphaned:
                has_changes = True

            if not has_changes:
                log.info(
                    "No changes detected for brc_header_id=%d — skipping revision",
                    brc_header_id,
                )
                raise AirflowSkipException("No changes detected — revision skipped")

            # ----- Apply revision -----
            new_rev = current_rev + 1
            log.info(
                "Changes detected for brc_header_id=%d — applying revision %d",
                brc_header_id, new_rev,
            )

            # (a) Snapshot ALL current details to brc_detail_revisions
            cursor.execute(
                """
                INSERT INTO brc.brc_detail_revisions (
                    brc_header_id, brc_detail_id, revision_number,
                    legacy_estimate_brc_detail_id, legacy_estimate_brc_id,
                    legacy_line_status_id, line_status_id,
                    quantity, job_code_id,
                    legacy_applied_job_code, qualifier_id, legacy_applied_qualifier,
                    why_made_code_id, legacy_why_made_code,
                    labor_charge, material_charge, total_charge,
                    chargeback_flag, chargeback_labor, chargeback_material, chargeback_total,
                    line_category_id, responsibility,
                    narrative, internal_notes, shop_notes,
                    line_number, removed_at_revision
                )
                SELECT
                    brc_header_id, brc_detail_id, ?,
                    legacy_estimate_brc_detail_id, legacy_estimate_brc_id,
                    legacy_line_status_id, line_status_id,
                    quantity, job_code_id,
                    legacy_applied_job_code, qualifier_id, legacy_applied_qualifier,
                    why_made_code_id, legacy_why_made_code,
                    labor_charge, material_charge, total_charge,
                    chargeback_flag, chargeback_labor, chargeback_material, chargeback_total,
                    line_category_id, responsibility,
                    narrative, internal_notes, shop_notes,
                    line_number, removed_at_revision
                FROM brc.brc_details
                WHERE brc_header_id = ?
                """,
                current_rev, brc_header_id,
            )

            # (b) Increment revision_number on header
            cursor.execute(
                """
                UPDATE brc.brc_headers
                SET revision_number = ?, updated_at = GETDATE()
                WHERE brc_header_id = ?
                """,
                new_rev, brc_header_id,
            )

            # (c) Mark orphaned lines (in DB but not in parsed file)
            if orphaned:
                orphan_placeholders = ",".join("?" for _ in orphaned)
                cursor.execute(
                    f"""
                    UPDATE brc.brc_details
                    SET removed_at_revision = ?
                    WHERE brc_header_id = ?
                      AND line_number IN ({orphan_placeholders})
                      AND removed_at_revision IS NULL
                    """,
                    new_rev, brc_header_id, *orphaned,
                )

            # (d) Update existing / insert new details
            # Get legacy_estimate_brc_id from header
            cursor.execute(
                "SELECT legacy_estimate_brc_id FROM brc.brc_headers WHERE brc_header_id = ?",
                brc_header_id,
            )
            legacy_brc_id = cursor.fetchone().legacy_estimate_brc_id

            for rec in records:
                ln_raw = rec.get("line_number")
                ln = int(ln_raw) if ln_raw is not None and str(ln_raw).strip() else None
                material_sign = rec.get("material_sign", "")
                labor = _convert_charge(rec.get("labor_charge", "0"), material_sign)
                material = _convert_charge(rec.get("material_charge", "0"), material_sign)
                total = labor + material
                narrative = rec.get("narrative") or None

                existing = existing_details.get(ln)
                if existing is not None:
                    # UPDATE existing detail
                    cursor.execute(
                        """
                        UPDATE brc.brc_details
                        SET line_status_id = 4,
                            quantity = ?,
                            legacy_applied_job_code = ?,
                            legacy_applied_qualifier = ?,
                            legacy_why_made_code = ?,
                            labor_charge = ?,
                            material_charge = ?,
                            total_charge = ?,
                            responsibility = ?,
                            narrative = ?,
                            location_on_car = ?,
                            updated_at = GETDATE()
                        WHERE brc_detail_id = ?
                        """,
                        int(rec.get("quantity", "0")),
                        rec.get("applied_job_code", ""),
                        rec.get("applied_qualifier") or None,
                        rec.get("why_made", ""),
                        labor,
                        material,
                        total,
                        rec.get("responsibility_code", ""),
                        narrative,
                        rec.get("location_on_car") or None,
                        existing.brc_detail_id,
                    )
                else:
                    # INSERT new detail
                    cursor.execute(
                        """
                        INSERT INTO brc.brc_details (
                            brc_header_id, legacy_estimate_brc_id,
                            legacy_estimate_brc_detail_id, line_number,
                            line_status_id, line_category_id, chargeback_flag,
                            quantity,
                            legacy_applied_job_code, legacy_applied_qualifier,
                            legacy_why_made_code,
                            labor_charge, material_charge, total_charge,
                            responsibility, narrative, location_on_car,
                            created_at, updated_at
                        )
                        OUTPUT INSERTED.brc_detail_id
                        VALUES (
                            ?, ?, ?, ?,
                            4, 1, 0,
                            ?,
                            ?, ?, ?,
                            ?, ?, ?,
                            ?, ?, ?,
                            GETDATE(), GETDATE()
                        )
                        """,
                        brc_header_id,
                        legacy_brc_id,
                        ln,  # legacy_estimate_brc_detail_id = line_number
                        ln,
                        int(rec.get("quantity", "0")),
                        rec.get("applied_job_code", ""),
                        rec.get("applied_qualifier") or None,
                        rec.get("why_made", ""),
                        labor,
                        material,
                        total,
                        rec.get("responsibility_code", ""),
                        narrative,
                        rec.get("location_on_car") or None,
                    )

            conn.commit()

            # Fetch ALL active details for prediction
            cursor.execute(
                """
                SELECT brc_detail_id, narrative
                FROM brc.brc_details
                WHERE brc_header_id = ?
                  AND removed_at_revision IS NULL
                """,
                brc_header_id,
            )
            all_details = [
                {
                    "brc_detail_id": r.brc_detail_id,
                    "narrative": r.narrative or "",
                }
                for r in cursor.fetchall()
            ]

            log.info(
                "Applied revision %d to brc_header_id=%d — %d active details",
                new_rev, brc_header_id, len(all_details),
            )
            return {"brc_header_id": brc_header_id, "details": all_details}

        except AirflowSkipException:
            raise
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ---------------------------------------------------------------
    # Task 5: predict_codes (convergence point)
    # ---------------------------------------------------------------
    @task(trigger_rule="none_failed_min_one_success")
    def predict_codes(**context) -> list[dict]:
        """Call the model prediction service for all BRC details.

        Pulls the brc_result from whichever branch executed
        (create_new_brc or process_revision) via XCom.

        Returns a flat list of prediction rows:
        [{brc_detail_id, prediction_type, rank, label, probability}, ...]
        """
        ti = context["ti"]

        # Pull from whichever branch ran — one will be None (skipped)
        brc_result = ti.xcom_pull(task_ids="create_new_brc")
        if brc_result is None:
            brc_result = ti.xcom_pull(task_ids="process_revision")
        if brc_result is None:
            log.warning("No BRC result from either branch — skipping")
            return []

        details = brc_result.get("details", [])
        if not details:
            log.warning("No details to predict — skipping")
            return []

        # Build request body
        items = [
            {"id": d["brc_detail_id"], "description": d["narrative"]}
            for d in details
            if d.get("narrative")  # model requires non-empty description
        ]

        if not items:
            log.warning("No details with narratives — skipping prediction")
            return []

        url = f"{MODEL_SERVICE_URL}/predict"
        try:
            response = requests.post(
                url,
                json={"items": items},
                timeout=120,
            )
        except requests.RequestException as e:
            raise AirflowFailException(
                f"Failed to reach model service at {url}: {e}"
            )

        if response.status_code != 200:
            raise AirflowFailException(
                f"Model service returned {response.status_code}: {response.text}"
            )

        data = response.json()
        predictions = []

        # Process job_code predictions
        for item in data.get("job_code_pred", []):
            detail_id = item["id"]
            for rank_idx, (label, prob) in enumerate(
                zip(item["topk_labels"], item["topk_probs"]), start=1
            ):
                predictions.append({
                    "brc_detail_id": detail_id,
                    "prediction_type": "job_code",
                    "rank": rank_idx,
                    "label": label,
                    "probability": prob,
                })

        # Process why_made predictions
        for item in data.get("why_made_pred", []):
            detail_id = item["id"]
            for rank_idx, (label, prob) in enumerate(
                zip(item["topk_labels"], item["topk_probs"]), start=1
            ):
                predictions.append({
                    "brc_detail_id": detail_id,
                    "prediction_type": "why_made",
                    "rank": rank_idx,
                    "label": label,
                    "probability": prob,
                })

        log.info(
            "Generated %d prediction rows for %d details",
            len(predictions), len(items),
        )
        return predictions

    # ---------------------------------------------------------------
    # Task 6: persist_predictions
    # ---------------------------------------------------------------
    @task
    def persist_predictions(predictions: list[dict]) -> dict:
        """Persist prediction results to brc.brc_detail_predictions.

        Uses DELETE + INSERT keyed on (brc_detail_id, prediction_type, rank)
        for idempotent re-runs and re-prediction on revisions.
        """
        if not predictions:
            log.info("No predictions to persist")
            return {"rows_written": 0}

        conn = _get_connection()
        try:
            cursor = conn.cursor()

            # Collect unique detail IDs to clear old predictions
            detail_ids = list({p["brc_detail_id"] for p in predictions})

            # Delete existing predictions for these details (idempotent)
            placeholders = ",".join("?" for _ in detail_ids)
            cursor.execute(
                f"DELETE FROM brc.brc_detail_predictions WHERE brc_detail_id IN ({placeholders})",
                *detail_ids,
            )

            # Bulk insert new predictions
            for pred in predictions:
                cursor.execute(
                    """
                    INSERT INTO brc.brc_detail_predictions (
                        brc_detail_id, prediction_type, rank,
                        predicted_label, probability, model_version
                    )
                    VALUES (?, ?, ?, ?, ?, NULL)
                    """,
                    pred["brc_detail_id"],
                    pred["prediction_type"],
                    pred["rank"],
                    pred["label"],
                    pred["probability"],
                )

            conn.commit()
            log.info("Persisted %d prediction rows", len(predictions))
            return {"rows_written": len(predictions)}

        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ---------------------------------------------------------------
    # DAG wiring
    # ---------------------------------------------------------------
    ctx = lookup_context()
    branch = route(ctx)

    new_result = create_new_brc(ctx)
    rev_result = process_revision(ctx)

    # Branch selects one path; Airflow skips the other
    branch >> [new_result, rev_result]

    # Converge: predict_codes pulls from whichever branch ran via XCom
    predictions = predict_codes()
    persisted = persist_predictions(predictions)

    # Set dependencies for convergence
    [new_result, rev_result] >> predictions


brc_process_single()
