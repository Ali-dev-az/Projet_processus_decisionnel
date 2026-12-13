"""Great Expectations quality gate for Lakehouse Bronze -> Silver & Silver contract."""

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import great_expectations as gx
import pandas as pd
from deltalake import DeltaTable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from schema_config import (  # noqa: E402
    BRONZE_PATH,
    OP_SETTINGS,
    SENSOR_BOUNDS,
    SILVER_COLUMNS,
    SILVER_NUMERIC_COLUMNS,
    SILVER_PATH,
    get_minio_config,
    resolve_host,
    s3a_to_s3_uri,
)

PROJECT_ROOT = SCRIPT_DIR.parent
GX_DIR = SCRIPT_DIR / "great_expectations"
REPORT_PATH = SCRIPT_DIR / "great_expectations_report.json"

ISO8601_REGEX = (
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$"
)


def get_deltalake_storage_options() -> dict:
    minio = get_minio_config()
    return {
        "AWS_ENDPOINT_URL": minio["endpoint"],
        "AWS_ACCESS_KEY_ID": minio["access_key"],
        "AWS_SECRET_ACCESS_KEY": minio["secret_key"],
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        "AWS_REGION": "us-east-1",
    }


def load_delta_pandas(s3a_path: str) -> pd.DataFrame:
    uri = s3a_to_s3_uri(s3a_path)
    dt = DeltaTable(uri, storage_options=get_deltalake_storage_options())
    return dt.to_pandas()


def build_expectations(layer: str) -> list:
    """Create the Great Expectations rules matching the DOCX Data Contract."""
    expectations = []

    for column in SILVER_COLUMNS:
        expectations.append(gx.expectations.ExpectColumnToExist(column=column))
        expectations.append(
            gx.expectations.ExpectColumnValuesToNotBeNull(column=column)
        )

    for column in ["unit_id", "time_cycles"]:
        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=1,
            )
        )

    for column in SILVER_NUMERIC_COLUMNS:
        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=-1e308,
                max_value=1e308,
            )
        )

    for sensor, (low, high) in SENSOR_BOUNDS.items():
        expectations.append(
            gx.expectations.ExpectColumnValuesToBeBetween(
                column=sensor,
                min_value=low,
                max_value=high,
            )
        )

    if layer == "bronze":
        expectations.append(
            gx.expectations.ExpectColumnValuesToMatchRegex(
                column="event_timestamp",
                regex=ISO8601_REGEX,
            )
        )
    else:
        expectations.append(
            gx.expectations.ExpectCompoundColumnsToBeUnique(
                column_list=["unit_id", "time_cycles"]
            )
        )

    return expectations


def get_or_create_gx_context() -> gx.data_context.AbstractDataContext:
    GX_DIR.mkdir(parents=True, exist_ok=True)
    yml_path = GX_DIR / "great_expectations.yml"
    if yml_path.exists():
        return gx.get_context(mode="file", project_root_dir=str(GX_DIR))
    return gx.get_context(mode="file", project_root_dir=str(GX_DIR))


def record_postgres_metrics(
    layer: str,
    total_rows: int,
    valid_rows: int,
    quarantined_rows: int,
    success_rate_pct: float,
) -> None:
    """Persist quality_check_metrics into PostgreSQL bi_gold if available."""
    pg_host = os.environ.get("PGHOST") or resolve_host("postgres", "")
    if not pg_host:
        print("PostgreSQL non detecte (hors phase Wissal) : metriques non ecrites en BDD.")
        return

    try:
        import psycopg2  # type: ignore

        conn = psycopg2.connect(
            host=pg_host,
            port=int(os.environ.get("PGPORT", "5432")),
            dbname=os.environ.get("POSTGRES_BI_DB", "bi_gold"),
            user=os.environ.get("POSTGRES_USER", "postgres"),
            password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
            connect_timeout=3,
        )
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO quality_check_metrics
                        (layer, total_rows, valid_rows, quarantined_rows, success_rate_pct)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    ("SILVER", total_rows, valid_rows, quarantined_rows, success_rate_pct),
                )
        conn.close()
        print("Metriques enregistrees dans PostgreSQL (quality_check_metrics).")
    except Exception as exc:
        print(f"Note PostgreSQL (ignoree sans bloquer) : {exc}")


def run_validation(layer: str, strict: bool) -> int:
    target_path = BRONZE_PATH if layer == "bronze" else SILVER_PATH
    print("\n========== GREAT EXPECTATIONS ==========")
    print(f"Couche controlee : {layer.upper()} ({target_path})")

    df = load_delta_pandas(target_path)
    total_rows = len(df)
    print(f"Nombre total de lignes : {total_rows}")
    print(f"Nombre de colonnes     : {len(df.columns)}")

    if total_rows == 0:
        raise ValueError(f"Table vide : {target_path}")

    missing_columns = [c for c in SILVER_COLUMNS if c not in df.columns]
    if missing_columns:
        raise ValueError(f"Colonnes obligatoires absentes : {missing_columns}")

    # Convert string/object timestamps cleanly on Silver if needed; keep string on Bronze for regex
    df_eval = df.copy()
    if layer == "bronze" and "event_timestamp" in df_eval.columns:
        df_eval["event_timestamp"] = df_eval["event_timestamp"].where(
            df_eval["event_timestamp"].notna(), None
        )

    context = get_or_create_gx_context()

    ds_name = f"{layer}_pandas_datasource"
    asset_name = f"{layer}_telemetry_asset"
    batch_name = f"{layer}_batch"
    suite_name = f"{layer}_quality_suite"
    val_name = f"{layer}_validation"

    datasource = context.data_sources.add_or_update_pandas(name=ds_name)
    try:
        asset = datasource.get_asset(asset_name)
    except LookupError:
        asset = datasource.add_dataframe_asset(name=asset_name)

    try:
        batch_definition = asset.get_batch_definition(batch_name)
    except LookupError:
        batch_definition = asset.add_batch_definition_whole_dataframe(name=batch_name)

    suite = gx.ExpectationSuite(
        name=suite_name,
        expectations=build_expectations(layer),
    )
    suite = context.suites.add_or_update(suite)

    validation = gx.ValidationDefinition(
        name=val_name,
        data=batch_definition,
        suite=suite,
    )
    validation = context.validation_definitions.add_or_update(validation)

    print("Execution des controles qualite Great Expectations...")
    result = validation.run(
        batch_parameters={"dataframe": df_eval},
        result_format="COMPLETE",
    )

    bad_indices = set()
    failed_rules = []
    for item in result.results:
        if not item.success:
            cfg = item.expectation_config
            col_name = cfg.kwargs.get("column") or cfg.kwargs.get("column_list", "-")
            failed_rules.append(f"{cfg.type} (colonne={col_name})")
            res_dict = item.result or {}
            for idx in res_dict.get("unexpected_index_list") or []:
                bad_indices.add(idx)

    quarantined_rows = len(bad_indices)
    valid_rows = max(0, total_rows - quarantined_rows)
    success_rate_pct = round((valid_rows / total_rows) * 100.0, 2) if total_rows else 0.0

    # Build Data Docs (HTML)
    context.build_data_docs()

    print("\n========== RESULTATS ==========")
    print("Statut global          :", "SUCCESS" if result.success else "WARNINGS (rejets detectes)")
    print("Controles evalues      :", result.statistics["evaluated_expectations"])
    print("Controles reussis      :", result.statistics["successful_expectations"])
    print("Controles echoues      :", result.statistics["unsuccessful_expectations"])
    print(f"Lignes conformes       : {valid_rows}/{total_rows} ({success_rate_pct}%)")
    print(f"Lignes a quarantainer  : {quarantined_rows}")
    if failed_rules:
        print("Regles violees         :", ", ".join(failed_rules))

    report = {
        "project": "MaintiPredictive",
        "layer": layer,
        "source_uri": target_path,
        "checked_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "rows": total_rows,
        "valid_rows": valid_rows,
        "quarantined_rows": quarantined_rows,
        "success_rate_pct": success_rate_pct,
        "columns": len(df.columns),
        "great_expectations_version": gx.__version__,
        "success": result.success,
        "statistics": result.statistics,
        "failed_rules": failed_rules,
        "data_docs_dir": str(GX_DIR / "uncommitted" / "data_docs" / "local_site"),
        "results": result.to_json_dict(),
    }

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(REPORT_PATH, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=4, ensure_ascii=False, default=str)
    print(f"Rapport JSON           : {REPORT_PATH}")
    print(f"Data Docs HTML         : {GX_DIR / 'uncommitted' / 'data_docs' / 'local_site'}")

    record_postgres_metrics(
        layer=layer,
        total_rows=total_rows,
        valid_rows=valid_rows,
        quarantined_rows=quarantined_rows,
        success_rate_pct=success_rate_pct,
    )

    if valid_rows == 0:
        print("ERREUR CRITIQUE : aucune ligne valide dans le lot.")
        return 1
    if (strict or layer == "silver") and not result.success:
        print("ECHEC STRICT : des attentes Great Expectations ont echoue.")
        return 1
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Controle qualite Great Expectations (entree Silver / table Silver)"
    )
    parser.add_argument(
        "--layer",
        choices=["bronze", "silver"],
        default="bronze",
        help="Couche a valider : bronze (porte d'entree Silver par defaut) ou silver",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Retourne un code d'erreur si au moins une ligne echoue",
    )
    args = parser.parse_args()
    raise SystemExit(run_validation(layer=args.layer, strict=args.strict))


if __name__ == "__main__":
    main()
