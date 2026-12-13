"""Bootstrap Superset: register PostgreSQL bi_gold, datasets, charts, and dashboard."""

import json
import os
from pathlib import Path

from superset import db  # type: ignore
from superset.app import create_app  # type: ignore

PG_USER = os.environ.get("POSTGRES_USER", "postgres")
PG_PASS = os.environ.get("POSTGRES_PASSWORD", "postgres")
PG_DB = os.environ.get("POSTGRES_BI_DB", "bi_gold")
SQLALCHEMY_URI = f"postgresql+psycopg2://{PG_USER}:{PG_PASS}@postgres:5432/{PG_DB}"

EXPORT_JSON_PATH = Path("/app/superset_exports/fleet_health_dashboard.json")


def ensure_database():
    from superset.models.core import Database  # type: ignore

    database = db.session.query(Database).filter_by(database_name="bi_gold").first()
    if not database:
        database = Database(
            database_name="bi_gold",
            sqlalchemy_uri=SQLALCHEMY_URI,
            expose_in_sqllab=True,
            allow_ctas=False,
            allow_cvas=False,
            allow_dml=False,
        )
        db.session.add(database)
        db.session.commit()
        print("Database bi_gold enregistree dans Superset.")
    return database


def ensure_datasets(database):
    from superset.connectors.sqla.models import SqlaTable  # type: ignore

    tables = [
        "gold_cube_fleet_health",
        "gold_engine_predictions",
        "quality_check_metrics",
        "maintenance_logs_pseudonymized",
    ]
    created = {}
    for table_name in tables:
        ds = (
            db.session.query(SqlaTable)
            .filter_by(table_name=table_name, database_id=database.id)
            .first()
        )
        if not ds:
            ds = SqlaTable(
                table_name=table_name,
                database_id=database.id,
                schema="public",
            )
            db.session.add(ds)
            db.session.commit()
        ds.fetch_metadata()
        db.session.commit()
        created[table_name] = ds
        print(f"Dataset Superset synchronise : {table_name} (id={ds.id})")
    return created


def ensure_dashboard(datasets):
    from superset.models.dashboard import Dashboard  # type: ignore
    from superset.models.slice import Slice  # type: ignore

    cube_ds = datasets["gold_cube_fleet_health"]
    pred_ds = datasets["gold_engine_predictions"]
    qual_ds = datasets["quality_check_metrics"]

    chart_specs = [
        {
            "slice_name": "Repartition Flotte par Criticite",
            "viz_type": "pie",
            "datasource": cube_ds,
            "params": {
                "datasource": f"{cube_ds.id}__table",
                "viz_type": "pie",
                "groupby": ["criticality_level"],
                "metric": {
                    "expressionType": "SIMPLE",
                    "column": {"column_name": "engine_count"},
                    "aggregate": "MAX",
                    "label": "Moteurs",
                },
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SQL",
                        "sqlExpression": "criticality_level IS NOT NULL AND cycle_bucket IS NULL",
                    }
                ],
                "show_labels": True,
                "label_type": "key_value_percent",
            },
        },
        {
            "slice_name": "RUL Moyenne par Segment de Cycles et Criticite",
            "viz_type": "dist_bar",
            "datasource": cube_ds,
            "params": {
                "datasource": f"{cube_ds.id}__table",
                "viz_type": "dist_bar",
                "groupby": ["cycle_bucket"],
                "columns": ["criticality_level"],
                "metrics": [
                    {
                        "expressionType": "SIMPLE",
                        "column": {"column_name": "avg_predicted_rul"},
                        "aggregate": "AVG",
                        "label": "RUL Moyenne",
                    }
                ],
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SQL",
                        "sqlExpression": "criticality_level IS NOT NULL AND cycle_bucket IS NOT NULL",
                    }
                ],
            },
        },
        {
            "slice_name": "Cube Analytique Flotte (Gold)",
            "viz_type": "table",
            "datasource": cube_ds,
            "params": {
                "datasource": f"{cube_ds.id}__table",
                "viz_type": "table",
                "query_mode": "raw",
                "all_columns": [
                    "criticality_level",
                    "cycle_bucket",
                    "window_size_used",
                    "engine_count",
                    "avg_predicted_rul",
                    "min_predicted_rul",
                    "imminent_failure_count",
                    "fleet_availability_pct",
                ],
                "row_limit": 100,
            },
        },
        {
            "slice_name": "Top Moteurs Critiques (RUL <= 15)",
            "viz_type": "table",
            "datasource": pred_ds,
            "params": {
                "datasource": f"{pred_ds.id}__table",
                "viz_type": "table",
                "query_mode": "raw",
                "all_columns": [
                    "unit_id",
                    "time_cycles",
                    "predicted_rul",
                    "criticality_level",
                    "window_size_used",
                    "model_version",
                ],
                "adhoc_filters": [
                    {
                        "clause": "WHERE",
                        "expressionType": "SQL",
                        "sqlExpression": "criticality_level = 'CRITIQUE'",
                    }
                ],
                "row_limit": 50,
            },
        },
        {
            "slice_name": "Conformite Qualite Great Expectations",
            "viz_type": "table",
            "datasource": qual_ds,
            "params": {
                "datasource": f"{qual_ds.id}__table",
                "viz_type": "table",
                "query_mode": "raw",
                "all_columns": [
                    "check_id",
                    "layer",
                    "total_rows",
                    "valid_rows",
                    "quarantined_rows",
                    "success_rate_pct",
                    "checked_at",
                ],
                "row_limit": 20,
            },
        },
    ]

    slices = []
    for spec in chart_specs:
        sl = db.session.query(Slice).filter_by(slice_name=spec["slice_name"]).first()
        if not sl:
            sl = Slice(
                slice_name=spec["slice_name"],
                viz_type=spec["viz_type"],
                datasource_id=spec["datasource"].id,
                datasource_type="table",
                params=json.dumps(spec["params"]),
            )
            db.session.add(sl)
        else:
            sl.viz_type = spec["viz_type"]
            sl.datasource_id = spec["datasource"].id
            sl.params = json.dumps(spec["params"])
        db.session.commit()
        slices.append(sl)

    dash_title = "Maintenance Predictive IoT - Dashboard Metier Flotte"
    dash = db.session.query(Dashboard).filter_by(dashboard_title=dash_title).first()
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1", "ROW-2", "ROW-3"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": dash_title}},
        "ROW-1": {
            "type": "ROW",
            "id": "ROW-1",
            "children": ["CHART-0", "CHART-1"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "ROW-2": {
            "type": "ROW",
            "id": "ROW-2",
            "children": ["CHART-2"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "ROW-3": {
            "type": "ROW",
            "id": "ROW-3",
            "children": ["CHART-3", "CHART-4"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
    }
    widths = [6, 6, 12, 6, 6]
    for idx, sl in enumerate(slices):
        position[f"CHART-{idx}"] = {
            "type": "CHART",
            "id": f"CHART-{idx}",
            "children": [],
            "meta": {
                "width": widths[idx],
                "height": 50,
                "chartId": sl.id,
                "sliceName": sl.slice_name,
            },
        }

    if not dash:
        dash = Dashboard(
            dashboard_title=dash_title,
            slug="maintenance-predictive-flotte",
            published=True,
            position_json=json.dumps(position),
            slices=slices,
        )
        db.session.add(dash)
    else:
        dash.published = True
        dash.position_json = json.dumps(position)
        dash.slices = slices
    db.session.commit()
    print(f"Dashboard Superset pret : {dash_title} (id={dash.id})")

    EXPORT_JSON_PATH.parent.mkdir(parents=True, exist_ok=True)
    export_payload = {
        "dashboard_title": dash_title,
        "slug": "maintenance-predictive-flotte",
        "database": "bi_gold",
        "datasets": list(datasets.keys()),
        "charts": [{"id": s.id, "name": s.slice_name, "viz_type": s.viz_type} for s in slices],
    }
    EXPORT_JSON_PATH.write_text(json.dumps(export_payload, indent=2), encoding="utf-8")


def main() -> None:
    app = create_app()
    with app.app_context():
        database = ensure_database()
        datasets = ensure_datasets(database)
        ensure_dashboard(datasets)


if __name__ == "__main__":
    main()
