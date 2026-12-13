"""Airflow DAGs orchestrating the Predictive Maintenance Lakehouse pipeline."""

from datetime import datetime, timedelta

from airflow import DAG  # type: ignore
from airflow.models.param import Param  # type: ignore
from airflow.operators.bash import BashOperator  # type: ignore

DEFAULT_ARGS = {
    "owner": "wissal_gov_ops",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="predictive_maintenance_pipeline",
    description="Orchestration complete : GE Quality Check -> Silver -> Gold Inference -> Gold Cube -> RGPD Logs",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@hourly",
    catchup=False,
    tags=["maintenance-predictive", "lakehouse", "kappa"],
    params={"window_size": Param(5, type="integer", minimum=1, maximum=30)},
) as pipeline_dag:
    task_ge_quality_check = BashOperator(
        task_id="task_ge_quality_check",
        bash_command="docker exec spark-master python /opt/project/ali_ingestion_lakehouse/run_ge_validation.py",
    )

    task_silver_transform = BashOperator(
        task_id="task_silver_transform",
        bash_command="docker exec spark-master spark-submit /opt/project/ali_ingestion_lakehouse/silver_transform.py",
    )

    task_gold_features_and_inference = BashOperator(
        task_id="task_gold_features_and_inference",
        bash_command=(
            "docker exec spark-master spark-submit "
            "/opt/project/adam_ml_analytics/gold_inference.py "
            "--window-size {{ params.window_size }}"
        ),
    )

    task_gold_cube_sparksql = BashOperator(
        task_id="task_gold_cube_sparksql",
        bash_command=(
            "docker exec spark-master spark-submit "
            "/opt/project/adam_ml_analytics/gold_cube_sparksql.py "
            "--window-size {{ params.window_size }}"
        ),
    )

    task_pseudonymize_logs = BashOperator(
        task_id="task_pseudonymize_logs",
        bash_command="docker exec spark-master python /opt/project/wissal_gov_ops_bi/governance/pseudonymize_logs.py",
    )

    (
        task_ge_quality_check
        >> task_silver_transform
        >> task_gold_features_and_inference
        >> task_gold_cube_sparksql
        >> task_pseudonymize_logs
    )


with DAG(
    dag_id="predictive_maintenance_retrain",
    description="Reentrainement hebdomadaire / manuel Spark MLlib + promotion Production MLflow",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@weekly",
    catchup=False,
    tags=["maintenance-predictive", "mlflow", "retrain"],
) as retrain_dag:
    task_train_mllib_mlflow = BashOperator(
        task_id="task_train_mllib_mlflow",
        bash_command="docker exec spark-master spark-submit /opt/project/adam_ml_analytics/train_mllib_mlflow.py",
    )
