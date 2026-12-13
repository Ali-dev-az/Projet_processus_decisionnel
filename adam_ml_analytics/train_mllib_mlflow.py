"""Distributed Spark MLlib training & MLflow Registry tracking on NASA C-MAPSS."""

import argparse
import math
import sys
from pathlib import Path

import mlflow  # type: ignore
import mlflow.spark  # type: ignore
from mlflow.tracking import MlflowClient  # type: ignore
from pyspark.ml import Pipeline  # type: ignore
from pyspark.ml.classification import RandomForestClassifier  # type: ignore
from pyspark.ml.evaluation import (  # type: ignore
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
    RegressionEvaluator,
)
from pyspark.ml.feature import StandardScaler, VectorAssembler  # type: ignore
from pyspark.ml.regression import GBTRegressor  # type: ignore

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from feature_engineering import (  # noqa: E402
    FAILURE_CLASSIFIER_NAME,
    FEATURE_COLUMNS,
    MLFLOW_DFS_TMPDIR,
    MLFLOW_EXPERIMENT_NAME,
    RAW_CMAPSS_S3A,
    RUL_REGRESSOR_NAME,
    create_spark_session,
    get_mlflow_tracking_uri,
    load_cmapss_test_last_cycle_df,
    load_cmapss_train_df,
)


def compute_nasa_asymmetric_score(pred_rows) -> float:
    """Compute official NASA C-MAPSS asymmetric score (late predictions penalized more)."""
    score = 0.0
    for row in pred_rows:
        d = float(row["prediction"]) - float(row["rul"])
        if d < 0:
            score += math.expm1(-d / 13.0)
        else:
            score += math.expm1(d / 10.0)
    return float(score)


def promote_model_to_production(client: MlflowClient, model_name: str, version: str) -> None:
    """Promote registered model version to Production stage and alias."""
    client.transition_model_version_stage(
        name=model_name,
        version=version,
        stage="Production",
        archive_existing_versions=True,
    )
    client.set_registered_model_alias(
        name=model_name,
        alias="Production",
        version=version,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Entrainement Spark MLlib (RUL Regression + Classification) avec MLflow"
    )
    parser.add_argument("--window-size", type=int, default=5)
    parser.add_argument(
        "--datasets",
        default="FD001,FD002,FD003,FD004",
        help="Sous-ensembles NASA C-MAPSS separes par virgule",
    )
    args = parser.parse_args()
    datasets = tuple(d.strip() for d in args.datasets.split(",") if d.strip())

    spark = create_spark_session("MaintiPredictive-Train-MLlib")
    tracking_uri = get_mlflow_tracking_uri()
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(MLFLOW_EXPERIMENT_NAME)
    client = MlflowClient(tracking_uri=tracking_uri)

    print(f"MLflow Tracking URI : {tracking_uri}")
    print(f"Datasets C-MAPSS    : {datasets} (source={RAW_CMAPSS_S3A})")
    print(f"Fenetre glissante   : {args.window_size}")

    train_df = load_cmapss_train_df(
        spark, datasets=datasets, raw_base_uri=RAW_CMAPSS_S3A, window_size=args.window_size
    ).cache()
    test_df = load_cmapss_test_last_cycle_df(
        spark, datasets=datasets, raw_base_uri=RAW_CMAPSS_S3A, window_size=args.window_size
    ).cache()

    train_count = train_df.count()
    test_count = test_df.count()
    print(f"Lignes train : {train_count} | Unites test evaluees : {test_count}")

    assembler = VectorAssembler(
        inputCols=FEATURE_COLUMNS,
        outputCol="raw_features",
        handleInvalid="skip",
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withMean=True,
        withStd=True,
    )

    with mlflow.start_run(run_name=f"mllib_cmapss_win{args.window_size}") as run:
        mlflow.log_params(
            {
                "datasets": ",".join(datasets),
                "window_size": args.window_size,
                "num_features": len(FEATURE_COLUMNS),
                "train_rows": train_count,
                "test_units": test_count,
                "rul_cap": 125,
                "failure_threshold": 15,
                "regressor_algo": "GBTRegressor(maxIter=30,maxDepth=5)",
                "classifier_algo": "RandomForestClassifier(numTrees=60,maxDepth=10)",
            }
        )

        # 1. Regression RUL (GBTRegressor)
        gbt = GBTRegressor(
            featuresCol="features",
            labelCol="rul",
            maxIter=30,
            maxDepth=5,
            stepSize=0.1,
            subsamplingRate=0.8,
            seed=42,
        )
        reg_pipeline = Pipeline(stages=[assembler, scaler, gbt])
        print("\nEntrainement du modele de regression RUL (GBTRegressor)...")
        reg_model = reg_pipeline.fit(train_df)

        reg_preds = reg_model.transform(test_df).cache()
        rmse_eval = RegressionEvaluator(labelCol="rul", predictionCol="prediction", metricName="rmse")
        mae_eval = RegressionEvaluator(labelCol="rul", predictionCol="prediction", metricName="mae")
        r2_eval = RegressionEvaluator(labelCol="rul", predictionCol="prediction", metricName="r2")

        rmse = float(rmse_eval.evaluate(reg_preds))
        mae = float(mae_eval.evaluate(reg_preds))
        r2 = float(r2_eval.evaluate(reg_preds))
        nasa_score = compute_nasa_asymmetric_score(reg_preds.select("rul", "prediction").collect())

        fd001_reg = reg_preds.filter("dataset_id = 'FD001'")
        fd001_rmse = float(rmse_eval.evaluate(fd001_reg)) if fd001_reg.count() > 0 else rmse
        fd001_nasa = (
            compute_nasa_asymmetric_score(fd001_reg.select("rul", "prediction").collect())
            if fd001_reg.count() > 0
            else nasa_score
        )

        mlflow.log_metrics(
            {
                "rmse": round(rmse, 4),
                "mae": round(mae, 4),
                "r2": round(r2, 4),
                "nasa_score": round(nasa_score, 2),
                "fd001_rmse": round(fd001_rmse, 4),
                "fd001_nasa_score": round(fd001_nasa, 2),
            }
        )
        print(
            f"Regression -> RMSE={rmse:.3f}, MAE={mae:.3f}, R2={r2:.3f}, "
            f"NASA_Score={nasa_score:.1f} | FD001 RMSE={fd001_rmse:.3f}, NASA={fd001_nasa:.1f}"
        )

        reg_info = mlflow.spark.log_model(
            spark_model=reg_model,
            artifact_path="rul_regressor_model",
            registered_model_name=RUL_REGRESSOR_NAME,
            dfs_tmpdir=MLFLOW_DFS_TMPDIR,
        )
        reg_version = reg_info.registered_model_version
        if reg_version is not None:
            promote_model_to_production(client, RUL_REGRESSOR_NAME, str(reg_version))
            print(f"Modele {RUL_REGRESSOR_NAME} v{reg_version} promu en Production.")

        # 2. Classification Panne Imminente (RandomForestClassifier)
        rf_cls = RandomForestClassifier(
            featuresCol="features",
            labelCol="failure_imminent",
            numTrees=60,
            maxDepth=10,
            seed=42,
        )
        cls_pipeline = Pipeline(stages=[assembler, scaler, rf_cls])
        print("\nEntrainement du classifieur de panne imminente (RandomForestClassifier)...")
        cls_model = cls_pipeline.fit(train_df)

        cls_preds = cls_model.transform(test_df).cache()
        recall_eval = MulticlassClassificationEvaluator(
            labelCol="failure_imminent", predictionCol="prediction", metricName="recallByLabel", metricLabel=1.0
        )
        precision_eval = MulticlassClassificationEvaluator(
            labelCol="failure_imminent", predictionCol="prediction", metricName="precisionByLabel", metricLabel=1.0
        )
        f1_eval = MulticlassClassificationEvaluator(
            labelCol="failure_imminent", predictionCol="prediction", metricName="f1"
        )
        acc_eval = MulticlassClassificationEvaluator(
            labelCol="failure_imminent", predictionCol="prediction", metricName="accuracy"
        )
        auc_eval = BinaryClassificationEvaluator(
            labelCol="failure_imminent", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
        )

        recall = float(recall_eval.evaluate(cls_preds))
        precision = float(precision_eval.evaluate(cls_preds))
        f1_score = float(f1_eval.evaluate(cls_preds))
        accuracy = float(acc_eval.evaluate(cls_preds))
        roc_auc = float(auc_eval.evaluate(cls_preds))

        fd001_cls = cls_preds.filter("dataset_id = 'FD001'")
        fd001_recall = float(recall_eval.evaluate(fd001_cls)) if fd001_cls.count() > 0 else recall
        fd001_f1 = float(f1_eval.evaluate(fd001_cls)) if fd001_cls.count() > 0 else f1_score

        mlflow.log_metrics(
            {
                "recall": round(recall, 4),
                "precision": round(precision, 4),
                "f1_score": round(f1_score, 4),
                "accuracy": round(accuracy, 4),
                "roc_auc": round(roc_auc, 4),
                "fd001_recall": round(fd001_recall, 4),
                "fd001_f1_score": round(fd001_f1, 4),
            }
        )
        print(
            f"Classification -> Recall={recall:.3f}, Precision={precision:.3f}, "
            f"F1={f1_score:.3f}, AUC={roc_auc:.3f} | FD001 Recall={fd001_recall:.3f}, F1={fd001_f1:.3f}"
        )

        cls_info = mlflow.spark.log_model(
            spark_model=cls_model,
            artifact_path="failure_classifier_model",
            registered_model_name=FAILURE_CLASSIFIER_NAME,
            dfs_tmpdir=MLFLOW_DFS_TMPDIR,
        )
        cls_version = cls_info.registered_model_version
        if cls_version is not None:
            promote_model_to_production(client, FAILURE_CLASSIFIER_NAME, str(cls_version))
            print(f"Modele {FAILURE_CLASSIFIER_NAME} v{cls_version} promu en Production.")

        print(f"\nRun MLflow termine : {run.info.run_id}")

    spark.stop()


if __name__ == "__main__":
    main()
