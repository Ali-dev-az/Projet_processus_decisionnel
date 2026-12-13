# Maintenance Prédictive de Moteurs Aéronautiques (IoT)

Plateforme décisionnelle Big Data de maintenance prédictive IoT pour l'estimation temps réel de la durée de vie restante (**RUL — Remaining Useful Life**) de turboréacteurs NASA C-MAPSS sur une **architecture Kappa** et un **Lakehouse Delta Lake** (MinIO/SILO).

L'architecture détaillée et les schémas Mermaid des flux sont disponibles dans [ARCHITECTURE.md](ARCHITECTURE.md).

---

## 1. État actuel du projet (ce dont nous disposons)

### Infrastructure déployée (Docker Compose)
Tous les services s'exécutent sur le réseau Docker commun `lakehouse_net` défini dans [docker-compose.yml](docker-compose.yml) (variables modèles dans [.env.example](.env.example)) :

| Service | Conteneur / Hostname | Port hôte | Port interne | Statut |
|---|---|---|---|---|
| Broker MQTT | `mosquitto` | `1883` | `1883` | Actif (Ali) |
| Apache Kafka (KRaft) | `kafka` | `29092` | `9092` | Actif (Ali) |
| Kafka Connect | `kafka-connect` | `8083` | `8083` | Actif — Stream Reactor MQTT `11.0.0` (Ali) |
| Initialisation Connect | `kafka-connect-init` | — | — | Enregistrement auto du connecteur `mqtt-engine-source` |
| Stockage objet S3 | `minio` (SILO) | `9000` / `9001` | `9000` / `9001` | Actif (Ali) |
| Initialisation MinIO | `minio-init` | — | — | Création du bucket `lakehouse` + upload `raw/cmapss/` |
| Spark Master | `spark-master` | `7077` / `8080` | `7077` / `8080` | Actif — Spark 4.1.2, Delta 4.1.0, Kafka, S3A, JDBC, MLflow |
| Spark Worker | `spark-worker` | `8082` | `8081` | Actif — 2 cœurs, 2 Go RAM (port `8081` réservé à Airflow) |
| PostgreSQL | `postgres` | `5432` | `5432` | Actif — bases `bi_gold`, `mlflow`, `airflow` ([sql/init_databases.sql](sql/init_databases.sql)) |
| MLflow Server | `mlflow` | `5000` | `5000` | Actif — Tracking + Registry `Production` ([mlflow/Dockerfile](mlflow/Dockerfile)) |
| Apache Airflow | `airflow-webserver` / `scheduler` | `8081` | `8080` | Actif — Orchestration DAGs (`admin` / `admin`) |
| Apache Superset | `superset` | `8088` | `8088` | Actif — Dashboard métier Flotte (`admin` / `admin`) |
| Grafana | `grafana` | `3000` | `3000` | Actif — Monitoring temps réel & alertes (`admin` / `admin`) |

### Données disponibles (`data/`)
- **Jeu brut NASA C-MAPSS** (`data/raw/` et `s3://lakehouse/raw/cmapss/`) :
  - `train_FD001.txt` à `train_FD004.txt` (160 359 cycles run-to-failure d'entraînement)
  - `test_FD001.txt` à `test_FD004.txt` (séries d'évaluation / télémétrie en vol ; `test_FD001.txt` = 13 096 cycles sur 100 moteurs)
  - `RUL_FD001.txt` à `RUL_FD004.txt` (valeurs réelles de RUL en fin de série test)
- **Échantillon Silver** (`data/samples/sample_silver.parquet`) : 100 lignes respectant le contrat Silver (22 colonnes typées).
- **Checkpoints Spark** (`data/spark-checkpoints/`) : checkpoints Structured Streaming Bronze et Replay Kappa.

### Pipeline Data Engineering — Ali Azzouzi (`ali_ingestion_lakehouse/`)
- **Simulation IoT MQTT** : [ali_ingestion_lakehouse/simulator_mqtt.py](ali_ingestion_lakehouse/simulator_mqtt.py) publie les cycles C-MAPSS (`data/raw/test_FD001.txt` par défaut) au format JSON ISO-8601 (`source_name = "mqtt_simulator_fd001"`) sur `sensors/engines/telemetry`, avec option `--inject-invalid` pour tester la quarantaine.
- **Connecteur MQTT → Kafka** : [ali_ingestion_lakehouse/kafka_connect_mqtt.json](ali_ingestion_lakehouse/kafka_connect_mqtt.json) achemine les messages vers `iot.engines.telemetry` avec clé `unit_id`.
- **Configuration & utilitaires partagés** :
  - [ali_ingestion_lakehouse/schema_config.py](ali_ingestion_lakehouse/schema_config.py) : schémas, chemins S3A, bornes physiques des 15 capteurs actifs et résolution d'endpoints.
  - [ali_ingestion_lakehouse/spark_utils.py](ali_ingestion_lakehouse/spark_utils.py) : fabrique `SparkSession` configurée pour Delta Lake + MinIO S3A et schéma Kafka.
- **Couche Bronze (Streaming)** : [ali_ingestion_lakehouse/bronze_streaming.py](ali_ingestion_lakehouse/bronze_streaming.py) (et [ali_ingestion_lakehouse/spark/bronze_streaming.py](ali_ingestion_lakehouse/spark/bronze_streaming.py)) consomme `iot.engines.telemetry` et persiste les 28 champs JSON + métadonnées Kafka + `ingestion_timestamp` dans `s3a://lakehouse/bronze/engine_telemetry`.
- **Porte Qualité Great Expectations** : [ali_ingestion_lakehouse/run_ge_validation.py](ali_ingestion_lakehouse/run_ge_validation.py) valide directement les tables Delta sur MinIO via `ali_ingestion_lakehouse/great_expectations/`, génère [ali_ingestion_lakehouse/great_expectations_report.json](ali_ingestion_lakehouse/great_expectations_report.json) et les Data Docs HTML, et enregistre les métriques dans `quality_check_metrics` (PostgreSQL).
- **Couche Silver & Quarantaine** : [ali_ingestion_lakehouse/silver_transform.py](ali_ingestion_lakehouse/silver_transform.py) applique le typage tolérant (`try_cast`), route les anomalies vers `s3a://lakehouse/quarantine/engine_telemetry` (`rejection_reason`, `check_timestamp`), déduplique sur `(unit_id, time_cycles)` et supprime les 6 capteurs constants (`s_1, s_5, s_10, s_16, s_18, s_19`) pour produire les 22 colonnes de `s3a://lakehouse/silver/engine_telemetry_clean`.
- **Rejeu Architecture Kappa** : [ali_ingestion_lakehouse/replay_kappa.sh](ali_ingestion_lakehouse/replay_kappa.sh) et [ali_ingestion_lakehouse/spark/replay_kappa.py](ali_ingestion_lakehouse/spark/replay_kappa.py) rejouent Kafka depuis `earliest`, régénèrent `s3a://lakehouse/replay/engine_telemetry`, Silver, Quarantaine, valident Silver en mode strict et relancent la couche Gold avec `--window-size`.

### Pipeline IA, Analytics & MLOps — Adam Tafrhy (`adam_ml_analytics/`)
- **Feature Engineering partagé** : [adam_ml_analytics/feature_engineering.py](adam_ml_analytics/feature_engineering.py) calcule les moyennes et écarts-types glissants (`s_X_roll_mean`, `s_X_roll_std`, `window_size_used` = 5 ou 10) sur les 15 capteurs actifs et charge les jeux C-MAPSS `FD001`–`FD004` depuis MinIO (`s3a://lakehouse/raw/cmapss/`).
- **Entraînement Spark MLlib & MLflow** : [adam_ml_analytics/train_mllib_mlflow.py](adam_ml_analytics/train_mllib_mlflow.py) entraîne `GBTRegressor` (RUL plafonnée à 125 cycles) et `RandomForestClassifier` (`failure_imminent` si `RUL <= 15`) sur `train_FD001`–`train_FD004`, évalue sur `test_FD001`–`test_FD004` + `RUL_FD001`–`RUL_FD004` (RMSE, MAE, R², score asymétrique NASA, Recall, F1, ROC-AUC), et promeut `cmapss_rul_regressor` et `cmapss_failure_classifier` en `Production` dans MLflow (`http://mlflow:5000`).
- **Inférence Gold & Sync JDBC** : [adam_ml_analytics/gold_inference.py](adam_ml_analytics/gold_inference.py) génère `s3a://lakehouse/gold/engine_features` et `s3a://lakehouse/gold/engine_predictions` (`NORMAL` / `VIGILANCE` / `CRITIQUE`) puis synchronise vers PostgreSQL `gold_engine_predictions`.
- **Cube analytique Spark SQL** : [adam_ml_analytics/gold_cube_sparksql.py](adam_ml_analytics/gold_cube_sparksql.py) calcule le `CUBE(criticality_level, cycle_bucket)` vers `s3a://lakehouse/gold/cube_fleet_health` et PostgreSQL `gold_cube_fleet_health`.
- **Jeu factice BI** : [adam_ml_analytics/mock_gold_data.sql](adam_ml_analytics/mock_gold_data.sql) (50 lignes `gold_engine_predictions` + cube associé).

### Gouvernance, Orchestration & Restitution BI — Wissal Arras (`wissal_gov_ops_bi/`)
- **Orchestration Apache Airflow** : [wissal_gov_ops_bi/airflow_dags/predictive_maintenance_dag.py](wissal_gov_ops_bi/airflow_dags/predictive_maintenance_dag.py) orchestre `predictive_maintenance_pipeline` (`task_ge_quality_check >> task_silver_transform >> task_gold_features_and_inference >> task_gold_cube_sparksql >> task_pseudonymize_logs`) et `predictive_maintenance_retrain` (`task_train_mllib_mlflow`).
- **Catalogue de métadonnées & lignage** : [wissal_gov_ops_bi/governance/metadata_catalog.json](wissal_gov_ops_bi/governance/metadata_catalog.json) recense toutes les couches (`RAW`, `STREAM`, `BRONZE`, `QUARANTINE`, `SILVER`, `GOLD`, `GOVERNANCE`), les propriétaires, le lignage, Great Expectations et MLflow.
- **Sécurité & RBAC MinIO** : [wissal_gov_ops_bi/governance/minio_rbac_policies.sh](wissal_gov_ops_bi/governance/minio_rbac_policies.sh) applique le moindre privilège (`ali-ingestion-rw`, `adam-ml-rw`, `wissal-gov-ro`).
- **Conformité RGPD (Privacy by Design)** : [wissal_gov_ops_bi/governance/pseudonymize_logs.py](wissal_gov_ops_bi/governance/pseudonymize_logs.py) pseudonymise par **SHA-256** les identifiants techniciens dans `bi_gold.maintenance_logs_pseudonymized` ; [wissal_gov_ops_bi/governance/registre_rgpd.md](wissal_gov_ops_bi/governance/registre_rgpd.md) documente le registre Art. 30 et les durées de rétention.
- **Monitoring Temps Réel Grafana** : provisioning automatique dans [wissal_gov_ops_bi/grafana_provisioning/](wissal_gov_ops_bi/grafana_provisioning/) (datasource `PostgreSQL bi_gold` + dashboard `Maintenance Predictive IoT - Monitoring Temps Reel`).
- **Dashboard Métier Superset** : [wissal_gov_ops_bi/superset_exports/bootstrap_superset.py](wissal_gov_ops_bi/superset_exports/bootstrap_superset.py) configure automatiquement la base `bi_gold`, les 4 datasets et le dashboard `Maintenance Predictive IoT - Dashboard Metier Flotte` (exporté dans `fleet_health_dashboard.json`).

---

## 2. Arborescence du dépôt

```text
projet_processus_decisionnel/
├── docker-compose.yml              # Stack complète (Ali + Adam + profil Wissal prêt)
├── .env.example                    # Variables d'environnement modèles
├── ARCHITECTURE.md                 # Schémas Mermaid & contrats d'interface
├── README.md
├── Fiche_Proposition_et_Contrat_Donnees_Maintenance_Predictive_IoT.docx
├── .gitignore
├── sql/
│   └── init_databases.sql          # Initialisation PostgreSQL (mlflow, airflow, bi_gold)
├── mlflow/
│   └── Dockerfile                  # Serveur MLflow 2.19.0 + backend PostgreSQL
├── spark/
│   ├── Dockerfile                  # Spark 4.1.2 + Delta + Kafka + S3A + JDBC + MLflow + GE
│   └── conf/spark-defaults.conf
├── mosquitto/
│   └── config/mosquitto.conf
├── kafka-connect/
│   ├── Dockerfile
│   ├── connect-distributed.properties
│   └── plugins/mqtt/
├── data/
│   ├── raw/                        # NASA C-MAPSS FD001..FD004 + RUL_FD001..FD004
│   ├── samples/                    # sample_silver.parquet (100 lignes)
│   └── spark-checkpoints/          # Checkpoints Bronze & Replay Kappa
├── ali_ingestion_lakehouse/
│   ├── simulator_mqtt.py
│   ├── kafka_connect_mqtt.json
│   ├── schema_config.py
│   ├── spark_utils.py
│   ├── bronze_streaming.py
│   ├── silver_transform.py
│   ├── run_ge_validation.py
│   ├── generate_sample_silver.py
│   ├── replay_kappa.sh
│   ├── great_expectations/
│   ├── great_expectations_report.json
│   └── spark/
│       ├── bronze_streaming.py
│       ├── replay_kappa.py
│       ├── verify_bronze.py
│       ├── verify_replay.py
│       ├── export_silver_for_ge.py
│       ├── test_s3a.py
│       └── test_delta.py
├── adam_ml_analytics/
│   ├── feature_engineering.py
│   ├── train_mllib_mlflow.py
│   ├── gold_inference.py
│   ├── gold_cube_sparksql.py
│   └── mock_gold_data.sql
└── wissal_gov_ops_bi/
    ├── airflow_dags/predictive_maintenance_dag.py
    ├── governance/
    │   ├── metadata_catalog.json
    │   ├── minio_rbac_policies.sh
    │   ├── pseudonymize_logs.py
    │   └── registre_rgpd.md
    ├── superset_exports/
    │   ├── bootstrap_superset.py
    │   └── fleet_health_dashboard.json
    └── grafana_provisioning/
        ├── datasources/postgres_bi_gold.yml
        └── dashboards/
            ├── dashboards.yml
            └── json/predictive_maintenance_realtime.json
```

---

## 3. Lancement et exécution complète (Ali + Adam + Wissal)

### 1. Démarrer l'infrastructure complète
```bash
docker compose up -d --build
```

### 2. Interfaces Web prêtes pour la démonstration
- **Apache Airflow** : http://localhost:8081 (`admin` / `admin`)
- **Apache Superset** : http://localhost:8088 (`admin` / `admin`)
- **Grafana** : http://localhost:3000 (`admin` / `admin`)
- **MLflow UI & Registry** : http://localhost:5000
- **MinIO Console** : http://localhost:9001 (`minioadmin` / `minioadmin123`)
- **Spark Master UI** : http://localhost:8080

### 2. Vérifier le connecteur MQTT Source et MLflow
```bash
curl -s http://localhost:8083/connectors/mqtt-engine-source/status | python3 -m json.tool
curl -s http://localhost:5000/health
```

### 3. Pipeline Data Engineering — Ali (tout `test_FD001.txt` = 13 096 cycles)
```bash
source .venv/bin/activate
python ali_ingestion_lakehouse/simulator_mqtt.py --file data/raw/test_FD001.txt --delay 0 --inject-invalid 3

docker exec spark-master spark-submit /opt/project/ali_ingestion_lakehouse/bronze_streaming.py --available-now
docker exec spark-master python /opt/project/ali_ingestion_lakehouse/run_ge_validation.py
docker exec spark-master spark-submit /opt/project/ali_ingestion_lakehouse/silver_transform.py
docker exec spark-master python /opt/project/ali_ingestion_lakehouse/run_ge_validation.py --layer silver --strict
```

### 4. Pipeline IA, MLflow & Analytics — Adam
```bash
# Entraînement Spark MLlib sur FD001..FD004 + promotion Production dans MLflow
docker exec spark-master spark-submit /opt/project/adam_ml_analytics/train_mllib_mlflow.py --window-size 5

# Inférence Gold + Cube Spark SQL (fenêtre glissante N=5) + synchronisation PostgreSQL
docker exec spark-master spark-submit /opt/project/adam_ml_analytics/gold_inference.py --window-size 5
docker exec spark-master spark-submit /opt/project/adam_ml_analytics/gold_cube_sparksql.py --window-size 5
```

### 5. Scénario de démonstration Rejeu Kappa (passage à `--window-size 10`)
```bash
./ali_ingestion_lakehouse/replay_kappa.sh --window-size 10
```

---

## 4. Résultats vérifiés sur l'ensemble du dataset

| Étape | Résultat observé |
|---|---|
| Simulation & Kafka (`test_FD001.txt`) | 13 096 événements valides (100 moteurs) + 3 rejets synthétiques |
| Couche Bronze Delta (`s3a://lakehouse/bronze/engine_telemetry`) | 13 099 lignes brutes |
| Porte Great Expectations (entrée Silver) | 13 096 / 13 099 conformes (99,98 %), métriques persistées dans `quality_check_metrics` |
| Couche Silver (`s3a://lakehouse/silver/engine_telemetry_clean`) | 13 096 lignes uniques (22 colonnes), **80/80 contrôles GE réussis (100 %)** |
| Couche Quarantaine (`s3a://lakehouse/quarantine/engine_telemetry`) | 3 anomalies isolées avec `rejection_reason` et `check_timestamp` |
| Entraînement MLlib (`FD001`–`FD004`, 160 359 cycles) | `cmapss_rul_regressor` v1 (`RMSE=20.108`, `R²=0.772`, `FD001 RMSE=18.558`) ; `cmapss_failure_classifier` v1 (`ROC-AUC=0.981`, `F1=0.882`, `FD001 F1=0.968`) |
| Gold Prédictions & Cube (`bi_gold`) | 13 096 prédictions pour `window_size=5` et 13 096 pour `window_size=10` ; 13 lignes CUBE (100 moteurs, 15 critiques, 85 % de disponibilité) |
