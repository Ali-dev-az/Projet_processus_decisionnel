# Architecture Technique — Plateforme Décisionnelle de Maintenance Prédictive IoT

---

## 1. Architecture Globale & Flux de Données

```mermaid
flowchart TD
    subgraph INGESTION["Ingestion, Lakehouse & Qualité"]
        RAW_BATCH["NASA C-MAPSS Batch<br/>FD001..FD004 + RUL_FD00X"]
        SIM["Simulateur IoT MQTT<br/>(test_FD001.txt)"]
        MQTT["Mosquitto Broker<br/>sensors/engines/telemetry"]
        KC["Kafka Connect<br/>(Stream Reactor MQTT Source)"]
        KAFKA["Apache Kafka KRaft<br/>iot.engines.telemetry<br/>(Rétention 168h / 1 Go)"]
        BRONZE["Delta Bronze<br/>s3a://lakehouse/bronze/engine_telemetry"]
        GE["Great Expectations Gate<br/>(80 règles de qualité)"]
        QUAR["Delta Quarantaine<br/>s3a://lakehouse/quarantine/engine_telemetry"]
        SILVER["Delta Silver<br/>s3a://lakehouse/silver/engine_telemetry_clean"]

        SIM --> MQTT --> KC --> KAFKA --> BRONZE --> GE
        GE -->|Invalides| QUAR
        GE -->|Valides| SILVER
        RAW_BATCH -->|Chargement S3| MINIO_RAW["MinIO Batch<br/>s3a://lakehouse/raw/cmapss/"]
    end

    subgraph MLOPS["IA, Analytics & MLOps"]
        FEAT["Feature Engineering Spark<br/>(Fenêtre glissante N=5 ou 10)"]
        GOLD_F["Delta Gold Features<br/>s3a://lakehouse/gold/engine_features"]
        TRAIN["Entraînement Spark MLlib<br/>GBTRegressor + RandomForestClassifier"]
        MLFLOW["MLflow Server & Registry<br/>cmapss_rul_regressor (Production)<br/>cmapss_failure_classifier (Production)"]
        GOLD_P["Delta Gold Predictions<br/>s3a://lakehouse/gold/engine_predictions"]
        GOLD_C["Delta Gold Cube Spark SQL<br/>s3a://lakehouse/gold/cube_fleet_health"]
        PG_P["PostgreSQL: gold_engine_predictions"]
        PG_C["PostgreSQL: gold_cube_fleet_health"]

        MINIO_RAW --> TRAIN --> MLFLOW
        SILVER --> FEAT --> GOLD_F
        MLFLOW --> GOLD_P
        GOLD_F --> GOLD_P --> GOLD_C
        GOLD_P -->|JDBC| PG_P
        GOLD_C -->|JDBC| PG_C
    end

    subgraph GOV_BI["Gouvernance, Ops & BI"]
        PG_Q["PostgreSQL: quality_check_metrics"]
        PG_L["PostgreSQL: maintenance_logs_pseudonymized"]
        AIRFLOW["Apache Airflow<br/>(DAG d'orchestration)"]
        GRAFANA["Grafana (Temps réel)<br/>Alertes RUL <= 15 & Qualité"]
        SUPERSET["Apache Superset<br/>(Dashboard métier Flotte)"]
        GOV["Gouvernance & Sécurité<br/>RBAC MinIO, RGPD SHA-256, Catalogue"]

        GE -->|Métriques| PG_Q
        PG_P --> GRAFANA
        PG_Q --> GRAFANA
        PG_C --> SUPERSET
        AIRFLOW -.->|Ordonnance| GE
        AIRFLOW -.->|Ordonnance| SILVER
        AIRFLOW -.->|Ordonnance| GOLD_P
        AIRFLOW -.->|Ordonnance| GOLD_C
    end
```

---

## 2. Architecture Kappa — Flux Continu & Scénario de Rejeu

```mermaid
flowchart LR
    K["Kafka: iot.engines.telemetry<br/>(startingOffsets = earliest)"] -->|"Flux continu"| BR["Bronze Streaming"]
    K -->|"Rejeu Kappa (replay_kappa.sh --window-size 10)"| RP["Delta Replay<br/>s3a://lakehouse/replay/engine_telemetry"]
    BR --> SV["Silver & Quarantine"]
    RP -->|"Régénération complète"| SV
    SV -->|"GE Strict (100%)"| GF["Gold Features (N=5 → N=10)"]
    GF --> GP["Gold Predictions & Cube"]
    GP -->|"Sync JDBC"| PG["PostgreSQL bi_gold → Grafana & Superset"]
```

---

## 3. Contrats de Données (Schémas Figés)

| Couche / Table                  | Chemin S3A / Base                                                             | Colonnes & Types clés                                                                                                                                                                                           | Règles métier & Qualité                                                                                     |
| ------------------------------- | ----------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| **Kafka JSON**                  | Topic `iot.engines.telemetry`                                                 | 28 champs (`unit_id`, `time_cycles`, `op_setting_1..3`, `s_1..s_21`, `event_timestamp` ISO-8601, `source_name`)                                                                                                 | Clé Kafka `unit_id`, sérialisation JSON sans schéma                                                         |
| **Delta Bronze**                | `s3a://lakehouse/bronze/engine_telemetry`                                     | 28 champs JSON + `raw_value`, `kafka_key`, `kafka_offset` (BIGINT), `kafka_partition`, `kafka_timestamp`, `ingestion_timestamp` (TIMESTAMP)                                                                     | Stockage brut immuable en mode `append`                                                                     |
| **Delta Quarantaine**           | `s3a://lakehouse/quarantine/engine_telemetry`                                 | Colonnes Bronze + `rejection_reason` (STRING), `check_timestamp` (TIMESTAMP)                                                                                                                                    | Rejets Great Expectations / typage invalide / hors bornes                                                   |
| **Delta Silver**                | `s3a://lakehouse/silver/engine_telemetry_clean`                               | 22 colonnes : `unit_id` (INT > 0), `time_cycles` (INT >= 1), `op_setting_1..3` (DOUBLE), 15 capteurs actifs (DOUBLE), `event_timestamp` (TIMESTAMP), `source_name` (STRING)                                     | 6 capteurs constants supprimés (`s_1, s_5, s_10, s_16, s_18, s_19`), déduplication `(unit_id, time_cycles)` |
| **Delta Gold Features**         | `s3a://lakehouse/gold/engine_features`                                        | 22 colonnes Silver + 15 `s_X_roll_mean` + 15 `s_X_roll_std` + `window_size_used` (INT)                                                                                                                          | Fenêtre glissante `N=5` (défaut) ou `N=10` (rejeu Kappa)                                                    |
| **Delta & PG Gold Predictions** | `s3a://lakehouse/gold/engine_predictions` & `bi_gold.gold_engine_predictions` | `unit_id`, `time_cycles`, `event_timestamp`, `predicted_rul`, `failure_imminent` (0/1), `criticality_level`, `window_size_used`, `model_version`, `prediction_timestamp`                                        | `CRITIQUE` (`RUL <= 15`), `VIGILANCE` (`15 < RUL <= 40`), `NORMAL` (`RUL > 40`)                             |
| **Delta & PG Gold Cube**        | `s3a://lakehouse/gold/cube_fleet_health` & `bi_gold.gold_cube_fleet_health`   | `criticality_level`, `cycle_bucket` (`0-50`, `51-100`, `100+`), `window_size_used`, `engine_count`, `avg_predicted_rul`, `min_predicted_rul`, `imminent_failure_count`, `fleet_availability_pct`, `computed_at` | Agrégation multidimensionnelle `CUBE(criticality_level, cycle_bucket)`                                      |
| **PG Qualité & RGPD**           | `bi_gold.quality_check_metrics` & `bi_gold.maintenance_logs_pseudonymized`    | `total_rows`, `valid_rows`, `quarantined_rows`, `success_rate_pct` / `technician_hash_sha256`                                                                                                                   | Traçabilité Great Expectations et logs techniciens SHA-256                                                  |

---

## 4. Topologie Réseau Docker (`lakehouse_net`) & Ports

| Service                                     | Hostname Docker     | Port interne    | Port hôte       | État    |
| ------------------------------------------- | ------------------- | --------------- | --------------- | ------- |
| Mosquitto (MQTT)                            | `mosquitto`         | `1883`          | `1883`          | Déployé |
| Apache Kafka (KRaft)                        | `kafka`             | `9092`          | `29092`         | Déployé |
| Kafka Connect                               | `kafka-connect`     | `8083`          | `8083`          | Déployé |
| MinIO / SILO (S3)                           | `minio`             | `9000` / `9001` | `9000` / `9001` | Déployé |
| Spark Master                                | `spark-master`      | `7077` / `8080` | `7077` / `8080` | Déployé |
| Spark Worker                                | `spark-worker`      | `8081`          | `8082`          | Déployé |
| PostgreSQL (`bi_gold`, `mlflow`, `airflow`) | `postgres`          | `5432`          | `5432`          | Déployé |
| MLflow Server                               | `mlflow`            | `5000`          | `5000`          | Déployé |
| Apache Airflow                              | `airflow-webserver` | `8080`          | `8081`          | Déployé |
| Apache Superset                             | `superset`          | `8088`          | `8088`          | Déployé |
| Grafana                                     | `grafana`           | `3000`          | `3000`          | Déployé |
