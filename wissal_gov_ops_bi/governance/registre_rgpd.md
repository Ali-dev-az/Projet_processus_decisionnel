# Registre Simplifié des Traitements & Conformité RGPD

**Projet :** Plateforme Décisionnelle de Maintenance Prédictive IoT (Moteurs Aéronautiques)  
**Responsable Gouvernance & Conformité :** Wissal Arras  
**Date de mise à jour :** 13/12/2026

---

## 1. Qualification des données traitées

| Source / Table | Nature des données | Données personnelles ? | Base / Mesure Privacy by Design |
|---|---|---|---|
| Télémétrie moteurs (`iot.engines.telemetry`, Bronze, Silver, Gold) | Identifiant technique `unit_id`, `time_cycles`, paramètres opérationnels et 21 capteurs physiques | **Non** (données industrielles machine sans lien avec une personne physique) | Isolation réseau Docker (`lakehouse_net`) et politiques RBAC MinIO par couche |
| Journaux d'intervention maintenance (`maintenance_logs_pseudonymized`) | `unit_id`, `action_type`, `technician_hash_sha256` | **Indirecte (pseudonymisée)** | Filtrage à l'ingestion et **hachage SHA-256 salé irréversible** avant stockage ([pseudonymize_logs.py](pseudonymize_logs.py)) ; aucun nom ni matricule en clair en base |
| Métriques qualité & ML (`quality_check_metrics`, MLflow) | Compteurs techniques et scores modèles | **Non** | Accès authentifié et journalisation |

---

## 2. Politique de durée de conservation et purge

| Couche / Composant | Durée / Limite de conservation | Mécanisme d'application |
|---|---|---|
| **Apache Kafka (`iot.engines.telemetry`)** | **7 jours (168 heures)** ou **1 Go** par partition | Paramètres `KAFKA_LOG_RETENTION_HOURS=168` et `KAFKA_LOG_RETENTION_BYTES=1073741824` dans [docker-compose.yml](../../docker-compose.yml) |
| **Delta Bronze (`s3a://lakehouse/bronze/engine_telemetry`)** | **12 mois** (archivage historique auditable) | Politique de cycle de vie / purge planifiée sur le préfixe `bronze/` |
| **Delta Quarantaine (`s3a://lakehouse/quarantine/engine_telemetry`)** | **90 jours** après résolution d'anomalie | Purge périodique des enregistrements traités |
| **Delta Silver & Gold** | Actif (recalculable à tout moment par rejeu Kappa) | Régénération déterministe depuis Kafka / Bronze |
| **PostgreSQL (`maintenance_logs_pseudonymized`)** | **24 mois** (traçabilité maintenance réglementaire) | Identifiants techniciens déjà pseudonymisés par SHA-256 |

---

## 3. Contrôle d'accès (Moindre Privilège)

- **MinIO (SILO) RBAC** ([minio_rbac_policies.sh](minio_rbac_policies.sh)) :
  - `svc_ali_ingestion` (`ali-ingestion-rw`) : lecture/écriture uniquement sur `raw/*`, `bronze/*`, `silver/*`, `quarantine/*`, `replay/*`.
  - `svc_adam_ml` (`adam-ml-rw`) : lecture seule sur `raw/*` et `silver/*` ; lecture/écriture sur `gold/*` et `tmp/*`.
  - `svc_wissal_gov` (`wissal-gov-ro`) : lecture seule sur `lakehouse/*` pour audit, qualité et catalogue.
- **Secrets hors Git** : centralisation via `.env` (modèle [.env.example](../../.env.example)), `.env` exclu par `.gitignore`.
- **RBAC Applicatif** : authentification activée sur Apache Airflow (`8081`), Apache Superset (`8088`) et Grafana (`3000`).
