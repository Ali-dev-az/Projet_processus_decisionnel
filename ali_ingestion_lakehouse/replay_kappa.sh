#!/usr/bin/env bash
set -euo pipefail

# Script officiel de demonstration du rejeu Kappa :
# Kafka (earliest) -> Delta Replay -> Silver + Quarantine -> Great Expectations -> Gold (si present)

WINDOW_SIZE=10

while [[ $# -gt 0 ]]; do
  case "$1" in
    --window-size)
      WINDOW_SIZE="$2"
      shift 2
      ;;
    *)
      echo "Usage: $0 [--window-size 5|10]" >&2
      exit 1
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

run_in_spark() {
  if [[ -d "/opt/project/ali_ingestion_lakehouse" && -x "/opt/spark/bin/spark-submit" ]]; then
    "$@"
  else
    docker exec spark-master "$@"
  fi
}

echo "=================================================="
echo "   REJEU KAPPA COMPLET (window-size=${WINDOW_SIZE})"
echo "=================================================="

echo "[1/5] Reinitialisation du checkpoint de rejeu Kappa..."
if [[ -d "/opt/spark/checkpoints" ]]; then
  rm -rf /opt/spark/checkpoints/kappa_replay
else
  rm -rf "${PROJECT_ROOT}/data/spark-checkpoints/kappa_replay"
fi

echo "[2/5] Rejeu du journal Kafka (iot.engines.telemetry, startingOffsets=earliest)..."
run_in_spark /opt/spark/bin/spark-submit \
  /opt/project/ali_ingestion_lakehouse/spark/replay_kappa.py

echo "[3/5] Verification de completude Bronze vs Replay..."
run_in_spark /opt/spark/bin/spark-submit \
  /opt/project/ali_ingestion_lakehouse/spark/verify_replay.py

echo "[4/5] Regeneration des couches Silver et Quarantine depuis le flux rejoue..."
run_in_spark /opt/spark/bin/spark-submit \
  /opt/project/ali_ingestion_lakehouse/silver_transform.py --source replay

echo "[5/5] Validation Great Expectations de la couche Silver regeneree..."
run_in_spark python3 \
  /opt/project/ali_ingestion_lakehouse/run_ge_validation.py --layer silver --strict

GOLD_INF="${PROJECT_ROOT}/adam_ml_analytics/gold_inference.py"
GOLD_CUBE="${PROJECT_ROOT}/adam_ml_analytics/gold_cube_sparksql.py"

if [[ -f "${GOLD_INF}" && -f "${GOLD_CUBE}" ]]; then
  echo "[BONUS] Regeneration de la couche Gold (Adam) avec --window-size ${WINDOW_SIZE}..."
  run_in_spark /opt/spark/bin/spark-submit \
    /opt/project/adam_ml_analytics/gold_inference.py --window-size "${WINDOW_SIZE}"
  run_in_spark /opt/spark/bin/spark-submit \
    /opt/project/adam_ml_analytics/gold_cube_sparksql.py --window-size "${WINDOW_SIZE}"
else
  echo "[INFO] Couche Gold (adam_ml_analytics/) pas encore deployee ; rejeu Ali termine avec succes."
fi

echo "=================================================="
echo "   REJEU KAPPA TERMINE AVEC SUCCES"
echo "=================================================="
