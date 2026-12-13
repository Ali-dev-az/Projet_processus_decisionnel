#!/usr/bin/env bash
set -euo pipefail

# Politiques IAM / RBAC MinIO (SILO) selon le principe du moindre privilege :
# - svc_ali_ingestion : RW sur raw/, bronze/, silver/, quarantine/, replay/
# - svc_adam_ml       : RO sur raw/, silver/ ; RW sur gold/, tmp/
# - svc_wissal_gov    : RO sur tout lakehouse/*

MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://minio:9000}"
MINIO_ROOT_USER="${MINIO_ROOT_USER:-minioadmin}"
MINIO_ROOT_PASSWORD="${MINIO_ROOT_PASSWORD:-minioadmin123}"

POLICY_DIR="$(mktemp -d)"
trap 'rm -rf "$POLICY_DIR"' EXIT

cat > "${POLICY_DIR}/ali_ingestion_policy.json" <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::lakehouse"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::lakehouse/raw/*",
        "arn:aws:s3:::lakehouse/bronze/*",
        "arn:aws:s3:::lakehouse/silver/*",
        "arn:aws:s3:::lakehouse/quarantine/*",
        "arn:aws:s3:::lakehouse/replay/*"
      ]
    }
  ]
}
EOF

cat > "${POLICY_DIR}/adam_ml_policy.json" <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::lakehouse"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": [
        "arn:aws:s3:::lakehouse/raw/*",
        "arn:aws:s3:::lakehouse/silver/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::lakehouse/gold/*",
        "arn:aws:s3:::lakehouse/tmp/*"
      ]
    }
  ]
}
EOF

cat > "${POLICY_DIR}/wissal_gov_ro_policy.json" <<'EOF'
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
      "Resource": ["arn:aws:s3:::lakehouse"]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::lakehouse/*"]
    }
  ]
}
EOF

run_mc() {
  if command -v mc >/dev/null 2>&1; then
    mc "$@"
  else
    docker run --rm --network lakehouse_net \
      -v "${POLICY_DIR}:/policies:ro" \
      --entrypoint mc \
      docker.io/pgsty/silo:RELEASE.2026-12-07T07-00-00Z "$@"
  fi
}

echo "Configuration des politiques RBAC sur ${MINIO_ENDPOINT}..."
if command -v mc >/dev/null 2>&1; then
  mc alias set lakehouse_admin "${MINIO_ENDPOINT}" "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}" >/dev/null
  mc admin policy create lakehouse_admin ali-ingestion-rw "${POLICY_DIR}/ali_ingestion_policy.json" >/dev/null 2>&1 || \
    mc admin policy create lakehouse_admin ali-ingestion-rw "${POLICY_DIR}/ali_ingestion_policy.json"
  mc admin policy create lakehouse_admin adam-ml-rw "${POLICY_DIR}/adam_ml_policy.json" >/dev/null 2>&1 || true
  mc admin policy create lakehouse_admin wissal-gov-ro "${POLICY_DIR}/wissal_gov_ro_policy.json" >/dev/null 2>&1 || true
else
  docker run --rm --network lakehouse_net \
    -v "${POLICY_DIR}:/policies:ro" \
    --entrypoint sh \
    docker.io/pgsty/silo:RELEASE.2026-12-07T07-00-00Z -c "
      mc alias set lakehouse_admin http://minio:9000 '${MINIO_ROOT_USER}' '${MINIO_ROOT_PASSWORD}' >/dev/null
      mc admin policy create lakehouse_admin ali-ingestion-rw /policies/ali_ingestion_policy.json
      mc admin policy create lakehouse_admin adam-ml-rw /policies/adam_ml_policy.json
      mc admin policy create lakehouse_admin wissal-gov-ro /policies/wissal_gov_ro_policy.json
      mc admin user add lakehouse_admin svc_ali_ingestion AliIngestion2026! >/dev/null 2>&1 || true
      mc admin user add lakehouse_admin svc_adam_ml AdamMlOps2026! >/dev/null 2>&1 || true
      mc admin user add lakehouse_admin svc_wissal_gov WissalGov2026! >/dev/null 2>&1 || true
      mc admin policy attach lakehouse_admin ali-ingestion-rw --user svc_ali_ingestion >/dev/null 2>&1 || true
      mc admin policy attach lakehouse_admin adam-ml-rw --user svc_adam_ml >/dev/null 2>&1 || true
      mc admin policy attach lakehouse_admin wissal-gov-ro --user svc_wissal_gov >/dev/null 2>&1 || true
      mc admin policy list lakehouse_admin
    "
fi

echo "Politiques RBAC MinIO appliquees avec succes."
