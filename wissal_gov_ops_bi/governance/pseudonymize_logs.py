"""RGPD Privacy-by-Design: SHA-256 pseudonymization of technician maintenance logs."""

import hashlib
import os
import socket
from datetime import datetime, timezone

import psycopg2  # type: ignore

RGPD_SALT = os.environ.get("RGPD_SHA256_SALT", "maintipredictive_emsi_2026_salt")


def resolve_pg_host() -> str:
    if os.environ.get("PGHOST"):
        return os.environ["PGHOST"]
    try:
        socket.gethostbyname("postgres")
        return "postgres"
    except OSError:
        return "localhost"


def hash_technician_id(technician_id: str, salt: str = RGPD_SALT) -> str:
    """Return irreversible 64-char SHA-256 hex digest for a technician identifier."""
    payload = f"{salt}:{technician_id.strip()}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def main() -> None:
    pg_host = resolve_pg_host()
    conn = psycopg2.connect(
        host=pg_host,
        port=int(os.environ.get("PGPORT", "5432")),
        dbname=os.environ.get("POSTGRES_BI_DB", "bi_gold"),
        user=os.environ.get("POSTGRES_USER", "postgres"),
        password=os.environ.get("POSTGRES_PASSWORD", "postgres"),
        connect_timeout=5,
    )

    with conn:
        with conn.cursor() as cur:
            # Select top critical/vigilance engines from live predictions for maintenance dispatch
            cur.execute(
                """
                SELECT DISTINCT unit_id, criticality_level
                FROM gold_engine_predictions
                WHERE criticality_level IN ('CRITIQUE', 'VIGILANCE')
                ORDER BY unit_id
                LIMIT 10
                """
            )
            engines = cur.fetchall()
            if not engines:
                engines = [(1, "CRITIQUE"), (2, "VIGILANCE"), (3, "CRITIQUE")]

            sample_techs = ["TECH-MAROC-014", "TECH-MAROC-027", "TECH-MAROC-039", "TECH-MAROC-052"]
            now_utc = datetime.now(timezone.utc)

            # Avoid duplicating logs if already populated in the same run
            cur.execute("DELETE FROM maintenance_logs_pseudonymized")
            inserted = 0
            for idx, (unit_id, crit) in enumerate(engines):
                raw_tech = sample_techs[idx % len(sample_techs)]
                tech_sha256 = hash_technician_id(raw_tech)
                action = (
                    "INSPECTION_TURBINE_URGENTE"
                    if crit == "CRITIQUE"
                    else "CONTROLE_PREVENTIF_CAPTEURS"
                )
                cur.execute(
                    """
                    INSERT INTO maintenance_logs_pseudonymized
                        (unit_id, technician_hash_sha256, action_type, logged_at)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (int(unit_id), tech_sha256, action, now_utc),
                )
                inserted += 1

    conn.close()
    print(
        f"Pseudonymisation SHA-256 terminee : {inserted} journaux inseres dans "
        f"bi_gold.maintenance_logs_pseudonymized (aucun identifiant en clair stocke)."
    )


if __name__ == "__main__":
    main()
