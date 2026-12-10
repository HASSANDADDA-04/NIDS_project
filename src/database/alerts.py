"""Écriture et lecture des alertes de sécurité."""

import hashlib
from pathlib import Path

from src.database.db import get_connection, load_env

SCHEMA_FILE = Path(__file__).with_name("schema.sql")

# Seuils simples et explicites : la sévérité est une règle, pas une prédiction.
SEVERITY_HIGH = 0.90
SEVERITY_MEDIUM = 0.70


def compute_severity(score: float | None) -> str:
    """Traduit un score en niveau de sévérité."""
    if score is None:
        return "low"
    if score >= SEVERITY_HIGH:
        return "high"
    if score >= SEVERITY_MEDIUM:
        return "medium"
    return "low"


def build_alert(row, model_version: str = "nids_pipeline") -> dict:
    """Construit un dictionnaire d'alerte à partir d'une ligne de prédiction.

    `row` est une ligne Spark (pyspark.sql.Row) : on la convertit en dictionnaire
    pour lire les champs optionnels sans erreur quand ils sont absents.
    """
    data = row.asDict() if hasattr(row, "asDict") else dict(row)

    prediction = int(data["prediction"])
    score = data.get("score")
    score = float(score) if score is not None else None
    detected = data.get("detected_at")
    source_ip = data.get("source_ip")
    destination_ip = data.get("destination_ip")

    signature = f"{detected}-{prediction}-{score}-{source_ip}-{destination_ip}"
    alert_id = hashlib.md5(signature.encode("utf-8")).hexdigest()

    return {
        "alert_id": alert_id,
        "label_predicted": "ATTACK" if prediction == 1 else "BENIGN",
        "score": score,
        "severity": compute_severity(score),
        "model_version": model_version,
        "source_ip": source_ip,
        "destination_ip": destination_ip,
        "flow_signature": signature,
    }


def init_db() -> None:
    """Crée les tables si elles n'existent pas (script SQL versionné)."""
    load_env()
    sql = SCHEMA_FILE.read_text(encoding="utf-8")
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
        connection.commit()
    finally:
        connection.close()


def insert_alerts(alerts: list[dict]) -> int:
    """Insère des alertes de manière idempotente (ON CONFLICT DO NOTHING)."""
    if not alerts:
        return 0

    load_env()
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            for alert in alerts:
                cursor.execute(
                    """
                    INSERT INTO security_alerts
                        (alert_id, label_predicted, score, severity, model_version,
                         source_ip, destination_ip, flow_signature)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (alert_id) DO NOTHING
                    """,
                    (
                        alert["alert_id"],
                        alert["label_predicted"],
                        alert["score"],
                        alert["severity"],
                        alert["model_version"],
                        alert.get("source_ip"),
                        alert.get("destination_ip"),
                        alert.get("flow_signature"),
                    ),
                )
        connection.commit()
        return len(alerts)
    finally:
        connection.close()


def fetch_alerts(limit: int = 200) -> list[dict]:
    """Retourne les dernières alertes (utilisé par le dashboard)."""
    load_env()
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT alert_id, detected_at, label_predicted, score, severity, status
                FROM security_alerts
                ORDER BY detected_at DESC
                LIMIT %s
                """,
                (limit,),
            )
            columns = [description[0] for description in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        connection.close()


def alert_stats() -> dict:
    """Quelques compteurs pour la page « vue d'ensemble »."""
    load_env()
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM security_alerts")
            total = cursor.fetchone()[0]
            cursor.execute(
                "SELECT severity, COUNT(*) FROM security_alerts GROUP BY severity"
            )
            by_severity = dict(cursor.fetchall())
            cursor.execute(
                "SELECT label_predicted, COUNT(*) FROM security_alerts GROUP BY label_predicted"
            )
            by_label = dict(cursor.fetchall())
        return {"total": total, "by_severity": by_severity, "by_label": by_label}
    finally:
        connection.close()
