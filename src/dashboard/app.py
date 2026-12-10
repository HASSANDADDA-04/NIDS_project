"""Dashboard Streamlit (couche 8) — supervision simple.

Lancement :
    streamlit run src/dashboard/app.py

Le dashboard n'affiche que des données réellement présentes en base ou dans les
rapports. Si une source manque, il affiche un message explicite au lieu de
valeurs inventées.
"""

import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
import streamlit as st

from src.common.config import (
    REPORTS_DIR,
    STREAM_CHECKPOINT,
    STREAM_INPUT,
)
from src.database.alerts import alert_stats, fetch_alerts
from src.database.db import database_available

st.set_page_config(page_title="NIDS — Supervision", page_icon="🛡️", layout="wide")

PAGES = ["Vue d'ensemble", "Alertes", "Performance du modèle", "Monitoring du rejeu"]


def load_metrics() -> dict | None:
    """Lit les métriques réelles produites par l'entraînement."""
    path = REPORTS_DIR / "metrics.json"
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def page_overview() -> None:
    st.title("🛡️ NIDS — Vue d'ensemble")
    st.caption("Données issues du dataset historique CIC-IDS2017 et d'un rejeu simulé.")

    if not database_available():
        st.warning(
            "Base PostgreSQL indisponible. Vérifier le service et le fichier `.env` "
            "(`python src/database/db.py` pour tester la connexion)."
        )
        return

    stats = alert_stats()
    col1, col2, col3 = st.columns(3)
    col1.metric("Alertes enregistrées", stats["total"])
    col2.metric("Sévérité haute", stats["by_severity"].get("high", 0))
    col3.metric("Sévérité moyenne", stats["by_severity"].get("medium", 0))

    if stats["by_severity"]:
        st.subheader("Répartition par sévérité")
        st.bar_chart(pd.DataFrame(
            {"sévérité": list(stats["by_severity"]), "nb": list(stats["by_severity"].values())}
        ).set_index("sévérité"))


def page_alerts() -> None:
    st.title("🚨 Alertes")
    if not database_available():
        st.warning("Base PostgreSQL indisponible.")
        return

    severity = st.selectbox("Filtrer par sévérité", ["toutes", "high", "medium", "low"])
    alerts = fetch_alerts(limit=500)
    if not alerts:
        st.info("Aucune alerte en base. Lancer le rejeu puis le consumer streaming.")
        return

    frame = pd.DataFrame(alerts)
    if severity != "toutes":
        frame = frame[frame["severity"] == severity]

    st.dataframe(frame, use_container_width=True)
    st.caption(f"{len(frame)} alerte(s) affichée(s).")


def page_model() -> None:
    st.title("🤖 Performance du modèle")
    metrics = load_metrics()
    if metrics is None:
        st.info("Aucune métrique : lancer d'abord `src/ml/train.py`.")
        return

    st.write(f"Modèle retenu : **{metrics['model']}**")
    test = metrics.get("test", {})
    col1, col2, col3, col4 = st.columns(4)
    col1.metric("F1", test.get("f1", "—"))
    col2.metric("Rappel", test.get("recall", "—"))
    col3.metric("Précision", test.get("precision", "—"))
    col4.metric("Accuracy", test.get("accuracy", "—"))

    st.subheader("Matrice de confusion (jeu de test)")
    st.dataframe(
        pd.DataFrame(
            [
                {"": "prédit BENIGN", "réel BENIGN": test.get("tn"), "réel ATTAQUE": test.get("fn")},
                {"": "prédit ATTAQUE", "réel BENIGN": test.get("fp"), "réel ATTAQUE": test.get("tp")},
            ]
        ),
        use_container_width=True,
    )


def page_monitoring() -> None:
    st.title("📡 Monitoring du rejeu")
    st.info(
        "Ceci est un **rejeu simulé** de données historiques, pas une capture réseau live."
    )

    files = sorted(STREAM_INPUT.glob("*.parquet")) if STREAM_INPUT.exists() else []
    col1, col2 = st.columns(2)
    col1.metric("Fichiers déposés", len(files))
    col2.metric("Checkpoint présent", "oui" if STREAM_CHECKPOINT.exists() else "non")

    if files:
        last = files[-1]
        st.write(f"Dernier fichier : `{last.name}`")
        st.write(f"Modifié le : {datetime.fromtimestamp(last.stat().st_mtime):%Y-%m-%d %H:%M:%S}")
    else:
        st.caption("Aucun fichier : lancer `src/streaming/producer.py`.")


def main() -> None:
    page = st.sidebar.radio("Navigation", PAGES)
    st.sidebar.caption("NIDS Spark — projet académique")

    if page == "Vue d'ensemble":
        page_overview()
    elif page == "Alertes":
        page_alerts()
    elif page == "Performance du modèle":
        page_model()
    else:
        page_monitoring()


main()
