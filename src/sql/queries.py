"""Requêtes Spark SQL (couche 4) — analyses métier sur les flux préparés.

Chaque requête est écrite « au plus juste » : si une colonne n'existe pas dans
les fichiers réels, la requête est signalée comme ignorée au lieu de planter.
C'est volontaire : le schéma réel n'est connu qu'après l'étape 3.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import FLOWS_PARQUET
from src.common.schema import LABEL_COLUMN, TARGET_COLUMN
from src.common.spark_session import get_spark

VIEW_NAME = "flows"


def top_attacks(view):
    """Classement des libellés d'attaque."""
    return f"""
        SELECT {LABEL_COLUMN} AS attaque, COUNT(*) AS nb_flux
        FROM {view}
        WHERE {TARGET_COLUMN} = 1
        GROUP BY {LABEL_COLUMN}
        ORDER BY nb_flux DESC
    """


def traffic_balance(view):
    """Équilibre bénin / attaque et part d'attaques."""
    return f"""
        SELECT
            COUNT(*) AS nb_flux_total,
            SUM({TARGET_COLUMN}) AS nb_attaques,
            ROUND(100.0 * SUM({TARGET_COLUMN}) / COUNT(*), 2) AS pct_attaques
        FROM {view}
    """


def duration_by_class(view):
    """Durée moyenne des flux par classe (colonne flow_duration)."""
    return f"""
        SELECT
            {TARGET_COLUMN} AS classe,
            ROUND(AVG(flow_duration), 2) AS duree_moyenne,
            ROUND(MAX(flow_duration), 2) AS duree_max
        FROM {view}
        GROUP BY {TARGET_COLUMN}
        ORDER BY classe
    """


def top_destination_ports(view):
    """Ports de destination les plus visés."""
    return f"""
        SELECT destination_port, COUNT(*) AS nb_flux
        FROM {view}
        GROUP BY destination_port
        ORDER BY nb_flux DESC
        LIMIT 10
    """


def protocol_mix(view):
    """Répartition par protocole (6 = TCP, 17 = UDP, 1 = ICMP)."""
    return f"""
        SELECT protocol, COUNT(*) AS nb_flux,
               ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM {view}), 2) AS pct
        FROM {view}
        GROUP BY protocol
        ORDER BY nb_flux DESC
    """


QUERIES = {
    "Équilibre bénin / attaque": traffic_balance,
    "Types d'attaque les plus fréquents": top_attacks,
    "Durée moyenne par classe": duration_by_class,
    "Top 10 des ports de destination": top_destination_ports,
    "Répartition par protocole": protocol_mix,
}


def run_all(spark, view_name=VIEW_NAME, show_plan_for=None) -> None:
    """Exécute toutes les requêtes et affiche les résultats."""
    for title, builder in QUERIES.items():
        sql = builder(view_name)
        print(f"\n=== {title} ===")
        try:
            spark.sql(sql).show(20, truncate=False)
        except Exception as error:  # colonne absente ou données inattendues
            first_line = str(error).splitlines()[0]
            print(f"  requête ignorée : {first_line}")

    if show_plan_for:
        # explain() : comprendre le plan avant d'optimiser (exigence de l'étape 8).
        print(f"\n=== Plan d'exécution : {show_plan_for} ===")
        try:
            spark.sql(QUERIES[show_plan_for](view_name)).explain()
        except Exception as error:
            print(f"  plan indisponible : {str(error).splitlines()[0]}")


def main() -> None:
    spark = get_spark("NIDS-sql")
    try:
        if not FLOWS_PARQUET.exists():
            raise SystemExit(
                f"{FLOWS_PARQUET} absent : lancer d'abord src/dataframe/clean.py"
            )
        spark.read.parquet(str(FLOWS_PARQUET)).createOrReplaceTempView(VIEW_NAME)
        run_all(spark, show_plan_for="Durée moyenne par classe")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
