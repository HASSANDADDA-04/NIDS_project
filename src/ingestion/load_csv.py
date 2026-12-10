"""Lecture des fichiers CSV bruts de CIC-IDS2017 (couche 1 : ingestion).

Ce module ne devine rien : il lit ce qui existe et expose un résumé vérifiable.
Le schéma définitif sera figé après l'étape 3 (inventaire).
"""

import sys
from pathlib import Path

# Permet d'exécuter le fichier directement : spark-submit src/ingestion/load_csv.py
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, SparkSession, functions as F

from src.common.config import DATA_RAW
from src.common.schema import LABEL_COLUMN, find_column, standardize_name
from src.common.spark_session import get_spark


def csv_files(path: Path) -> list[Path]:
    """Liste les fichiers CSV d'un dossier (sous-dossiers inclus), ou le fichier donné.

    La recherche récursive évite l'erreur classique : dataset décompressé dans
    data/raw/MachineLearningCSV/ et non directement dans data/raw/.
    """
    if path.is_file():
        return [path]
    return sorted(p for p in path.rglob("*.csv") if p.is_file())


def read_raw_csv(spark: SparkSession, path: Path) -> DataFrame:
    """Lit un CSV, ou tous les CSV d'un dossier (sous-dossiers inclus).

    CIC-IDS2017 contient des cellules « Infinity » dans les colonnes de débit :
    sans ces options, Spark typerait la colonne en texte et perdrait la variable.
    """
    files = csv_files(path)
    if not files:
        raise FileNotFoundError(f"Aucun fichier CSV dans {path}")

    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("sep", ",")
        .option("mode", "PERMISSIVE")
        .option("positiveInf", "Infinity")
        .option("negativeInf", "-Infinity")
        .option("nanValue", "NaN")
        .csv([str(file) for file in files])
    )


def summarize(df: DataFrame, name: str = "") -> dict:
    """Résumé minimal : nombre de lignes, de colonnes et colonnes normalisées."""
    return {
        "source": name,
        "rows": df.count(),
        "columns": len(df.columns),
        "normalized_columns": [standardize_name(c) for c in df.columns],
    }


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="Aperçu des CSV bruts (étape 3).")
    parser.add_argument("--path", default=str(DATA_RAW), help="Fichier CSV ou dossier à inspecter")
    args = parser.parse_args()

    target = Path(args.path)
    files = csv_files(target)
    if not files:
        raise SystemExit(f"Aucun fichier CSV trouvé dans {target}")

    spark = get_spark("NIDS-ingestion")
    try:
        for file in files:
            df = read_raw_csv(spark, file)
            info = summarize(df, file.name)
            print(f"\n=== {info['source']} ===")
            print(f"lignes   : {info['rows']}")
            print(f"colonnes : {info['columns']}")
            print("aperçu   :")
            df.printSchema()

            # Les noms bruts contiennent des espaces : on retrouve la vraie colonne.
            label_column = find_column(df.columns, LABEL_COLUMN)
            if label_column:
                labels = (
                    df.select(F.col(f"`{label_column}`").alias(LABEL_COLUMN))
                    .groupBy(LABEL_COLUMN)
                    .count()
                    .orderBy("count", ascending=False)
                )
                labels.show(30, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
