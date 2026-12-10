"""Nettoyage des CSV bruts vers un Parquet réutilisable (couches 1 et 2).

Étapes, dans l'ordre :
  1. harmonisation des noms de colonnes (et conservation de la correspondance) ;
  2. normalisation du label et création de la cible binaire ;
  3. remplacement des valeurs non finies (NaN, +/-Inf) par null ;
  4. suppression des lignes incomplètes et (optionnellement) des doublons ;
  5. écriture en Parquet.

Les données brutes ne sont jamais modifiées.
"""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, functions as F

from src.common.config import (
    FLOWS_PARQUET,
    REPORTS_DIR,
    ensure_directories,
)
from src.common.schema import (
    BENIGN,
    ID_COLUMNS,
    LABEL_COLUMN,
    TARGET_COLUMN,
    is_numeric,
    standardize_name,
)
from src.common.spark_session import get_spark
from src.ingestion.load_csv import read_raw_csv

# Au-delà de cette borne, la valeur est nécessairement une infini (Inf / -Inf).
# Comparer à 1e308 évite d'introduire des littéraux infinis dans le plan Spark.
FINITE_BOUND = 1e308


def standardize_columns(df: DataFrame) -> tuple[DataFrame, dict]:
    """Renomme les colonnes en snake_case et retourne la correspondance."""
    mapping = {old: standardize_name(old) for old in df.columns}
    duplicates = [name for name, count in Counter(mapping.values()).items() if count > 1]
    if duplicates:
        raise ValueError(f"Noms de colonnes en collision après normalisation : {duplicates}")

    for old, new in mapping.items():
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df, mapping


def clean_label(df: DataFrame) -> DataFrame:
    """Nettoie le label, supprime les lignes sans label, crée la cible binaire."""
    if LABEL_COLUMN not in df.columns:
        raise ValueError(f"Colonne '{LABEL_COLUMN}' absente : vérifier les fichiers d'entrée.")

    df = df.withColumn(LABEL_COLUMN, F.trim(F.col(LABEL_COLUMN).cast("string")))
    df = df.filter(F.col(LABEL_COLUMN).isNotNull() & (F.length(F.col(LABEL_COLUMN)) > 0))
    # Les libellés bénins sont écrits de façon variable : on les normalise en BENIGN.
    df = df.withColumn(
        LABEL_COLUMN,
        F.when(F.upper(F.col(LABEL_COLUMN)) == BENIGN, F.lit(BENIGN)).otherwise(F.col(LABEL_COLUMN)),
    )
    df = df.withColumn(
        TARGET_COLUMN,
        F.when(F.col(LABEL_COLUMN) == BENIGN, F.lit(0)).otherwise(F.lit(1)).cast("int"),
    )
    return df


def trim_text_identifiers(df: DataFrame) -> DataFrame:
    """Supprime les espaces autour des identifiants texte (IP, horodatage...)."""
    for column in ID_COLUMNS:
        if column in df.columns:
            df = df.withColumn(column, F.trim(F.col(column).cast("string")))
    return df


def replace_non_finite(df: DataFrame) -> DataFrame:
    """Remplace NaN et +/-Inf par null dans toutes les colonnes numériques."""
    numeric = [name for name, dtype in df.dtypes if is_numeric(dtype)]
    for column in numeric:
        df = df.withColumn(
            column,
            F.when(
                F.col(column).isNull()
                | F.isnan(F.col(column).cast("double"))
                | (F.col(column) > FINITE_BOUND)
                | (F.col(column) < -FINITE_BOUND),
                F.lit(None),
            ).otherwise(F.col(column)),
        )
    return df


def build_clean_frame(
    df: DataFrame, drop_duplicates: bool = True, require_label: bool = True
) -> DataFrame:
    """Applique toute la chaîne de nettoyage (sans écrire sur disque).

    `require_label=False` permet de réutiliser exactement le même prétraitement
    en prédiction, sur des fichiers sans colonne Label.
    """
    df, _ = standardize_columns(df)
    df = trim_text_identifiers(df)

    has_label = LABEL_COLUMN in df.columns
    if has_label:
        df = clean_label(df)
    elif require_label:
        raise ValueError(f"Colonne '{LABEL_COLUMN}' absente : vérifier les fichiers d'entrée.")

    df = replace_non_finite(df)

    numeric = [name for name, dtype in df.dtypes if is_numeric(dtype)]
    # Les lignes incomplètes sont écartées : un flux sans mesure est inutilisable.
    subset = numeric + ([LABEL_COLUMN] if has_label else [])
    if subset:
        df = df.dropna(subset=subset)

    if drop_duplicates:
        df = df.dropDuplicates()
    return df


def run(input_path: Path, output_path: Path, drop_duplicates: bool = True) -> dict:
    """Exécute l'ingestion + nettoyage et écrit le Parquet préparé."""
    ensure_directories()
    spark = get_spark("NIDS-clean")
    try:
        raw = read_raw_csv(spark, input_path)
        rows_before = raw.count()

        raw_columns = list(raw.columns)
        cleaned = build_clean_frame(raw, drop_duplicates=drop_duplicates)
        rows_after = cleaned.count()

        label_counts = cleaned.groupBy(LABEL_COLUMN).count().orderBy(F.desc("count"))
        label_rows = [(row[LABEL_COLUMN], row["count"]) for row in label_counts.collect()]

        cleaned.write.mode("overwrite").option("compression", "snappy").parquet(str(output_path))

        report = {
            "input": str(input_path),
            "output": str(output_path),
            "rows_before": rows_before,
            "rows_after": rows_after,
            "rows_removed": rows_before - rows_after,
            "columns_before": len(raw_columns),
            "columns_after": len(cleaned.columns),
            "drop_duplicates": drop_duplicates,
            "label_counts": dict(label_rows),
            "column_mapping": {old: standardize_name(old) for old in raw_columns},
        }

        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        (REPORTS_DIR / "clean_report.json").write_text(
            json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return report
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Nettoyage CIC-IDS2017 -> Parquet")
    parser.add_argument("--input", default="data/raw", help="CSV ou dossier d'entrée")
    parser.add_argument("--output", default=str(FLOWS_PARQUET), help="Dossier Parquet de sortie")
    parser.add_argument(
        "--keep-duplicates",
        action="store_true",
        help="Conserver les doublons exacts (plus rapide sur un gros volume)",
    )
    args = parser.parse_args()

    report = run(Path(args.input), Path(args.output), drop_duplicates=not args.keep_duplicates)

    print("\n=== Nettoyage terminé ===")
    print(f"lignes avant : {report['rows_before']}")
    print(f"lignes après : {report['rows_after']}  (-{report['rows_removed']})")
    print(f"colonnes     : {report['columns_before']} -> {report['columns_after']}")
    print("répartition des labels :")
    for label, count in list(report["label_counts"].items())[:20]:
        print(f"  {label:<40} {count}")


if __name__ == "__main__":
    main()
