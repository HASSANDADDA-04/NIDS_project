"""Traitements RDD (couche 3) — démonstration pédagogique.

Objectif du module : montrer la différence entre *transformation* (paresseuse)
et *action* (déclenche l'exécution), puis comparer une agrégation RDD avec
l'agrégation DataFrame équivalente.

On ne fait JAMAIS de collect() sur le dataset complet : seuls des agrégats
(quelques lignes) sont ramenés sur le driver.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import FLOWS_PARQUET
from src.common.schema import LABEL_COLUMN, TARGET_COLUMN
from src.common.spark_session import get_spark


def count_by_label_rdd(df):
    """Compte les flux par libellé avec reduceByKey (RDD de paires)."""
    pairs = df.select(LABEL_COLUMN).rdd.map(lambda row: (row[0], 1))  # transformation
    return pairs.reduceByKey(lambda a, b: a + b).collect()            # action


def sum_by_class_rdd(df):
    """Somme des flux par classe binaire avec countByKey."""
    pairs = df.select(TARGET_COLUMN).rdd.map(lambda row: (row[0], 1))
    return pairs.countByKey()


def filter_attack_rdd(df):
    """Nombre de flux d'attaque via filter + count (transformation + action)."""
    return df.select(TARGET_COLUMN).rdd.filter(lambda row: row[0] == 1).count()


def main() -> None:
    spark = get_spark("NIDS-rdd")
    try:
        if not FLOWS_PARQUET.exists():
            raise SystemExit(
                f"{FLOWS_PARQUET} absent : lancer d'abord src/dataframe/clean.py"
            )

        df = spark.read.parquet(str(FLOWS_PARQUET))

        print("=== RDD : nombre de flux par libellé (reduceByKey) ===")
        for label, count in sorted(count_by_label_rdd(df), key=lambda kv: -kv[1])[:20]:
            print(f"  {str(label):<40} {count}")

        print("\n=== RDD : répartition binaire (countByKey) ===")
        binary = sum_by_class_rdd(df)
        print(f"  BENIGN  (0) : {binary.get(0, 0)}")
        print(f"  ATTAQUE (1) : {binary.get(1, 0)}")

        print("\n=== RDD : flux d'attaque (filter + count) ===")
        print(f"  {filter_attack_rdd(df)}")

        # Contrôle de cohérence : la même agrégation en DataFrame doit concorder.
        print("\n=== Vérification DataFrame équivalente ===")
        df.groupBy(TARGET_COLUMN).count().orderBy(TARGET_COLUMN).show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
