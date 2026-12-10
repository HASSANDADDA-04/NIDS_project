"""Producteur de rejeu (couche 6) — SIMULATION de streaming.

Ce producteur ne capture rien : il découpe le dataset historique préparé en
petits fichiers Parquet et les dépose progressivement dans
`data/stream_input/`, comme le ferait un collecteur réseau.

Dépôt atomique : le fichier est copié sous un nom caché (préfixe `.`) puis
renommé. Spark ignore les fichiers commençant par `.` ou `_`, il ne lira donc
jamais un fichier à moitié écrit.
"""

import argparse
import math
import os
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from src.common.config import (
    FLOWS_PARQUET,
    REPLAY_TMP,
    STREAM_ARCHIVE,
    STREAM_INPUT,
    STREAM_INTERVAL,
    ensure_directories,
)
from src.common.spark_session import get_spark


def split_into_files(spark, source: Path, rows_per_file: int, max_files: int | None):
    """Découpe le dataset en N fichiers Parquet de taille comparable."""
    df = spark.read.parquet(str(source))
    total = df.count()
    if total == 0:
        raise SystemExit(f"{source} est vide : rien à rejouer.")

    parts = max(1, math.ceil(total / rows_per_file))
    if max_files:
        parts = min(parts, max_files)

    shutil.rmtree(REPLAY_TMP, ignore_errors=True)
    REPLAY_TMP.mkdir(parents=True, exist_ok=True)

    df.repartition(parts).write.mode("overwrite").parquet(str(REPLAY_TMP))
    files = sorted(path for path in REPLAY_TMP.glob("*.parquet"))
    return files, total, parts


def publish(files: list[Path], interval: float, archive: bool = False) -> None:
    """Dépose les fichiers un par un, avec dépôt atomique."""
    STREAM_INPUT.mkdir(parents=True, exist_ok=True)
    for index, file in enumerate(files, start=1):
        target = STREAM_INPUT / f"batch_{index:04d}.parquet"
        staging = STREAM_INPUT / f".batch_{index:04d}.parquet"  # caché : ignoré par Spark
        shutil.copyfile(file, staging)
        os.replace(staging, target)  # renommage atomique
        print(f"[{index}/{len(files)}] déposé : {target.name}")

        if archive:
            STREAM_ARCHIVE.mkdir(parents=True, exist_ok=True)
            shutil.move(str(file), str(STREAM_ARCHIVE / file.name))

        if index < len(files):
            time.sleep(interval)


def main() -> None:
    parser = argparse.ArgumentParser(description="Rejeu simulé du dataset vers stream_input/")
    parser.add_argument("--source", default=str(FLOWS_PARQUET), help="Parquet à rejouer")
    parser.add_argument("--rows-per-file", type=int, default=2000, help="Lignes par fichier déposé")
    parser.add_argument("--interval", type=float, default=STREAM_INTERVAL, help="Secondes entre dépôts")
    parser.add_argument("--max-files", type=int, default=None, help="Limiter le nombre de fichiers")
    parser.add_argument("--archive", action="store_true", help="Déplacer les fichiers rejoués")
    args = parser.parse_args()

    ensure_directories()
    source = Path(args.source)
    if not source.exists():
        raise SystemExit(f"{source} absent : lancer d'abord src/dataframe/clean.py")

    spark = get_spark("NIDS-replay-producer")
    try:
        files, total, parts = split_into_files(
            spark, source, args.rows_per_file, args.max_files
        )
        print(f"{total} flux découpés en {parts} fichiers (~{args.rows_per_file} lignes chacun).")
        publish(files, args.interval, archive=args.archive)
        print("Rejeu terminé. Ceci était une SIMULATION sur données historiques.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
