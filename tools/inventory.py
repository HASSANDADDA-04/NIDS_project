"""Inventaire des fichiers bruts CIC-IDS2017 (étape 3).

Ce script ne nettoie rien et n'invente rien : il décrit ce qui est réellement
présent dans data/raw/ (taille, lignes, colonnes, labels) et produit un rapport
JSON + Markdown utilisé pour figer le schéma.

Lancement :
    spark-submit tools/inventory.py --path data/raw
"""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.common.config import DATA_RAW, REPORTS_DIR
from src.common.schema import LABEL_COLUMN
from src.common.spark_session import get_spark
from src.dataframe.clean import standardize_columns
from src.ingestion.load_csv import csv_files, read_raw_csv

IP_HINTS = ("source_ip", "src_ip", "destination_ip", "dst_ip")


def inspect_file(spark, file: Path, count_rows: bool = True) -> dict:
    """Décrit un fichier CSV : taille, lignes, colonnes et distribution du label.

    Les noms de colonnes sont normalisés pour l'analyse, mais la correspondance
    avec les noms d'origine est conservée dans le rapport.
    """
    raw = read_raw_csv(spark, file)
    df, mapping = standardize_columns(raw)
    normalized = list(mapping.values())

    info = {
        "file": file.name,
        "size_mb": round(file.stat().st_size / (1024 * 1024), 2),
        "columns": len(df.columns),
        "rows": df.count() if count_rows else None,
        "raw_columns": list(mapping.keys()),
        "normalized_columns": normalized,
        "has_source_ip": any(name in normalized for name in IP_HINTS[:2]),
        "has_destination_ip": any(name in normalized for name in IP_HINTS[2:]),
        "has_timestamp": "timestamp" in normalized,
        "has_port": "destination_port" in normalized,
        "labels": {},
    }

    if LABEL_COLUMN in df.columns:
        counts = df.groupBy(LABEL_COLUMN).count().orderBy("count", ascending=False).limit(30)
        info["labels"] = {str(row[0]).strip(): row[1] for row in counts.collect()}

    return info


def write_report(files_info: list[dict]) -> Path:
    """Écrit le rapport JSON et une synthèse Markdown lisible."""
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)

    json_path = REPORTS_DIR / "inventory.json"
    json_path.write_text(json.dumps(files_info, indent=2, ensure_ascii=False), encoding="utf-8")

    lines = [
        "# Inventaire du dataset (étape 3)",
        "",
        "| Fichier | Taille (Mo) | Lignes | Colonnes | IP src | IP dst | Port |",
        "|---|---|---|---|---|---|---|",
    ]
    for info in files_info:
        lines.append(
            f"| {info['file']} | {info['size_mb']} | {info['rows']} | {info['columns']} "
            f"| {'oui' if info['has_source_ip'] else 'non'} "
            f"| {'oui' if info['has_destination_ip'] else 'non'} "
            f"| {'oui' if info['has_port'] else 'non'} |"
        )

    total_rows = sum(info["rows"] or 0 for info in files_info)
    lines += ["", f"**Total de lignes** : {total_rows}", "", "## Labels observés", ""]
    for info in files_info:
        if info["labels"]:
            lines.append(f"### {info['file']}")
            lines += [f"- {label} : {count}" for label, count in info["labels"].items()]
            lines.append("")

    md_path = REPORTS_DIR / "inventory.md"
    md_path.write_text("\n".join(lines), encoding="utf-8")
    return md_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Inventaire des CSV de data/raw")
    parser.add_argument("--path", default=str(DATA_RAW))
    parser.add_argument("--no-rows", action="store_true", help="Ne pas compter les lignes (plus rapide)")
    args = parser.parse_args()

    files = csv_files(Path(args.path))
    if not files:
        raise SystemExit(
            f"Aucun CSV dans {args.path}. Télécharger CIC-IDS2017 : "
            "https://www.unb.ca/cic/datasets/ids-2017.html"
        )

    spark = get_spark("NIDS-inventory")
    try:
        infos = [inspect_file(spark, file, count_rows=not args.no_rows) for file in files]
        for info in infos:
            print(
                f"{info['file']:<60} {info['size_mb']:>8} Mo  "
                f"{str(info['rows']):>10} lignes  {info['columns']:>3} colonnes  "
                f"labels={len(info['labels'])}"
            )
            print(
                f"  IP src={info['has_source_ip']}  IP dst={info['has_destination_ip']}  "
                f"port={info['has_port']}  timestamp={info['has_timestamp']}"
            )
        print(f"rapport : {write_report(infos)}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
