"""Évaluation d'un modèle déjà sauvegardé (sans réentraînement)."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import PipelineModel

from src.common.config import FLOWS_PARQUET, MODEL_PATH, REPORTS_DIR
from src.common.schema import TARGET_COLUMN
from src.common.spark_session import get_spark
from src.ml.metrics import binary_metrics, format_metrics


def evaluate(model_path: Path = MODEL_PATH, data_path: Path = FLOWS_PARQUET) -> dict:
    """Recharge le modèle et recalcule les métriques sur les données fournies."""
    spark = get_spark("NIDS-evaluate")
    try:
        model = PipelineModel.load(str(model_path))
        df = spark.read.parquet(str(data_path))
        metrics = binary_metrics(model.transform(df))
        print(format_metrics(f"évaluation sur {data_path}", metrics))

        rows = [{"metrique": key, "valeur": str(value)} for key, value in metrics.items()]
        out = REPORTS_DIR / "evaluation_metrics"
        out.parent.mkdir(parents=True, exist_ok=True)
        spark.createDataFrame(rows).coalesce(1).write.mode("overwrite").option("header", True).csv(
            str(out)
        )
        (REPORTS_DIR / "evaluation.json").write_text(
            json.dumps(metrics, indent=2), encoding="utf-8"
        )
        print(f"rapport écrit dans {REPORTS_DIR}")
        return metrics
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Évaluation d'un modèle MLlib sauvegardé")
    parser.add_argument("--model", default=str(MODEL_PATH))
    parser.add_argument("--data", default=str(FLOWS_PARQUET))
    args = parser.parse_args()
    evaluate(Path(args.model), Path(args.data))


if __name__ == "__main__":
    main()
