"""Prédiction sur de nouvelles données avec le modèle sauvegardé.

Point clé : le fichier d'entrée est passé par **le même prétraitement** que
l'entraînement (noms de colonnes normalisés, valeurs non finies écartées).
Sans cela, le VectorAssembler ne retrouverait pas ses colonnes et la prédiction
échouerait — c'est exactement le piège à éviter entre batch et streaming.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import PipelineModel

from src.common.config import DATA_PROCESSED, MODEL_PATH
from src.common.schema import LABEL_COLUMN, TARGET_COLUMN
from src.common.spark_session import get_spark
from src.dataframe.clean import build_clean_frame

PREDICTION_COLUMN = "prediction"


def load_any(spark, path: Path):
    """Lit un CSV (brut) ou un Parquet (déjà préparé)."""
    if path.is_dir() or path.suffix == ".parquet":
        return spark.read.parquet(str(path))
    return spark.read.option("header", True).option("inferSchema", True).csv(str(path))


def predict(input_path: Path, output_path: Path, model_path: Path = MODEL_PATH):
    """Applique le pipeline et écrit les prédictions."""
    spark = get_spark("NIDS-predict")
    try:
        model = PipelineModel.load(str(model_path))
        raw = load_any(spark, input_path)

        # Même prétraitement que l'entraînement ; le label est optionnel ici.
        prepared = build_clean_frame(raw, drop_duplicates=False, require_label=False)
        predictions = model.transform(prepared)

        columns = [PREDICTION_COLUMN]
        if "probability" in predictions.columns:
            columns.append("probability")
        for extra in (LABEL_COLUMN, TARGET_COLUMN):
            if extra in predictions.columns:
                columns.insert(0, extra)

        result = predictions.select(*columns)
        result.write.mode("overwrite").parquet(str(output_path))

        total = result.count()
        attacks = result.filter(f"{PREDICTION_COLUMN} = 1").count()
        print(f"prédictions écrites : {output_path}")
        if total:
            print(f"flux analysés       : {total}")
            print(f"flux signalés       : {attacks} ({100 * attacks / total:.2f} %)")
        else:
            print("aucun flux analysé (fichier vide après nettoyage)")
        return result
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Prédiction avec le modèle MLlib sauvegardé")
    parser.add_argument("--input", required=True, help="CSV ou Parquet à analyser")
    parser.add_argument(
        "--output", default=str(DATA_PROCESSED / "predictions"), help="Dossier Parquet de sortie"
    )
    parser.add_argument("--model", default=str(MODEL_PATH))
    args = parser.parse_args()
    predict(Path(args.input), Path(args.output), Path(args.model))


if __name__ == "__main__":
    main()
