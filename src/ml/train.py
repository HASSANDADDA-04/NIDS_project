"""Entraînement du détecteur (couche 5 — Spark MLlib).

Démarche volontairement simple :
  1. lire le Parquet nettoyé ;
  2. découper train / validation / test (graine fixe, reproductible) ;
  3. entraîner deux modèles : régression logistique (référence) et forêt aléatoire ;
  4. choisir sur la validation, puis évaluer UNE SEULE FOIS sur le test ;
  5. sauvegarder le pipeline complet (preprocessing + modèle).

Le pipeline sauvegardé contient le VectorAssembler : il suffit donc de le
recharger pour obtenir exactement le même prétraitement en streaming.
"""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import VectorAssembler

from src.common.config import (
    FLOWS_PARQUET,
    MODEL_PATH,
    RANDOM_SEED,
    REPORTS_DIR,
    TRAIN_RATIO,
    VALIDATION_RATIO,
)
from src.common.schema import TARGET_COLUMN, feature_columns
from src.common.spark_session import get_spark
from src.ml.metrics import binary_metrics, format_metrics


def split_dataset(df, seed: int = RANDOM_SEED):
    """Découpe train / validation / test.

    Limite assumée : le découpage est aléatoire. Des flux consécutifs se
    ressemblent beaucoup ; un découpage temporel (par jour/fichier) serait plus
    rigoureux et pourra remplacer celui-ci à l'étape 9.
    """
    test_ratio = round(1.0 - TRAIN_RATIO - VALIDATION_RATIO, 2)
    train, validation, test = df.randomSplit(
        [TRAIN_RATIO, VALIDATION_RATIO, test_ratio], seed=seed
    )
    return train, validation, test


def build_pipeline(features: list[str], classifier) -> Pipeline:
    """Assemble le vecteur de variables puis applique le classifieur."""
    assembler = VectorAssembler(inputCols=features, outputCol="features", handleInvalid="skip")
    return Pipeline(stages=[assembler, classifier])


def train(input_path: Path = FLOWS_PARQUET, sample_fraction: float | None = None) -> dict:
    """Entraîne les deux modèles et sauvegarde le meilleur."""
    spark = get_spark("NIDS-train")
    try:
        df = spark.read.parquet(str(input_path))
        if sample_fraction:
            df = df.sample(fraction=sample_fraction, seed=RANDOM_SEED)

        features = feature_columns(df)
        if not features:
            raise SystemExit("Aucune colonne numérique utilisable comme variable.")

        print(f"{len(features)} variables retenues (label et identifiants exclus).")
        train_df, validation_df, test_df = split_dataset(df)
        print(
            f"lignes : train={train_df.count()}  "
            f"validation={validation_df.count()}  test={test_df.count()}"
        )

        candidates = {
            "regression_logistique": build_pipeline(
                features,
                LogisticRegression(
                    featuresCol="features", labelCol=TARGET_COLUMN, maxIter=20
                ),
            ),
            "foret_aleatoire": build_pipeline(
                features,
                RandomForestClassifier(
                    featuresCol="features",
                    labelCol=TARGET_COLUMN,
                    numTrees=30,
                    maxDepth=8,
                    seed=RANDOM_SEED,
                ),
            ),
        }

        # --- Sélection sur la validation uniquement -------------------------
        validation_scores = {}
        fitted = {}
        for name, pipeline in candidates.items():
            print(f"entraînement : {name} ...")
            model = pipeline.fit(train_df)
            metrics = binary_metrics(model.transform(validation_df))
            validation_scores[name] = metrics
            fitted[name] = model
            print(format_metrics(f"validation — {name}", metrics))

        best_name = max(validation_scores, key=lambda key: validation_scores[key]["f1"])
        best_model = fitted[best_name]
        print(f"\nmodèle retenu : {best_name} (F1 validation = {validation_scores[best_name]['f1']})")

        # --- Évaluation finale, une seule fois, sur le test -----------------
        test_metrics = binary_metrics(best_model.transform(test_df))
        print(format_metrics(f"TEST — {best_name}", test_metrics))

        MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
        best_model.write().overwrite().save(str(MODEL_PATH))
        print(f"pipeline sauvegardé : {MODEL_PATH}")

        report = {
            "model": best_name,
            "features": features,
            "validation": validation_scores,
            "test": test_metrics,
            "sample_fraction": sample_fraction,
        }
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        (REPORTS_DIR / "metrics.json").write_text(
            json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return report
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraînement MLlib (binaire BENIGN/ATTACK)")
    parser.add_argument("--input", default=str(FLOWS_PARQUET))
    parser.add_argument(
        "--sample-fraction",
        type=float,
        default=None,
        help="Fraction d'échantillon pour un essai rapide (ex. 0.1)",
    )
    args = parser.parse_args()
    train(Path(args.input), sample_fraction=args.sample_fraction)


if __name__ == "__main__":
    main()
