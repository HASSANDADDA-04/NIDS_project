"""Consumer Structured Streaming (couche 6).

Lit en continu les fichiers déposés dans `data/stream_input/`, applique le
pipeline MLlib sauvegardé puis écrit les alertes.

Rappel d'honnêteté : la source est un dossier alimenté par un rejeu de données
historiques. Ce n'est pas une capture réseau live.

Sink :
  - PostgreSQL si la connexion est disponible (table security_alerts) ;
  - sinon Parquet dans `data/stream_output/alerts` (mode démonstration).
"""

import argparse
import shutil
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from src.common.config import (
    FLOWS_PARQUET,
    MODEL_PATH,
    STREAM_CHECKPOINT,
    STREAM_INPUT,
    STREAM_OUTPUT,
)
from src.common.schema import LABEL_COLUMN, TARGET_COLUMN
from src.common.spark_session import get_spark
from src.database.alerts import build_alert, insert_alerts
from src.database.db import database_available

MODEL_VERSION = "nids_pipeline"


def score_stream(stream_df, model: PipelineModel):
    """Applique le modèle et normalise la sortie (classe + probabilité)."""
    predictions = model.transform(stream_df)

    # probability est un vecteur [p(classe 0), p(classe 1)] : on garde p(attaque).
    probability = vector_to_array(F.col("probability"))[1]
    score = F.when(probability.isNull(), F.lit(0.0)).otherwise(probability)

    optional = [
        column
        for column in (LABEL_COLUMN, TARGET_COLUMN, "source_ip", "destination_ip")
        if column in predictions.columns
    ]
    return predictions.select(
        *optional,
        F.col("prediction").cast("int").alias("prediction"),
        score.alias("score"),
    )


def make_batch_handler(use_database: bool):
    """Construit la fonction appelée pour chaque micro-lot."""

    def handle_batch(batch_df, batch_id: int) -> None:
        rows = batch_df.collect()
        if not rows:
            print(f"[batch {batch_id}] aucun flux")
            return

        attacks = [row for row in rows if int(row["prediction"]) == 1]
        print(f"[batch {batch_id}] {len(rows)} flux analysés, {len(attacks)} alertes")

        if use_database:
            if attacks:
                alerts = [build_alert(row, MODEL_VERSION) for row in attacks]
                insert_alerts(alerts)
                print(f"[batch {batch_id}] {len(alerts)} alertes écrites dans PostgreSQL")
        else:
            # Mode démonstration : tout est conservé en Parquet, sans base.
            batch_df.write.mode("append").parquet(str(STREAM_OUTPUT / "alerts"))

    return handle_batch


def run(once: bool = False, fresh: bool = False) -> None:
    """Démarre la requête streaming (bornée si once=True)."""
    spark = get_spark("NIDS-alerts-stream")
    try:
        if not MODEL_PATH.exists():
            raise SystemExit(f"Modèle absent ({MODEL_PATH}) : lancer src/ml/train.py")
        if not FLOWS_PARQUET.exists():
            raise SystemExit(f"{FLOWS_PARQUET} absent : lancer src/dataframe/clean.py")

        STREAM_INPUT.mkdir(parents=True, exist_ok=True)

        if fresh:
            shutil.rmtree(STREAM_CHECKPOINT, ignore_errors=True)

        # Schéma explicite repris du Parquet préparé (jamais d'inférence en streaming).
        schema = spark.read.parquet(str(FLOWS_PARQUET)).schema
        model = PipelineModel.load(str(MODEL_PATH))

        stream_df = (
            spark.readStream.schema(schema)
            .option("maxFilesPerTrigger", 1)
            .parquet(str(STREAM_INPUT))
        )
        scored = score_stream(stream_df, model)

        use_database = database_available()
        if use_database:
            print("sink : PostgreSQL (security_alerts)")
        else:
            print("sink : Parquet (mode démonstration, base indisponible)")

        writer = (
            scored.writeStream.foreachBatch(make_batch_handler(use_database))
            .option("checkpointLocation", str(STREAM_CHECKPOINT))
            .queryName("nids_alerts")
        )
        query = (
            writer.trigger(availableNow=True).start()
            if once
            else writer.trigger(processingTime="10 seconds").start()
        )

        print("Requête démarrée. Ctrl+C pour arrêter.")
        query.awaitTermination()
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Consumer Structured Streaming des alertes")
    parser.add_argument("--once", action="store_true", help="Traiter les fichiers présents puis s'arrêter")
    parser.add_argument("--fresh", action="store_true", help="Effacer le checkpoint avant de démarrer")
    args = parser.parse_args()
    run(once=args.once, fresh=args.fresh)


if __name__ == "__main__":
    main()
