"""Configuration centrale du projet NIDS.

Toutes les valeurs peuvent être surchargées par des variables d'environnement,
ce qui évite de modifier le code quand on change de machine.
"""

import os
from pathlib import Path

# Racine du dépôt : <projet>/src/common/config.py -> remonter de 3 niveaux.
PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _path(env_name: str, default: Path) -> Path:
    """Lit un chemin dans l'environnement, sinon utilise la valeur par défaut."""
    return Path(os.getenv(env_name, str(default)))


# --- Données -------------------------------------------------------------
DATA_DIR = _path("NIDS_DATA_DIR", PROJECT_ROOT / "data")
DATA_RAW = _path("NIDS_DATA_RAW", DATA_DIR / "raw")
DATA_PROCESSED = _path("NIDS_DATA_PROCESSED", DATA_DIR / "processed")
STREAM_INPUT = _path("NIDS_STREAM_INPUT", DATA_DIR / "stream_input")
STREAM_ARCHIVE = _path("NIDS_STREAM_ARCHIVE", DATA_DIR / "stream_archive")
STREAM_OUTPUT = _path("NIDS_STREAM_OUTPUT", DATA_DIR / "stream_output")
REPLAY_TMP = _path("NIDS_REPLAY_TMP", DATA_DIR / "replay_tmp")

# Sous-dossier Parquet produit par le nettoyage (un dossier = un dataset Spark).
FLOWS_PARQUET = DATA_PROCESSED / "flows"

# --- Artefacts -----------------------------------------------------------
MODELS_DIR = _path("NIDS_MODELS_DIR", PROJECT_ROOT / "models")
CHECKPOINTS_DIR = _path("NIDS_CHECKPOINTS_DIR", PROJECT_ROOT / "checkpoints")
REPORTS_DIR = _path("NIDS_REPORTS_DIR", PROJECT_ROOT / "reports")

MODEL_PATH = MODELS_DIR / "nids_pipeline"
STREAM_CHECKPOINT = CHECKPOINTS_DIR / "alerts_stream"

# --- Spark ---------------------------------------------------------------
SPARK_MASTER = os.getenv("NIDS_SPARK_MASTER", "local[4]")
SPARK_SHUFFLE_PARTITIONS = os.getenv("NIDS_SHUFFLE_PARTITIONS", "8")

# --- Découpage des données ----------------------------------------------
# Le découpage est aléatoire avec une graine fixe pour être reproductible.
# Limite connue : un découpage temporel serait plus rigoureux (voir étape 9).
TRAIN_RATIO = 0.70
VALIDATION_RATIO = 0.15
TEST_RATIO = 0.15
RANDOM_SEED = 42

# --- Streaming simulé ----------------------------------------------------
STREAM_INTERVAL = int(os.getenv("NIDS_STREAM_INTERVAL", "5"))
STREAM_CHUNK_ROWS = int(os.getenv("NIDS_STREAM_CHUNK_ROWS", "2000"))


def ensure_directories() -> None:
    """Crée les dossiers de travail s'ils n'existent pas encore."""
    for directory in (
        DATA_RAW,
        DATA_PROCESSED,
        STREAM_INPUT,
        STREAM_ARCHIVE,
        STREAM_OUTPUT,
        REPLAY_TMP,
        MODELS_DIR,
        CHECKPOINTS_DIR,
        REPORTS_DIR,
    ):
        directory.mkdir(parents=True, exist_ok=True)


if __name__ == "__main__":
    # Petit contrôle manuel : python src/common/config.py
    print("PROJECT_ROOT   :", PROJECT_ROOT)
    print("DATA_RAW       :", DATA_RAW)
    print("FLOWS_PARQUET  :", FLOWS_PARQUET)
    print("MODEL_PATH     :", MODEL_PATH)
    print("SPARK_MASTER   :", SPARK_MASTER)
