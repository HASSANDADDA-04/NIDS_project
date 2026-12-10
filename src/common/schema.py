"""Règles de schéma et de labellisation partagées par tout le pipeline.

Point important : ce module ne fixe PAS la liste des colonnes du dataset.
Le schéma réel est établi à l'étape 3 (inventaire), puis figé ici.
"""

import re

LABEL_COLUMN = "label"            # libellé d'origine (BENIGN, DoS Hulk, ...)
TARGET_COLUMN = "label_binaire"   # 0 = BENIGN, 1 = attaque
BENIGN = "BENIGN"

# Types numériques reconnus par Spark pour la sélection des variables.
NUMERIC_TYPES = ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal")

# Colonnes d'identification : utiles pour l'analyse ou les graphes,
# jamais pour l'apprentissage (fuite du label, inutiles en streaming).
ID_COLUMNS = (
    "flow_id",
    "source_ip",
    "destination_ip",
    "src_ip",
    "dst_ip",
    "source_file",
    "timestamp",
)

# Valeurs de label à ignorer (cellules vides ou texte parasite).
EMPTY_LABELS = {"", "nan", "none", "null"}


def standardize_name(name: str) -> str:
    """Transforme «  Destination Port » en « destination_port »."""
    text = name.strip().lower()
    text = re.sub(r"[\s\.\-/]+", "_", text)
    text = re.sub(r"_+", "_", text)
    return text.strip("_")


def find_column(columns, target: str) -> str | None:
    """Retourne le nom réel d'une colonne à partir de son nom normalisé.

    Utile avant nettoyage : «  Label » existe, « label » pas encore.
    """
    for column in columns:
        if standardize_name(column) == target:
            return column
    return None


def normalize_label(value) -> str | None:
    """Nettoie un libellé : ' benign ' -> 'BENIGN', 'DoS Hulk' -> 'DoS Hulk'."""
    if value is None:
        return None
    text = str(value).strip()
    if text.lower() in EMPTY_LABELS:
        return None
    return BENIGN if text.upper() == BENIGN else text


def to_binary(label) -> int | None:
    """Convertit un libellé en cible binaire : BENIGN -> 0, sinon 1."""
    normalized = normalize_label(label)
    if normalized is None:
        return None
    return 0 if normalized == BENIGN else 1


def is_attack(label) -> bool:
    """Vrai si le libellé désigne une attaque."""
    return to_binary(label) == 1


def is_numeric(dtype: str) -> bool:
    """Vrai si le type Spark est numérique (y compris decimal(p,s))."""
    return dtype in NUMERIC_TYPES or dtype.startswith("decimal")


def feature_columns(df) -> list[str]:
    """Colonnes numériques utilisables comme variables explicatives.

    On exclut le label (évidemment) et les identifiants (fuite de données).
    """
    excluded = {LABEL_COLUMN, TARGET_COLUMN, *ID_COLUMNS}
    return [name for name, dtype in df.dtypes if is_numeric(dtype) and name not in excluded]
