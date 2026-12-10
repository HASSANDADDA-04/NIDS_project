"""Calcul des métriques de classification binaire.

Écrit à la main (plutôt qu'avec un évaluateur générique) pour rendre explicites
les faux positifs et les faux négatifs — c'est ce qui compte en cybersécurité.
"""

from pyspark.sql import DataFrame, functions as F

from src.common.schema import TARGET_COLUMN

PREDICTION_COLUMN = "prediction"


def binary_metrics(pred_df: DataFrame, label_col: str = TARGET_COLUMN) -> dict:
    """Retourne accuracy, précision, rappel, F1 et matrice de confusion."""
    tp = pred_df.filter((F.col(PREDICTION_COLUMN) == 1) & (F.col(label_col) == 1)).count()
    tn = pred_df.filter((F.col(PREDICTION_COLUMN) == 0) & (F.col(label_col) == 0)).count()
    fp = pred_df.filter((F.col(PREDICTION_COLUMN) == 1) & (F.col(label_col) == 0)).count()
    fn = pred_df.filter((F.col(PREDICTION_COLUMN) == 0) & (F.col(label_col) == 1)).count()

    total = tp + tn + fp + fn
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    accuracy = (tp + tn) / total if total else 0.0
    false_positive_rate = fp / (fp + tn) if (fp + tn) else 0.0

    return {
        "rows": total,
        "tp": tp,
        "tn": tn,
        "fp": fp,
        "fn": fn,
        "accuracy": round(accuracy, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "false_positive_rate": round(false_positive_rate, 4),
    }


def format_metrics(title: str, metrics: dict) -> str:
    """Petit rendu texte lisible pour les journaux d'exécution."""
    lines = [
        f"\n=== {title} ===",
        f"  lignes évaluées : {metrics['rows']}",
        f"  matrice de confusion : TP={metrics['tp']}  TN={metrics['tn']}  "
        f"FP={metrics['fp']}  FN={metrics['fn']}",
        f"  accuracy          : {metrics['accuracy']}",
        f"  précision (classe attaque) : {metrics['precision']}",
        f"  rappel    (classe attaque) : {metrics['recall']}",
        f"  F1                       : {metrics['f1']}",
        f"  taux de faux positifs    : {metrics['false_positive_rate']}",
    ]
    return "\n".join(lines)
