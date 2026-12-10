"""Génère un PETIT CSV SYNTHÉTIQUE pour tester le pipeline sans le vrai dataset.

⚠️ Ces données sont FAUSSES. Elles servent uniquement à vérifier que le code
fonctionne (colonnes avec espaces, valeurs infinies, doublons, labels variés).
Elles ne doivent jamais être utilisées dans le rapport, ni présentées comme
des résultats CIC-IDS2017.

Sortie par défaut : data/sample/synthetic_demo.csv (hors data/raw).
"""

import argparse
import csv
import random
from pathlib import Path

HEADERS = [
    " Destination Port",
    " Flow Duration",
    " Total Fwd Packets",
    " Total Backward Packets",
    " Flow Bytes/s",
    " Flow Packets/s",
    " Min Packet Length",
    " Max Packet Length",
    " Source IP",
    " Destination IP",
    " Timestamp",
    " Label",
]

ATTACKS = ["DoS Hulk", "PortScan", "DDoS", "Bot", "FTP-Patator"]
PORTS = [80, 443, 22, 21, 8080, 53, 3389]


def build_row(index: int, rng: random.Random) -> list:
    """Construit une ligne plausible (mais inventée) de flux réseau."""
    is_attack = rng.random() < 0.25
    label = rng.choice(ATTACKS) if is_attack else "BENIGN"

    # Quelques défauts exprès pour tester le nettoyage.
    bytes_per_second = rng.uniform(10, 5000)
    if index % 400 == 0:
        bytes_per_second = "Infinity"

    return [
        rng.choice(PORTS),
        rng.randint(1, 5_000_000),
        rng.randint(1, 500),
        rng.randint(0, 500),
        round(bytes_per_second, 2) if isinstance(bytes_per_second, float) else bytes_per_second,
        round(rng.uniform(1, 2000), 2),
        rng.randint(0, 60),
        rng.randint(60, 1500),
        f"192.168.1.{rng.randint(1, 20)}",
        f"10.0.0.{rng.randint(1, 20)}",
        f"2017-07-0{rng.randint(1, 5)} {rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:00",
        label if index % 350 else "",  # label vide de temps en temps
    ]


def generate(target: Path, rows: int = 2000, seed: int = 42) -> Path:
    rng = random.Random(seed)
    target.parent.mkdir(parents=True, exist_ok=True)

    lines = [build_row(index, rng) for index in range(rows)]
    lines.append(list(lines[0]))  # doublon exact
    lines.append(list(lines[1]))  # doublon exact

    with target.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADERS)
        writer.writerows(lines)

    print(f"[ATTENTION] donnees SYNTHETIQUES ecrites : {target} ({len(lines)} lignes)")
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description="Génère un CSV synthétique de test")
    parser.add_argument("--out", default="data/sample/synthetic_demo.csv")
    parser.add_argument("--rows", type=int, default=2000)
    args = parser.parse_args()
    generate(Path(args.out), rows=args.rows)


if __name__ == "__main__":
    main()
