"""Accès PostgreSQL : chargement du .env et connexion.

psycopg2 est importé à l'intérieur des fonctions : ainsi le reste du pipeline
fonctionne même si le pilote n'est pas installé (le streaming basculera alors
sur une sortie Parquet).
"""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

REQUIRED_KEYS = ("PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD")


def load_env(env_file: Path | None = None) -> bool:
    """Charge le fichier .env dans l'environnement. Retourne True si trouvé."""
    path = env_file or PROJECT_ROOT / ".env"
    if not path.exists():
        return False

    try:
        from dotenv import load_dotenv

        load_dotenv(path)
        return True
    except ImportError:
        # Repli minimal sans dépendance : lecture clé=valeur.
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            os.environ.setdefault(key.strip(), value.strip())
        return True


def db_config() -> dict:
    """Paramètres de connexion lus dans l'environnement."""
    return {
        "host": os.getenv("PGHOST", "localhost"),
        "port": os.getenv("PGPORT", "5432"),
        "dbname": os.getenv("PGDATABASE", "nids"),
        "user": os.getenv("PGUSER", "nids_app"),
        "password": os.getenv("PGPASSWORD", ""),
    }


def missing_settings() -> list[str]:
    """Liste les variables de connexion absentes ou vides."""
    load_env()
    return [key for key in REQUIRED_KEYS if not os.getenv(key)]


def get_connection():
    """Ouvre une connexion PostgreSQL."""
    import psycopg2

    return psycopg2.connect(**db_config())


def database_available() -> bool:
    """Teste la connexion sans lever d'exception (utile pour les démonstrations)."""
    try:
        connection = get_connection()
        connection.close()
        return True
    except Exception:
        return False


if __name__ == "__main__":
    # Test manuel : python src/database/db.py
    missing = missing_settings()
    if missing:
        print("variables manquantes dans .env :", ", ".join(missing))
    if database_available():
        print("connexion PostgreSQL : OK")
    else:
        print("connexion PostgreSQL : ÉCHEC (voir .env et le service PostgreSQL)")
