# Plan d'exécution — de zéro à la démonstration

Checklist opérationnelle du projet NIDS. Chaque bloc se termine par un **critère de
passage** : tant qu'il n'est pas satisfait, on ne passe pas au suivant.

État de départ constaté : `data/raw/` vide, pas de `.env`, dépôt git non initialisé,
PostgreSQL 18 démarré.

---

## Bloc 0 — Sécuriser le dépôt (5 min)

```powershell
git init
git add .
git commit -m "chore: squelette du projet NIDS (structure + pipeline)"
```

**Passage** : `git status` propre, `data/raw` et `.env` absents du suivi.

---

## Bloc 1 — Télécharger le dataset (30–60 min, manuel)

Page officielle : <https://www.unb.ca/cic/datasets/ids-2017.html> → bouton
« Download this dataset » (<http://cicresearch.ca/CICDataset/CIC-IDS-2017/>).

Deux archives, deux usages — **télécharger les deux** :

| Archive | Contenu | Usage |
|---|---|---|
| `MachineLearningCSV.zip` | CSV prêts pour le ML (~8 fichiers, un par demi-journée, ~2,8 M de flux) | étapes 4 à 10 |
| `GeneratedLabelledFlows.zip` | flux étiquetés **avec** `Flow ID`, `Source IP`, `Destination IP`, `Timestamp` | GraphX (étape 11) |

Décompresser dans `data/raw/` (les sous-dossiers sont acceptés) :

```powershell
Expand-Archive -Path "$env:USERPROFILE\Downloads\MachineLearningCSV.zip" -DestinationPath "data\raw" -Force
# éventuellement : GeneratedLabelledFlows.zip -> data\raw\labelled\
```

⚠️ `data/raw/` est la copie **immuable** : on n'y écrit jamais après.

**Passage** : `Get-ChildItem data\raw -Recurse -Filter *.csv | Measure-Object` renvoie
au moins 1 fichier.

---

## Bloc 2 — Inventaire et gel du schéma (10 min)

```powershell
# aperçu rapide, sans compter les lignes
spark-submit tools/inventory.py --path data/raw --no-rows

# inventaire complet (taille, lignes, labels, présence des IP)
spark-submit tools/inventory.py --path data/raw
```

Résultats dans `reports/inventory.md` et `reports/inventory.json`.

**Passage** :
- la liste des labels correspond à ce que le guide décrit (BENIGN + familles d'attaques) ;
- la colonne `has_source_ip` / `has_destination_ip` est lue **réellement** ;
- décision écrite : *GraphX oui / non* (si les CSV ML n'ont pas d'IP → utiliser
  `labelled/`, sinon documenter la limite).

C'est ici qu'on fige la liste des variables — pas avant.

---

## Bloc 3 — PostgreSQL et `.env` (15 min, parallélisable avec le bloc 1)

```powershell
$psql = 'C:\Program Files\PostgreSQL\18\bin\psql.exe'

# 1) rôle applicatif + base dédiée
& $psql -U postgres -h localhost -c "CREATE ROLE nids_app LOGIN PASSWORD 'choisir_un_mot_de_passe';"
& $psql -U postgres -h localhost -c "CREATE DATABASE nids OWNER nids_app;"

# 2) configuration locale
Copy-Item .env.example .env
notepad .env      # renseigner PGPASSWORD

# 3) dépendances « client » (dans l'environnement conda activé)
pip install psycopg2-binary python-dotenv streamlit pandas pyarrow pytest

# 4) créer les tables puis tester
python -c "from src.database.alerts import init_db; init_db()"
python src/database/db.py
```

**Passage** : `python src/database/db.py` affiche « connexion PostgreSQL : OK » et
`\dt` montre `security_alerts` et `model_runs`.

---

## Bloc 4 — Nettoyage CSV → Parquet (10–20 min de calcul)

```powershell
spark-submit src/dataframe/clean.py --input data/raw
```

**Passage** : `reports/clean_report.json` existe ; `rows_after` est cohérent avec
`rows_before` ; les labels sont bien normalisés (`BENIGN` en majuscules) ;
`data/processed/flows/` contient des fichiers Parquet.

> Si le volume est trop lourd pour la machine, réduire d'abord à 2–3 fichiers en
> copiant une sélection dans un dossier temporaire, puis élargir.

---

## Bloc 5 — Analyses RDD et Spark SQL (5 min)

```powershell
spark-submit src/rdd/basic_rdd.py
spark-submit src/sql/queries.py
```

**Passage** : les compteurs RDD concordent avec l'agrégation DataFrame ; les requêtes
s'exécutent sur de vraies colonnes ; une requête ignorée doit être comprise et
justifiée (colonne réellement absente du dataset).

---

## Bloc 6 — Modèle MLlib (10–30 min)

```powershell
# premier essai rapide sur 10 % pour vérifier la chaîne
spark-submit src/ml/train.py --sample-fraction 0.1

# puis entraînement complet
spark-submit src/ml/train.py
spark-submit src/ml/evaluate.py
```

**Passage** : `reports/metrics.json` contient les métriques de validation **et** de
test ; le rappel de la classe attaque et le taux de faux positifs sont commentés ;
`models/nids_pipeline/` se recharge (`evaluate.py` le prouve).

> Sur données réelles, un rappel faible est fréquent (classes déséquilibrées) :
> c'est un résultat à expliquer, pas à masquer. Piste : `weightCol` dans MLlib.

---

## Bloc 7 — Streaming simulé + alertes + dashboard (10 min)

```powershell
# terminal 1 : consumer (traite les fichiers présents puis s'arrête)
spark-submit src/streaming/consumer.py --once --fresh

# terminal 2 : rejeu de 10 lots espacés de 5 s
spark-submit src/streaming/producer.py --rows-per-file 2000 --interval 5 --max-files 10

# terminal 3 : dashboard
streamlit run src/dashboard/app.py
```

**Passage** : les micro-lots apparaissent dans la console, `checkpoints/alerts_stream/`
se crée, les alertes sont visibles (PostgreSQL si `.env` correct, sinon Parquet dans
`data/stream_output/alerts/`), et le dashboard affiche ces alertes.

---

## Bloc 8 — Consolidation (fin de projet)

```powershell
pytest tests -q
```

| Reste à faire | Où |
|---|---|
| Tests de bout en bout + mesures de performance | étape 14 |
| Module GraphX (ou justification documentée) | `graphx/` |
| Rapport final + support 8–12 slides + scénario de démo | étape 15 |

**Passage final** : le parcours CSV → Parquet → modèle → alerte → dashboard est
rejouable en une prise, et chaque chiffre du rapport est reproductible.

---

## Ordre conseillé

1. Bloc 0 et Bloc 1 aujourd'hui (le téléchargement est le seul point manuel).
2. Bloc 3 pendant le téléchargement (base + `.env`).
3. Bloc 2 dès que les CSV sont là, puis validation du schéma.
4. Blocs 4 → 5 → 6 dans la même journée si la machine tient.
5. Bloc 7 puis Bloc 8.

## Pièges déjà rencontrés

- **Python driver ≠ worker** → fixer `PYSPARK_PYTHON` et `PYSPARK_DRIVER_PYTHON` sur
  un même chemin absolu.
- **`Infinity` dans les CSV** → géré par les options du lecteur ; ne pas caster
  brutalement en double.
- **GraphX sans IP** → ne jamais fabriquer d'adresses : utiliser `GeneratedLabelledFlows`
  ou documenter la limite.
- **Deux jobs Spark qui écrivent dans `data/processed`** → lancer les scripts un par un.
