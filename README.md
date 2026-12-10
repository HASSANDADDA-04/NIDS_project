# NIDS Spark — Network Intrusion Detection System (CIC-IDS2017)

Projet académique Big Data : détection d'intrusions réseau avec **Apache Spark**
(RDD, DataFrames, Spark SQL, MLlib, Structured Streaming), **PostgreSQL** et
**Streamlit**.

> ⚠️ Deux points d'honnêteté, valables partout dans ce dépôt :
> 1. le streaming est un **rejeu simulé** de données historiques, jamais une capture live ;
> 2. GraphX n'est réalisable que si le dataset contient réellement des adresses IP
>    source/destination (`tools/inventory.py` le vérifie).

---

## Démarrage rapide (ordre d'exécution)

Toutes les commandes se lancent depuis la racine du dépôt.
`spark-submit` est utilisé ; si `pyspark` est déjà installé dans ton environnement
Conda, un simple `python <script>` fonctionne aussi.

```powershell
# 1. Inventaire du dataset brut (étape 3)
spark-submit tools/inventory.py --path data/raw

# 2. Nettoyage : CSV bruts -> Parquet préparé (étape 6)
spark-submit src/dataframe/clean.py --input data/raw --output data/processed/flows

# 3. Analyses RDD et Spark SQL (étapes 7 et 8)
spark-submit src/rdd/basic_rdd.py
spark-submit src/sql/queries.py

# 4. Entraînement + évaluation + sauvegarde du modèle (étape 9)
spark-submit src/ml/train.py
spark-submit src/ml/evaluate.py

# 5. Base PostgreSQL : créer les tables (étape 5/12)
python src/database/db.py          # teste la connexion
python -c "from src.database.alerts import init_db; init_db()"

# 6. Rejeu simulé + consumer streaming (étape 10)
spark-submit src/streaming/consumer.py --once --fresh   # traite les fichiers présents
spark-submit src/streaming/producer.py --rows-per-file 2000 --interval 5

# 7. Dashboard (étape 13)
streamlit run src/dashboard/app.py
```

Démonstration complète recommandée : lancer le **consumer** dans un terminal,
le **producer** dans un second, puis observer les alertes dans le **dashboard**.

---

## Arborescence

```
NIDS_project/
├── data/
│   ├── raw/              # CSV CIC-IDS2017 ORIGINAUX (immuables, non versionnés)
│   ├── processed/        # Parquet nettoyés (flows/)
│   ├── stream_input/     # fichiers déposés par le rejeu
│   ├── stream_archive/   # fichiers déjà rejoués
│   └── stream_output/    # alertes en Parquet si PostgreSQL est absent
├── models/               # pipeline MLlib sauvegardé (preprocessing + modèle)
├── checkpoints/          # checkpoint Structured Streaming
├── src/
│   ├── common/           # config.py, spark_session.py, schema.py
│   ├── ingestion/        # load_csv.py (lecture + aperçu)
│   ├── dataframe/        # clean.py (nettoyage -> Parquet)
│   ├── rdd/              # basic_rdd.py (map/filter/reduceByKey/countByKey)
│   ├── sql/              # queries.py (5 requêtes + explain)
│   ├── ml/               # train.py, evaluate.py, predict.py, metrics.py
│   ├── streaming/        # producer.py (rejeu), consumer.py (alertes)
│   ├── database/         # db.py, alerts.py, schema.sql
│   └── dashboard/        # app.py (Streamlit)
├── graphx/               # extension Scala conditionnelle (voir README)
├── tests/                # tests pytest (schéma + nettoyage)
├── tools/                # inventory.py, smoke_test_spark.py
├── reports/              # inventaire, métriques, rapports générés
└── docs/                 # architecture et feuille de route
```

---

## Rôle de chaque fichier

| Fichier | Rôle |
|---|---|
| `src/common/config.py` | chemins, ratios train/val/test, paramètres surchargeables par `.env` |
| `src/common/schema.py` | normalisation des noms, règle `BENIGN`/attaque, sélection des features |
| `src/common/spark_session.py` | une seule façon de créer la `SparkSession` |
| `src/ingestion/load_csv.py` | lecture CSV (en-tête, types inférés) + aperçu |
| `src/dataframe/clean.py` | nettoyage complet → Parquet + rapport `reports/clean_report.json` |
| `src/rdd/basic_rdd.py` | démonstration RDD + contrôle de cohérence avec les DataFrames |
| `src/sql/queries.py` | équilibre des classes, top attaques, ports, protocoles, `explain()` |
| `src/ml/train.py` | 2 modèles, sélection sur validation, **test évalué une seule fois** |
| `src/ml/evaluate.py` | recharge le modèle et recalcule les métriques |
| `src/ml/predict.py` | prédiction sur un CSV/Parquet quelconque |
| `src/streaming/producer.py` | découpe et dépose des fichiers (dépôt atomique) |
| `src/streaming/consumer.py` | `readStream` + modèle + alertes (PostgreSQL ou Parquet) |
| `src/database/schema.sql` | tables `security_alerts` et `model_runs` |
| `src/database/alerts.py` | insertion idempotente, sévérité, requêtes du dashboard |
| `src/dashboard/app.py` | 4 pages : vue d'ensemble, alertes, modèle, monitoring |
| `tools/inventory.py` | inventaire réel des CSV (taille, lignes, labels, présence des IP) |

---

## État d'avancement

| Étape du guide | Script | État |
|---|---|---|
| 3 — Inventaire dataset | `tools/inventory.py` | code prêt, à lancer sur le vrai dataset |
| 5 — Schéma PostgreSQL | `src/database/schema.sql` | SQL prêt, à exécuter |
| 6 — Ingestion + nettoyage | `src/dataframe/clean.py` | **validé** (CSV → Parquet, rapport avant/après) |
| 7 — RDD | `src/rdd/basic_rdd.py` | **validé** |
| 8 — DataFrames / SQL | `src/sql/queries.py` | **validé** (5 requêtes + `explain`) |
| 9 — MLlib | `src/ml/train.py`, `evaluate.py`, `predict.py` | **validé** (entraînement, métriques, save/load, prédiction) |
| 10 — Streaming | `src/streaming/producer.py`, `consumer.py` | **validé** (rejeu, checkpoint, sink Parquet) |
| 11 — GraphX | `graphx/` | non commencé (conditionnel aux IP) |
| 12 — Alertes PostgreSQL | `src/database/alerts.py` | code prêt, dépend d'une base accessible |
| 13 — Dashboard | `src/dashboard/app.py` | code prêt, à lancer avec `streamlit run` |

Les validations ont été faites sur un jeu **synthétique** : elles prouvent que la
mécanique fonctionne, pas la qualité du détecteur (les métriques obtenues sur des
données aléatoires n'ont aucun sens). Les vrais chiffres viendront de CIC-IDS2017.

---

## Configuration

```powershell
copy .env.example .env    # puis renseigner les identifiants PostgreSQL
```

| Variable | Rôle |
|---|---|
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | connexion PostgreSQL |
| `NIDS_SPARK_MASTER` | `local[4]` par défaut |
| `NIDS_STREAM_INTERVAL` | secondes entre deux dépôts de fichiers |

Le fichier `.env` n'est **jamais** versionné ; `.env.example` ne contient aucun secret.

---

## Tests

```powershell
pytest tests -q
```

Les tests construisent un petit jeu **synthétique en mémoire** (jamais écrit dans
`data/raw`) pour vérifier la normalisation des colonnes, la conversion des labels,
la suppression des `Inf`/doublons et la création de la cible binaire.

---

## Limites connues (à assumer dans le rapport)

1. **Découpage aléatoire** train/validation/test : des flux consécutifs se ressemblent.
   Un découpage temporel (par jour/fichier) est préférable et prévu à l'étape 9.
2. **Classes déséquilibrées** : l'accuracy seule ne prouve rien, le rappel et le taux
   de faux positifs sont les indicateurs regardés.
3. **Streaming simulé** : le producteur rejoue un Parquet historique, aucun paquet
   réseau n'est capturé.
4. **GraphX** : non implémenté tant que la présence réelle des IP n'est pas vérifiée.
5. **Schéma** : les colonnes ne sont pas codées en dur ; elles sont déduites des
   fichiers réels, puis figées après l'étape 3.

---

## Données de test synthétiques

Pour vérifier le pipeline avant de télécharger le dataset :

```powershell
python tools/make_sample_data.py --rows 2000
```

Le fichier produit (`data/sample/synthetic_demo.csv`) est **faux** : il sert
uniquement à tester le code (colonnes avec espaces, `Infinity`, doublons, labels
variés). Il ne doit jamais alimenter le rapport.

---

## Dépannage

**`UnsatisfiedLinkError: ... NativeIO$Windows.access0` au premier `read`**
Spark 4.2 embarque un client Hadoop 3.5.0 ; si `HADOOP_HOME` pointe vers un
winutils 3.2.0 (installé pour un ancien Spark 3.x), la bibliothèque native ne se
charge pas et toute lecture de fichier échoue — c'est un problème de poste, pas de
code. Deux issues : lancer les jobs depuis **ton environnement Conda Spark**
(recommandé, il est déjà opérationnel), ou installer un `winutils`/`hadoop.dll`
aligné sur le client Hadoop de ta version de Spark et pointer `HADOOP_HOME` dessus.

**`PYTHON_VERSION_MISMATCH] Python in worker has different version: 3.13 than that in driver: 3.14`**
Le driver et le worker Python ne sont pas le même interpréteur. Fixer **un chemin
absolu identique** pour les deux :

```powershell
$env:PYSPARK_PYTHON        = "C:\...\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
```

**`AccessDeniedException` sur un dossier de données**
Vérifier le chemin et qu'aucun autre job Spark n'écrit au même moment dans
`data/processed` (deux écritures Parquet simultanées se bloquent sous Windows).

**PostgreSQL** : `python src/database/db.py` affiche les variables manquantes et
teste la connexion réelle avant de lancer le consumer.

