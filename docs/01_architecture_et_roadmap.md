# NIDS Spark — Architecture et feuille de route

> Synthèse opérationnelle du `Guide_Projet_NIDS_Prompts_Agent_IA.docx` (CIC-IDS2017 / Apache Spark).
> Ce document sert de référence commune : architecture cible, étapes, jalons, décisions à trancher.

---

## 1. Le projet en une page

**Objectif** — Construire un système distribué qui lit des flux réseau étiquetés (CIC-IDS2017), distingue le trafic **BENIGN** du trafic **ATTACK**, classe les familles d'attaques, rejoue les flux en quasi temps réel, persiste les alertes et les expose dans un tableau de bord.

**Périmètre en deux temps (règle structurante du guide)**

| | MVP — obligatoire | Extensions — après MVP fiable |
|---|---|---|
| Détection | Binaire BENIGN / ATTACK | Multi-classes (DoS, DDoS, PortScan, BruteForce, Bot, WebAttack…) |
| Traitement | Batch Spark (RDD + DataFrame + SQL + MLlib) | Structured Streaming (rejeu de fichiers) |
| Stockage | Parquet + PostgreSQL (alertes) | — |
| Visualisation | Dashboard Streamlit | — |
| Graphes | — | GraphX (Scala), **seulement si** IP src/dst disponibles |

**Contrainte forte** — le « streaming » est un **rejeu simulé** de données historiques (dépôt progressif de fichiers), jamais présenté comme une capture réseau live. GraphX est conditionné à la présence réelle des adresses IP : on n'en fabrique pas.

---

## 2. Architecture cible

### 2.1 Vue en couches

```
┌───────────────────────────────────────────────────────────────────────────────┐
│  SOURCE                    CIC-IDS2017  (CSV étiquetés, ~2,8 M de flux)       │
│                            data/raw/  →  copie immuable, jamais modifiée       │
└───────────────────────────────┬───────────────────────────────────────────────┘
                                │
┌───────────────────────────────▼───────────────────────────────────────────────┐
│  COUCHE 1 — INGESTION         PySpark DataFrameReader, schéma explicite        │
│                               lecture CSV (séparateur, header, encodage)       │
│                               validation : colonnes, types, comptages          │
└───────────────────────────────┬───────────────────────────────────────────────┘
                                │
┌───────────────────────────────▼───────────────────────────────────────────────┐
│  COUCHE 2 — QUALITÉ / NETTOYAGE   harmonisation des noms, cast numérique      │
│                               NaN / ±Inf / null / doublons / colonnes const.   │
│                               mapping Label → label_binaire (BENIGN/ATTACK)    │
└───────────────────────────────┬───────────────────────────────────────────────┘
                                │
                    ┌───────────▼────────────┐
                    │  data/processed/       │   Parquet partitionné (zone curated)
                    │  contrat de schéma     │   ← point unique de vérité
                    └───┬───────┬───────┬────┘
                        │       │       │
      ┌─────────────────▼─┐ ┌───▼─────┐ ┌▼──────────────────┐
      │ COUCHE 3 — RDD     │ │ COUCHE 4│ │ COUCHE 5 — MLlib  │
      │ pédagogique :      │ │ Spark   │ │ VectorAssembler → │
      │ map/filter/        │ │ SQL     │ │ LogisticRegression│
      │ flatMap/           │ │ agrégats│ │ (baseline) puis   │
      │ reduceByKey/       │ │ métier, │ │ RandomForest      │
      │ countByKey +       │ │ explain │ │ éval. test unique │
      │ agrégats par label │ │         │ │ models/nids_...   │
      └────────────────────┘ └────┬────┘ └───────┬───────────┘
                                  │              │
┌─────────────────────────────────▼──────────────▼──────────────────────────────┐
│  COUCHE 6 — STREAMING          producteur de rejeu (dépôt atomique de petits   │
│                                CSV) → data/stream_input/ → spark.readStream    │
│                                même prétraitement + modèle rechargé → alertes  │
│                                checkpointLocation persistant                   │
└───────────────────────────────┬───────────────────────────────────────────────┘
                                │
┌───────────────────────────────▼───────────────────────────────────────────────┐
│  COUCHE 7 — PERSISTANCE        Parquet  → volumes (flux, agrégats)            │
│                                PostgreSQL → security_alerts, model_runs        │
│                                écriture idempotente, déduplication, reprise    │
└───────────────────────────────┬───────────────────────────────────────────────┘
                                │
┌───────────────────────────────▼───────────────────────────────────────────────┐
│  COUCHE 8 — RESTITUTION        Streamlit : Vue d'ensemble · Trafic · Alertes   │
│                                · Performance modèle · Monitoring du rejeu      │
└───────────────────────────────────────────────────────────────────────────────┘

  HORS PIPELINE (module séparé) : GraphX Scala — sommets = hôtes/IP,
  arêtes = communications ; degrés, PageRank, composantes connexes.
```

### 2.2 Rôle des composants

| Composant | Techno | Rôle | Justification |
|---|---|---|---|
| Ingestion | PySpark DataFrameReader | Lire les CSV, imposer un schéma vérifié | Un schéma codé « au feeling » casse tout le pipeline |
| Nettoyage | PySpark DataFrame + UDF légères | Produire un dataset propre et reproductible | Colonnes bruitées, Inf, doublons, classes déséquilibrées |
| Zone curated | **Parquet** | Stocker les flux préparés et les agrégats | Colonnaire, compressé, scalable, lisible par Spark et Streamlit |
| Démonstration RDD | PySpark RDD | Prouver la maîtrise des RDD (exigence pédagogique) | À garder isolé et pédagogique, pas en production |
| Analyses | Spark SQL + vues temporaires | Statistiques métier, `explain()` d'un plan | Exigence du module, alimente le rapport |
| Modèle | MLlib Pipeline + `save()`/`load()` | Détecter le trafic malveillant | Pipeline = preprocessing + modèle réutilisable à l'identique en streaming |
| Streaming | Structured Streaming `readStream` | Simuler l'arrivée continue de flux | Fichiers déposés atomiquement, checkpoint géré |
| Base | **PostgreSQL 18** | Alertes, exécutions de modèle, statuts | Requêtable, indexable, consultable par le dashboard |
| Graphes | **Scala + GraphX** | Analyse relationnelle hôtes ↔ flux | GraphX n'a pas d'équivalent PySpark natif → module JVM distinct |
| Dashboard | Streamlit | Supervision type SOC | Rapide à produire, pure Python |

### 2.3 Décisions d'architecture déjà tranchées

1. **Séparation Parquet / PostgreSQL** : les volumes (2,8 M de flux) restent en Parquet ; PostgreSQL ne reçoit que les **alertes**, les **métriques de modèle** et les **agrégats** nécessaires au dashboard. On n'insère pas le dataset brut en base.
2. **Un seul contrat de schéma** dans `src/common/` : la même liste de features sert au batch et au streaming. C'est ce qui garantit que le modèle sauvegardé reste applicable en streaming.
3. **Split train/val/test sans fuite** : split **temporel** ou **par fichier/jour** privilégié au split aléatoire (des flux consécutifs sont quasi identiques). Le test n'est touché qu'une fois.
4. **GraphX = extension isolée** : module Scala compilé à part, versionné avec la version de Spark réellement installée (Scala 2.13).
5. **Aucun secret dans le dépôt** : `.env` non versionné + `.env.example`.

---

## 3. Arborescence du dépôt

```
NIDS_project/
├── data/
│   ├── raw/                  # CSV CIC-IDS2017 originaux (immuables, non commités)
│   ├── processed/            # Parquet nettoyés (zone curated)
│   ├── stream_input/         # fichiers déposés par le producteur de rejeu
│   └── stream_archive/       # fichiers déjà rejoués
├── models/                   # pipeline MLlib sauvegardé
├── checkpoints/              # checkpoints Structured Streaming
├── src/
│   ├── common/               # config, schémas, constantes de features, utilitaires
│   ├── ingestion/            # lecture CSV + validation
│   ├── rdd/                  # traitements RDD
│   ├── dataframe/            # transformations DataFrame
│   ├── sql/                  # requêtes Spark SQL
│   ├── ml/                   # entraînement, évaluation, prédiction
│   ├── streaming/            # producteur de rejeu + consumer
│   ├── database/             # connexion PostgreSQL, écriture des alertes
│   └── dashboard/            # application Streamlit
├── graphx/                   # module Scala séparé (extension)
├── tests/                    # tests unitaires / intégration
├── notebooks/                # exploration (facultatif)
├── reports/                  # métriques, graphiques, captures
├── docs/                     # ce document, cahier des charges, schéma SQL
├── tools/                    # scripts utilitaires (inventaire, smoke test)
├── .env.example
├── requirements.txt
└── README.md
```

---

## 4. Feuille de route — 15 étapes, 6 jalons

Chaque étape produit un livrable **et** un contrôle de validation. Aucune étape ne démarre sans la validation de la précédente.

### Phase 0 — Cadrage (semaine 1)

| # | Étape | Livrable | Validation |
|---|---|---|---|
| 1 | Cadrage, exigences, planning | Cahier des charges court, critères d'acceptation, répartition | MVP réalisable, exigences mesurables, streaming décrit comme simulé |
| 2 | Environnement et dépôt | Arborescence, `requirements.txt`, `README`, `.gitignore`, `.env.example` | Session Spark locale OK, dépendances sans conflit, aucun secret commité |
| 3 | Inventaire du dataset | Rapport d'inventaire CSV/Markdown, dictionnaire des colonnes | Chiffres issus des vrais fichiers, IP/localisation des colonnes vérifiées |

### Phase 1 — Socle batch (semaines 2–3)

| # | Étape | Livrable | Validation |
|---|---|---|---|
| 4 | EDA et qualité | Script/notebook EDA, graphiques, décisions de nettoyage | Chiffres réels, classes rares identifiées |
| 5 | Conception stockage | Schéma SQL versionné, script d'init PostgreSQL, couche d'accès | Tables créées et testées, secrets externalisés |
| 6 | Ingestion + nettoyage | Parquet dans `data/processed/`, logs avant/après | Pipeline de bout en bout, lignes avant/après expliquées |
| 7 | Traitements RDD | Script RDD autonome + agrégations | `map/filter/reduceByKey/countByKey` visibles, pas de `collect()` massif |
| 8 | DataFrames + Spark SQL | ≥ 5 requêtes documentées, `explain()` d'un plan | Colonnes réellement présentes, résultats reproductibles |

### Phase 2 — Modèle (semaine 4)

| # | Étape | Livrable | Validation |
|---|---|---|---|
| 9 | MLlib | Pipeline sauvegardé, métriques + matrice de confusion, script de prédiction | Aucune fuite du label, test séparé, rappel/faux positifs discutés, modèle rechargeable |

### Phase 3 — Temps réel et restitution (semaine 5)

| # | Étape | Livrable | Validation |
|---|---|---|---|
| 10 | Structured Streaming | Producteur de rejeu + consumer + checkpoint | Nouveaux fichiers détectés, checkpoint utilisé, preprocessing identique au batch |
| 12 | Backend alertes PostgreSQL | Module d'écriture, schéma final, tests d'intégration | Alertes consultables, insertions idempotentes, aucun score inventé |
| 13 | Dashboard Streamlit | Application + captures + commandes | Filtres fonctionnels, chiffres cohérents avec la base |

### Phase 4 — Consolidation (semaine 6)

| # | Étape | Livrable | Validation |
|---|---|---|---|
| 11 | GraphX (conditionnel) | Module Scala, dataset sommets/arêtes, résultats | IP issues d'une source vérifiée, conclusions prudentes |
| 14 | Tests, sécurité, perf | Rapport de tests, scénario bout en bout, mesures | Tests critiques passent, échecs rapportés honnêtement |
| 15 | Rapport et soutenance | Rapport final, support 8–12 slides, scénario de démo 5–8 min | Chaque résultat cité est reproductible |

> **Ordre recommandé** : 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8 → 9 → 10 → 12 → 13 → 14 → 11 (GraphX en dernier, s'il reste du temps) → 15.
> L'étape 11 peut être traitée n'importe quand après l'étape 3, mais elle ne doit jamais bloquer le MVP.

### Jalons de validation

- **J1 (fin S1)** — Environnement reproductible + inventaire dataset validé.
- **J2 (fin S3)** — Parquet propre + analyses RDD/SQL démontrables : le gros du « Big Data » est prouvé.
- **J3 (fin S4)** — Détecteur binaire évalué honnêtement, modèle sauvegardé.
- **J4 (fin S5)** — Chaîne complète : rejeu → détection → alerte PostgreSQL → dashboard.
- **J5 (fin S6)** — Tests, GraphX (ou justification), rapport et démo répétée.

---

## 5. Environnement réellement détecté sur ce poste

| Élément | État | Conséquence |
|---|---|---|
| Java | **JDK 21.0.12.1**, `JAVA_HOME` défini | Compatible Spark 4.x (Java 17+ requis) |
| Spark | **4.2.0** (`C:\spark\spark-4.2.0-bin-hadoop3`), Scala 2.13.18 | Version de référence du projet ; GraphX doit utiliser Scala 2.13 |
| Python | **3 interpréteurs** : 3.14 (`Programs\Python\Python314`, prioritaire), 3.13 (Store), 3.10 | Risque de divergence driver/worker → toujours fixer `PYSPARK_PYTHON` explicitement |
| PySpark | `pyspark` **absent** des interpréteurs ; fourni par `SPARK_HOME\python\lib` | Il faut ajouter `pyspark.zip` + `py4j-*.zip` au `PYTHONPATH`, ou installer `pyspark==4.2.0` dans un venv |
| Session locale | **validée** — `spark-submit --master local[2]` : Spark 4.2.0, job shuffle exécuté, `SMOKE_TEST=OK` | Le socle d'exécution fonctionne ; script `tools/smoke_test_spark.py` réutilisable comme test de non-régression |
| PostgreSQL | **18**, service `postgresql-x64-18` **démarré** | `psql` n'est pas dans le `PATH` → utiliser `C:\Program Files\PostgreSQL\18\bin\psql.exe` |
| Docker | 28.5.1 | Option de secours pour PostgreSQL si besoin |
| Scala / sbt | **absents** | À installer **uniquement** pour l'étape 11 (GraphX) |
| Git | présent | Dépôt à initialiser |
| CPU | 8 cœurs logiques | `local[4]`–`local[6]` raisonnable ; mémoire à surveiller |

**Commande de référence validée sur ce poste** (à figer dans le `README`) :

```powershell
$env:PYSPARK_PYTHON      = "python"
$env:PYTHONPATH          = "$env:SPARK_HOME\python\lib\pyspark.zip;$env:SPARK_HOME\python\lib\py4j-0.10.9.9-src.zip"
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master local[2] tools\smoke_test_spark.py
```

**Deux points à trancher à l'étape 2**
1. **Environnement Python** : créer un venv (`py -3.13 -m venv .venv`) puis tenter `pip install pyspark==4.2.0`. Si aucun wheel n'existe pour l'interpréteur choisi, conserver la solution **prouvée** ci-dessus (PySpark livré par `SPARK_HOME`) et se contenter du venv pour les libs « client » (`pandas`, `streamlit`, `psycopg2-binary`, `python-dotenv`). Dans les deux cas, `PYSPARK_PYTHON` doit pointer vers **un seul** interpréteur.
2. **PostgreSQL** : créer une base dédiée `nids` + un rôle applicatif (pas `postgres` en superutilisateur), identifiants dans `.env`.

---

## 6. Prochaines 48 heures — ordre d'exécution concret

1. **Étape 1 (cadrage)** : figer le MVP binaire, les 6 critères d'acceptation, le planning et la répartition en 4 rôles (voir §7).
2. **Étape 2 (socle)** : créer l'arborescence ci-dessus, `requirements.txt`, `.env.example`, `.gitignore`, `README.md`, `git init`.
3. **Étape 2 (validation)** : vérifier que `spark-submit` lance une session `local[2]` (script `tools/smoke_test_spark.py` déjà présent) et que PostgreSQL accepte une connexion applicative.
4. **Étape 3 (dataset)** : télécharger CIC-IDS2017 depuis la page officielle de l'UNB, écrire **un script d'inventaire reproductible** (taille, nb lignes, colonnes, valeurs de `Label`, présence réelle de `Source IP`/`Destination IP`/ports/protocole), produire le dictionnaire de données.
5. **Décision Go/No-Go GraphX** sur la base de l'inventaire : si aucune IP n'est disponible dans les CSV retenus, documenter la limite et proposer une alternative (autre release du dataset contenant les IP).

---

## 7. Répartition suggérée (équipe de 4)

| Membre | Responsabilité principale | Contribution partagée |
|---|---|---|
| 1 | Dataset, EDA, ingestion, nettoyage, RDD / DataFrames / SQL | Tests, documentation |
| 2 | MLlib : features, entraînement, évaluation, prédiction | Interprétation des résultats |
| 3 | Structured Streaming, PostgreSQL, alertes | Intégration bout en bout |
| 4 | GraphX (Scala) + dashboard Streamlit | Rapport, démonstration, intégration |

---

## 8. Risques et décisions à surveiller

| Risque | Mesure de maîtrise |
|---|---|
| IP absentes des CSV « MachineLearning » | Vérifier à l'étape 3 ; sinon GraphX devient une démonstration limitée documentée |
| Classes très déséquilibrées | Prioriser rappel, F1 et matrice de confusion ; jamais l'accuracy seule |
| Fuite de données | Exclure identifiants et colonnes suspectes des features ; split avant tout apprentissage |
| Streaming présenté comme du live | Le nommer explicitement « rejeu de données historiques » partout (code, dashboard, rapport) |
| Compatibilité GraphX | Module Scala séparé, aligné sur Spark 4.2.0 / Scala 2.13 ; installer sbt seulement à ce moment |
| Volume / mémoire | Commencer sur un sous-ensemble reproductible (1–2 fichiers), grossir ensuite ; jamais de `collect()` sur tout le dataset |
| Fichiers lus partiellement par Spark | Dépôt atomique : écrire en `.tmp` puis `move` — obligatoire à l'étape 10 |

---

## 9. Checklist de démarrage

- [ ] MVP binaire et extensions écrits et validés par l'équipe
- [ ] Arborescence créée et versionnée (`git init` + premier commit)
- [ ] `spark-submit` lance une session locale sans erreur
- [ ] Connexion PostgreSQL applicative testée (base `nids`, rôle dédié)
- [ ] CIC-IDS2017 téléchargé dans `data/raw/` (hors versionnement)
- [ ] Script d'inventaire exécuté, rapport produit
- [ ] Décision prise sur la source des IP (GraphX oui/non)
- [ ] `requirements.txt`, `.env.example`, `.gitignore` en place
