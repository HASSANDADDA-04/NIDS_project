# Consignes de travail avec l'agent IA

- Ne jamais inventer de colonnes, de fichiers, de résultats ou de métriques : inspecter les données réellement présentes.
- Avancer par petite modification, une étape à la fois, et expliquer chaque fichier créé ou modifié.
- Ne pas écraser `data/raw/` : c'est la copie immuable du dataset.
- Ne pas passer à l'étape suivante sans résultats, limites et checklist de validation.
- Secrets uniquement dans `.env` (non versionné) ; `.env.example` sans secret.
- Séparer train / validation / test avant tout apprentissage.
- Signaler toute adaptation liée aux versions installées (Spark 4.2.0, Java 21, Python 3.x).
