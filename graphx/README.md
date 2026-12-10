# GraphX — extension conditionnelle (étape 11)

Ce dossier est volontairement **vide de code** pour l'instant : l'analyse de
graphes n'est réalisable que si le dataset réellement téléchargé contient des
adresses IP source et destination.

## À faire seulement si les IP existent

1. `python tools/inventory.py` puis lire `reports/inventory.md` :
   vérifier la colonne `has_source_ip` / `has_destination_ip`.
2. Si les IP sont absentes des CSV « MachineLearning » : chercher les fichiers
   de flux étiquetés (qui conservent `Source IP` / `Destination IP`) sur la page
   officielle du dataset, **sans jamais fabriquer d'adresses**.
3. Construire un petit module Scala séparé (Spark 4.2.0 → Scala 2.13) :

```scala
// build.sbt (à adapter à la version de Spark installée)
scalaVersion := "2.13.18"
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "4.2.0" % "provided",
  "org.apache.spark" %% "spark-graphx" % "4.2.0"
)
```

4. Modèle de graphe : sommet = hôte/IP, arête orientée = communication
   (`src -> dst`) pondérée par le nombre de flux.
5. Algorithmes : degrés entrants/sortants, PageRank, composantes connexes.
6. Interprétation prudente : un degré élevé n'est **pas** une preuve d'attaque.

## Si les IP sont indisponibles

Rédiger une justification technique dans le rapport final (limite du dataset)
et proposer une démonstration limitée : par exemple un graphe
`port source -> port destination` ou `protocole -> port`, en indiquant
explicitement que ce n'est pas une analyse d'hôtes.
