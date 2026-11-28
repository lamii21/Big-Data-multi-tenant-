# Plateforme Big Data pour un SaaS multi-tenant

Projet **Écosystème Big Data 2** (EMSI, 5e année, 2026-2027). Il s'agit d'analyser des
événements de commandes avec Apache Spark, Kafka, Delta Lake, GraphX et GraphFrames, sur un lac
de données MinIO organisé en couches Bronze, Silver et Gold.

| Jalon | Contenu | État |
|---|---|---|
| Jalon 1 | Partie 1 (cluster), Partie 2 (RDD), Partie 3 (Spark SQL et DataFrames) | ✅ livré |
| Jalon 2 | Partie 4 (Structured Streaming), Partie 5 (pipeline Spark–Kafka et Delta), Partie 6 (GraphX et GraphFrames) | ✅ livré |

Rapports (PDF et source LaTeX dans [`docs/rapport/`](docs/rapport/)) :
- [`rapport_final.pdf`](docs/rapport/rapport_final.pdf) : les six parties (rendu du Jalon 2) ;
- [`rapport_jalon1.pdf`](docs/rapport/rapport_jalon1.pdf) : version détaillée des Parties 1 à 3.

## Architecture

```
producer.py ──> Kafka (topic orders, 3 partitions) ──> Spark 3.5 (1 master + 2 workers) ──> MinIO s3a://lake
                                                         │                                  ├── bronze/
              JupyterLab (driver PySpark) ───────────────┘                                  ├── silver/
              Spark History Server (event logs)                                             ├── gold/
                                                                                            └── checkpoints/
```

## Versions

| Composant | Version |
|---|---|
| Apache Spark | 3.5.9 (image `apache/spark:3.5.9-scala2.12-java17-python3-ubuntu`) |
| Scala / Java / Python | 2.12.18 / 17 / 3.10 |
| Apache Kafka | 3.9.1, mode KRaft (`apache/kafka:3.9.1`) |
| MinIO | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z`, fork communautaire (l'image officielle exige désormais une authentification) |
| Delta Lake | 3.3.2 (`delta-spark_2.12`) |
| GraphFrames | 0.8.3-spark3.5-s_2.12 |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.9` et `kafka-clients` 3.4.1 |
| S3A | `hadoop-aws` 3.3.4 et `aws-java-sdk-bundle` 1.12.262 |
| sbt (GraphX en Scala) | `sbtscala/scala-sbt:eclipse-temurin-17.0.15_6_1.11.3_2.12.20` (profil `tools`) |
| Bibliothèques Python | numpy 1.26.4, pandas 2.2.3, pyarrow 16.1.0, jupyterlab 4.4.10, kafka-python 2.2.21 |

Les JARs sont intégrés à l'image (voir [`docker/spark/Dockerfile`](docker/spark/Dockerfile)).
Le driver, dans le conteneur Jupyter, et les executors utilisent la même image, ce qui garantit
la même version de Python des deux côtés.

## Prérequis

- Docker Desktop, avec Docker Compose v2.
- Environ 12 Gio de RAM libres : chaque worker dispose de 4 cœurs et 5 Gio.
- Ports libres : 7077, 8080, 8181, 8182, 18080, 9000, 9001, 9094, 8888 et 4040 à 4042.

## Démarrage

```bash
cp .env.example .env                 # identifiants de développement (.env n'est pas versionné)
docker compose build                 # construit l'image Spark avec les JARs
docker compose up -d                 # Kafka, MinIO, Spark master + 2 workers, History Server, Jupyter
docker compose ps                    # kafka-init et minio-init doivent être "Exited (0)"
```

Au premier démarrage, deux conteneurs d'initialisation préparent l'environnement :
- `kafka-init` crée le topic `orders` avec 3 partitions ;
- `minio-init` crée le bucket `lake` avec les préfixes `bronze/`, `silver/`, `gold/` et `checkpoints/`.

| Interface | URL |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Workers | http://localhost:8181 et http://localhost:8182 |
| Spark History Server | http://localhost:18080 |
| Spark UI de l'application en cours | http://localhost:4040 |
| Console MinIO | http://localhost:9001 (identifiants définis dans `.env`) |
| JupyterLab | http://localhost:8888 (jeton `JUPYTER_TOKEN` défini dans `.env`) |

Pour vérifier la Partie 1 :

```bash
docker compose exec jupyter python3 jobs/part1_cluster_check.py   # version, master, defaultParallelism, workers, S3A
bash scripts/check_part1.sh                                        # topic, bucket, workers, interfaces
```

## Données

> `producer.py` et `restaurants.json` sont des **reconstitutions** écrites d'après le cahier des
> charges, car les fichiers fournis par l'enseignant ne nous ont pas été transmis. Le détail est
> dans [`data/README.md`](data/README.md).

```bash
# Historique de 50 000 commandes (Parties 2 et 3) -> data/generated/orders_history.jsonl
docker compose exec jupyter python3 data/producer.py --mode file --n 50000

# Validation indépendante (schéma, référentiel, transitions, retards, doublons)
docker compose exec jupyter python3 scripts/validate_generated_data.py \
    --restaurants data/restaurants.json \
    --events data/generated/orders_history.jsonl --expected-orders 50000 --complete

# Copie dans la couche Bronze
docker exec -i sbd-minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null \
  && mc pipe local/lake/bronze/history/orders_history.jsonl' < data/generated/orders_history.jsonl

# Flux temps réel (Parties 4 et 5) : 20 événements/s dans le topic orders
docker compose exec jupyter python3 data/producer.py --mode kafka --rate 20
```

Avec la graine par défaut (`--seed 42`), la génération est déterministe : 150 281 événements,
de SHA-256 `57142d2d…`.

## Exécution des notebooks

Les notebooks peuvent s'ouvrir dans JupyterLab, ou s'exécuter sans interface :

```bash
docker compose exec -w /workspace/notebooks jupyter \
    jupyter nbconvert --to notebook --execute --inplace 02_rdd.ipynb
docker compose exec -w /workspace/notebooks jupyter \
    jupyter nbconvert --to notebook --execute --inplace 03_dataframe.ipynb
```

| Notebook | Contenu |
|---|---|
| [`02_rdd.ipynb`](notebooks/02_rdd.ipynb) | `textFile` et `json.loads`, filtre `DELIVERED`, dédoublonnage, CA par ville (`reduceByKey`), panier moyen (`aggregateByKey`), top 5 (`takeOrdered`), lineage |
| [`03_dataframe.ipynb`](notebooks/03_dataframe.ipynb) | schéma `StructType`, DataFrame et SQL, jointure (`explain(True)`), UDF comparée à `when/otherwise`, Silver Parquet partitionné par `city`, benchmark RDD / DataFrame |

Le notebook 03 attend la Partie 2 : il compare ses résultats à ceux de la Partie 2, stockés dans `docs/logs/09_part2_results.json`.

## Jalon 2 : streaming (Parties 4 et 5)

Les jobs de streaming sont des scripts PySpark lancés dans le conteneur Jupyter (driver en mode
client). Chaque requête qui écrit dans le lac a son propre checkpoint sous `s3a://lake/checkpoints/`.

```bash
# 1. Producteur : 20 événements/s ; --time-scale 10 accélère le cycle de vie des commandes
#    (préparation, livraison, sessions de livreurs) mais PAS les retards (1 à 15 min réels)
docker compose exec -d jupyter sh -c 'python3 data/producer.py --mode kafka --rate 20 --time-scale 10 > docs/logs/12_producer_kafka.log 2>&1'

# 2. Partie 4 : 5 requêtes (console append, Bronze JSON, complete ville/statut, watermark 10 min)
docker compose exec jupyter python3 jobs/streaming/part4_streaming.py --duration 480
docker compose exec jupyter python3 scripts/send_late_event.py --minutes 15   # pendant l'exécution

# 3. Partie 5 : Silver Parquet + Gold Delta ; arrêt, 2 min d'attente, reprise sur checkpoint
docker compose exec jupyter python3 jobs/streaming/part5_pipeline.py --duration 600 --run 1
docker compose exec jupyter python3 jobs/streaming/part5_verify.py --stage after_run1
docker exec sbd-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group sbd-p5_silver
docker compose exec jupyter python3 jobs/streaming/part5_pipeline.py --duration 1500 --run 2
docker compose exec jupyter pkill -INT -f data/producer.py    # avant la fin du run 2, pour vider le flux
docker compose exec jupyter python3 jobs/streaming/part5_verify.py --stage final
```

| Script | Contenu |
|---|---|
| [`part4_streaming.py`](jobs/streaming/part4_streaming.py) | `readStream` Kafka, `from_json`, sinks console (append, complete, update), Bronze JSON, watermark 10 min, sonde des retardataires |
| [`part5_pipeline.py`](jobs/streaming/part5_pipeline.py) | `dropDuplicatesWithinWatermark`, jointure stream-static, Silver partitionné `city/date`, fenêtres tumbling, sliding et session, Gold Delta (`MERGE` et sink natif) |
| [`part5_verify.py`](jobs/streaming/part5_verify.py) | relecture batch de Kafka sur la plage d'offsets du checkpoint, contrôle sans perte ni doublon, `DESCRIBE HISTORY`, time travel |
| [`src/common/streaming.py`](src/common/streaming.py) | lecture Kafka, `StreamingQueryListener` (métriques par micro-batch, publication des offsets dans les groupes `sbd-*`) |

## Jalon 2 : graphes (Partie 6)

```bash
python3 data/graph/generate_graph.py                       # -> data/generated/graph/ (déterministe, --seed 2026)
docker compose exec -w /workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 06_graphframes.ipynb
docker compose --profile tools run --rm sbt sbt -batch package   # compile le code GraphX (Scala 2.12)
docker compose exec jupyter /opt/spark/bin/spark-submit --class GraphAnalysis \
    graph/graphx-scala/target/scala-2.12/graphx-analysis_2.12-1.0.0.jar
docker compose exec -w /workspace/notebooks jupyter jupyter nbconvert --to notebook --execute --inplace 06b_graphx_vs_graphframes.ipynb
```

- **GraphFrames** : `graphframes-0.8.3-spark3.5-s_2.12`, intégré à l'image (JAR dans `$SPARK_HOME/jars`,
  module Python extrait du JAR), donc pas de `--packages` au lancement.
- **GraphX** : projet sbt dans [`graph/graphx-scala/`](graph/graphx-scala/), Scala 2.12.18,
  dépendances Spark 3.5.9 en `provided`.

| Élément | Contenu |
|---|---|
| [`data/graph/generate_graph.py`](data/graph/generate_graph.py) | 4 tenants, sommets `user`/`role`/`resource`, arêtes `HAS_ROLE`/`CAN_ACCESS`/`ACCESSED`, identifiants `T01:U:0007`, anomalies injectées et listées |
| [`06_graphframes.ipynb`](notebooks/06_graphframes.ipynb) | `VertexId` Long, export Parquet, contrôle inter-tenant, motifs `find()`, degrés, règles d'anomalie et leur précision, exports par tenant, visualisation |
| [`GraphAnalysis.scala`](graph/graphx-scala/src/main/scala/GraphAnalysis.scala) | `Graph(verticesRDD, edgesRDD)` par tenant : `degrees`, `connectedComponents`, `pageRank` |
| [`06b_graphx_vs_graphframes.ipynb`](notebooks/06b_graphx_vs_graphframes.ipynb) | rapprochement des degrés sommet par sommet et des temps |

Sorties : `s3a://lake/silver/graph/` (sommets et arêtes) et `s3a://lake/gold/graph_analysis/`
(un sous-dossier `tenant_id=...` par client) ; métriques pour un tableau de bord dans
`docs/logs/14_part6_dashboard_metrics.json`.

## Organisation du dépôt

```
docker-compose.yml          services de la plateforme
docker/spark/               Dockerfile (cibles spark et jupyter) et requirements
conf/spark-defaults.conf    configuration Spark partagée (S3A/MinIO, Delta, event log)
src/common/                 fabrique de SparkSession (get_spark, lake_path)
jobs/                       scripts PySpark (Partie 1) et jobs de streaming (jobs/streaming/, Parties 4 et 5)
notebooks/                  notebooks exécutés des Parties 2, 3 et 6
data/                       générateurs (reconstitués), référentiel restaurants.json, générateur du graphe (data/graph/)
scripts/                    vérifications, validation des données, injection d'un événement en retard
graph/graphx-scala/         traitement GraphX en Scala (sbt)
docs/rapport/               rapport LaTeX et PDF
docs/captures/              captures Spark UI et MinIO
docs/logs/                  preuves d'exécution : sorties, métriques, plans, exports de Spark UI
```

## Arrêt

```bash
docker compose stop        # arrête les conteneurs et conserve les données (volumes)
```

`docker compose down -v` supprime aussi les volumes, donc le topic Kafka, le lac MinIO et les
event logs.
