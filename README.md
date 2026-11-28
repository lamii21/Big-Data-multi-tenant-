# Plateforme Big Data pour un SaaS multi-tenant

Projet **Écosystème Big Data 2** (EMSI, 5e année, 2026-2027). Il s'agit d'analyser des
événements de commandes avec Apache Spark, Kafka, Delta Lake, GraphX et GraphFrames, sur un lac
de données MinIO organisé en couches Bronze, Silver et Gold.

| Jalon | Contenu | État |
|---|---|---|
| Jalon 1 | Partie 1 (cluster), Partie 2 (RDD), Partie 3 (Spark SQL et DataFrames) | ✅ livré |
| Jalon 2 | Partie 4 (Structured Streaming), Partie 5 (pipeline Spark–Kafka et Delta), Partie 6 (GraphX et GraphFrames) | en cours |

Le rapport du Jalon 1 se trouve dans [`docs/rapport/rapport_jalon1.pdf`](docs/rapport/rapport_jalon1.pdf),
avec sa source LaTeX à côté.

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

## Organisation du dépôt

```
docker-compose.yml          services de la plateforme
docker/spark/               Dockerfile (cibles spark et jupyter) et requirements
conf/spark-defaults.conf    configuration Spark partagée (S3A/MinIO, Delta, event log)
src/common/                 fabrique de SparkSession (get_spark, lake_path)
jobs/                       scripts PySpark (Partie 1 ; streaming en Jalon 2)
notebooks/                  notebooks exécutés des Parties 2 et 3
data/                       générateurs (reconstitués) et référentiel restaurants.json
scripts/                    vérifications et validation des données
graph/graphx-scala/         traitement GraphX en Scala (Jalon 2)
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
