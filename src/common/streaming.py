"""Briques communes aux jobs Structured Streaming (Parties 4 et 5).

- read_orders  : source Kafka (topic orders) ;
- parse_orders : value (octets) -> colonnes typées avec from_json + ORDER_SCHEMA ;
- ProgressLogger : StreamingQueryListener qui journalise chaque micro-batch
  (débit, latence, watermark, lignes écartées par le watermark, offsets) ;
- publication des offsets traités dans un consumer group Kafka, pour que
  kafka-consumer-groups.sh --describe montre l'avancement (voir plus bas).
"""
from __future__ import annotations

import json
import threading
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from common.schemas import ORDER_SCHEMA
from common.spark_session import KAFKA_BOOTSTRAP

TOPIC = "orders"


def read_orders(spark: SparkSession, starting_offsets: str = "latest") -> DataFrame:
    """Table infinie des messages Kafka : key, value, topic, partition, offset, timestamp.

    startingOffsets n'est utilisé qu'au tout premier démarrage d'une requête : ensuite,
    la position est relue dans le checkpoint (dossier offsets/).
    """
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "true")
            .load())


def parse_orders(raw: DataFrame) -> DataFrame:
    """Décode value avec le schéma de la Partie 3 et garde les métadonnées Kafka."""
    return (raw.select(
                F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_ts"))
            .select("o.*", "kafka_partition", "kafka_offset", "kafka_ts"))


# -----------------------------------------------------------------------------
# Consumer groups
# -----------------------------------------------------------------------------
# La source Kafka de Spark n'utilise PAS les offsets commités dans Kafka : elle
# assigne elle-même les partitions et conserve sa position dans le checkpoint
# (c'est ce qui rend la reprise exactly-once). Les groupes "spark-kafka-source-*"
# visibles pendant l'exécution n'ont donc aucun offset commité.
# Pour la supervision, on recopie après chaque micro-batch l'offset de fin
# (lu dans la progression de la requête) dans un groupe nommé sbd-<requête> :
# kafka-consumer-groups.sh --describe affiche alors CURRENT-OFFSET et LAG.
class _OffsetPublisher:
    def __init__(self, bootstrap: str):
        self.bootstrap = bootstrap
        self.consumers = {}
        self.lock = threading.Lock()

    def publish(self, group: str, end_offsets: dict) -> None:
        from kafka import KafkaConsumer, TopicPartition
        from kafka.structs import OffsetAndMetadata
        with self.lock:
            consumer = self.consumers.get(group)
            if consumer is None:
                consumer = KafkaConsumer(bootstrap_servers=self.bootstrap, group_id=group,
                                         enable_auto_commit=False)
                self.consumers[group] = consumer
            offsets = {}
            for topic, parts in end_offsets.items():
                for part, off in parts.items():
                    try:
                        meta = OffsetAndMetadata(int(off), "spark-checkpoint", -1)
                    except TypeError:          # anciennes versions : (offset, metadata)
                        meta = OffsetAndMetadata(int(off), "spark-checkpoint")
                    offsets[TopicPartition(topic, int(part))] = meta
            consumer.commit(offsets)

    def close(self) -> None:
        for c in self.consumers.values():
            c.close()


class ProgressLogger(StreamingQueryListener):
    """Écrit une ligne JSON par micro-batch et par requête dans `path`."""

    def __init__(self, path: Path, publish_groups: bool = False):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.publisher = _OffsetPublisher(KAFKA_BOOTSTRAP) if publish_groups else None
        self.lock = threading.Lock()

    def _write(self, record: dict) -> None:
        with self.lock, self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

    def onQueryStarted(self, event):
        self._write({"event": "started", "name": event.name, "id": str(event.id),
                     "runId": str(event.runId), "ts": event.timestamp})

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        src = p["sources"][0] if p.get("sources") else {}
        state = p.get("stateOperators") or []
        record = {
            "event": "progress", "name": p.get("name"), "batchId": p["batchId"],
            "timestamp": p["timestamp"], "numInputRows": p["numInputRows"],
            "inputRowsPerSecond": p.get("inputRowsPerSecond"),
            "processedRowsPerSecond": p.get("processedRowsPerSecond"),
            "triggerExecutionMs": p.get("durationMs", {}).get("triggerExecution"),
            "watermark": p.get("eventTime", {}).get("watermark"),
            "eventTimeMax": p.get("eventTime", {}).get("max"),
            "stateRows": sum(s.get("numRowsTotal", 0) for s in state),
            "droppedByWatermark": sum(s.get("numRowsDroppedByWatermark", 0) for s in state),
            "startOffset": src.get("startOffset"), "endOffset": src.get("endOffset"),
            "latestOffset": src.get("latestOffset"),
        }
        self._write(record)
        if self.publisher and p["numInputRows"] and src.get("endOffset"):
            try:
                end = src["endOffset"]
                end = json.loads(end) if isinstance(end, str) else end
                self.publisher.publish(f"sbd-{p.get('name')}", end)
            except Exception as exc:  # la supervision ne doit jamais casser le pipeline
                self._write({"event": "publish_error", "name": p.get("name"), "error": repr(exc)})

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        self._write({"event": "terminated", "id": str(event.id), "runId": str(event.runId),
                     "exception": event.exception, "ts": time.time()})


def run_for(spark: SparkSession, seconds: int, poll: int = 5) -> None:
    """Laisse tourner toutes les requêtes `seconds` secondes, puis les arrête proprement."""
    deadline = time.time() + seconds
    while time.time() < deadline:
        for q in spark.streams.active:
            if q.exception():
                raise RuntimeError(f"requête {q.name} en échec : {q.exception()}")
        time.sleep(poll)
    for q in spark.streams.active:
        q.stop()
