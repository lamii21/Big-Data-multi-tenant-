#!/usr/bin/env python3
"""Partie 4 — Structured Streaming depuis Kafka.

Cinq requêtes tournent en parallèle dans la même application, chacune avec sa
propre source Kafka et (pour celles qui écrivent dans le lac) son checkpoint :

  p4_console_raw   flux brut décodé      -> console, outputMode append      (4.3)
  p4_bronze_raw    messages Kafka bruts  -> lake/bronze/orders_raw/ (JSON)  (4.4)
  p4_city_status   comptage ville/statut -> console, outputMode complete    (4.5)
  p4_watermark     fenêtres de 5 min avec watermark de 10 min -> console, update (4.6)
  p4_late_probe    journal des événements en retard (foreachBatch, sans état)  (4.6)

Lancement (producteur démarré à côté) :
  docker compose exec jupyter python3 jobs/streaming/part4_streaming.py --duration 480
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import functions as F

from common.spark_session import get_spark, lake_path
from common.streaming import ProgressLogger, parse_orders, read_orders, run_for

LOGS = Path("/workspace/docs/logs")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=480, help="durée d'exécution (s)")
    ap.add_argument("--trigger", default="10 seconds", help="intervalle des micro-batches")
    ap.add_argument("--starting-offsets", default="latest")
    args = ap.parse_args()

    spark = get_spark("part4-structured-streaming", spark__sql__shuffle__partitions="4")
    spark.sparkContext.setLogLevel("WARN")
    progress_log = LOGS / "12_part4_progress.jsonl"
    late_log = LOGS / "12_part4_late_events.jsonl"
    for p in (progress_log, late_log):
        p.unlink(missing_ok=True)
    spark.streams.addListener(ProgressLogger(progress_log))

    raw = read_orders(spark, args.starting_offsets)          # table infinie (source)
    orders = parse_orders(raw)                                # transformation

    # 4.3 — flux brut décodé, mode append : chaque ligne n'est émise qu'une fois
    q_raw = (orders.select("order_id", "city", "status", "amount_mad", "courier_id",
                           "event_time", "kafka_partition", "kafka_offset")
             .writeStream.queryName("p4_console_raw").format("console")
             .outputMode("append").option("truncate", "false").option("numRows", 8)
             .trigger(processingTime=args.trigger).start())

    # 4.4 — couche Bronze : message Kafka tel quel (value = JSON brut) + métadonnées
    q_bronze = (raw.select(F.col("key").cast("string").alias("key"),
                           F.col("value").cast("string").alias("value"),
                           "topic", "partition", "offset", "timestamp")
                .writeStream.queryName("p4_bronze_raw").format("json")
                .option("path", lake_path("bronze", "orders_raw"))
                .option("checkpointLocation", lake_path("checkpoints", "p4_bronze_orders_raw"))
                .outputMode("append").trigger(processingTime="30 seconds").start())

    # 4.5 — agrégat sans watermark : état complet réémis à chaque micro-batch
    q_city = (orders.groupBy("city", "status").count().orderBy("city", "status")
              .writeStream.queryName("p4_city_status").format("console")
              .outputMode("complete").option("truncate", "false").option("numRows", 40)
              .trigger(processingTime=args.trigger).start())

    # 4.6 — watermark de 10 minutes sur event_time
    q_wm = (orders.withWatermark("event_time", "10 minutes")
            .groupBy(F.window("event_time", "5 minutes").alias("w"))
            .agg(F.count("*").alias("events"),
                 F.sum(F.when(F.col("order_id").startswith("ORD-LATE"), 1).otherwise(0))
                  .alias("late_test_events"))
            .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                    "events", "late_test_events")
            .writeStream.queryName("p4_watermark").format("console")
            .outputMode("update").option("truncate", "false").option("numRows", 20)
            .trigger(processingTime=args.trigger).start())

    # 4.6 (preuve) — événements dont le retard d'arrivée dépasse 5 minutes, comparés
    # au watermark courant de p4_watermark (lu dans sa dernière progression)
    def probe(batch_df, batch_id):
        late = (batch_df.withColumn("delay_s", F.col("kafka_ts").cast("long") - F.col("event_time").cast("long"))
                .filter("delay_s > 300")
                .select("order_id", "status", "city", "event_time", "kafka_ts", "delay_s",
                        "kafka_partition", "kafka_offset").collect())
        if not late:
            return
        lp = q_wm.lastProgress or {}
        wm = (lp.get("eventTime") or {}).get("watermark")
        with late_log.open("a", encoding="utf-8") as f:
            for r in late:
                rec = r.asDict()
                rec["event_time"] = rec["event_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
                rec["kafka_ts"] = rec["kafka_ts"].strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                rec.update(probe_batch=batch_id, watermark_p4_watermark=wm,
                           watermark_batch=lp.get("batchId"),
                           before_watermark=(wm is not None and rec["event_time"] < wm[:19] + "Z"))
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")

    q_probe = (orders.writeStream.queryName("p4_late_probe").foreachBatch(probe)
               .trigger(processingTime=args.trigger).start())

    print(f"[part4] application {spark.sparkContext.applicationId} — "
          f"{len(spark.streams.active)} requêtes actives, durée {args.duration}s", flush=True)
    run_for(spark, args.duration)
    summary = {q.name: q.lastProgress and q.lastProgress["batchId"] for q in
               (q_raw, q_bronze, q_city, q_wm, q_probe)}
    print("[part4] dernier batchId par requête : " + json.dumps(summary), flush=True)
    time.sleep(2)
    spark.stop()


if __name__ == "__main__":
    main()
