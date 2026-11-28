#!/usr/bin/env python3
"""Partie 5 — Pipeline de production Spark–Kafka (Silver Parquet, Gold Delta Lake).

Quatre requêtes, chacune avec sa source Kafka et son checkpoint dans lake/checkpoints/ :

  p5_silver          dédoublonnage (watermark) + jointure stream-static + distance_band
                     -> lake/silver/orders_clean/ (Parquet, partitionné par city et date)
  p5_gold_tumbling   fenêtre tumbling 10 min par ville : commandes et CA
                     -> lake/gold/kpi_city_10min/ (Delta, MERGE dans foreachBatch)
  p5_gold_sliding    fenêtre sliding 10 min / 5 min par ville : taux d'annulation
                     -> lake/gold/cancel_rate_city_sliding/ (Delta, MERGE)
  p5_gold_sessions   session_window (inactivité 5 min) par livreur : durée de session
                     -> lake/gold/courier_sessions/ (Delta, sink streaming natif, append)

Le watermark vaut 20 minutes : le producteur retarde au plus 15 min un événement
(+ 30 s pour un doublon de retardataire). Avec cette marge, aucun événement n'est
écarté comme "trop tardif", ce qui rend le comptage de contrôle exact (voir
part5_verify.py). La Partie 4 montre, elle, l'effet d'un watermark de 10 min.

Lancement :
  docker compose exec jupyter python3 jobs/streaming/part5_pipeline.py --duration 900 --run 1
Relancer la même commande (--run 2) reprend depuis les checkpoints.
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common.schemas import RESTAURANT_SCHEMA, RESTAURANTS_PATH
from common.spark_session import get_spark, lake_path
from common.streaming import ProgressLogger, parse_orders, read_orders, run_for

LOGS = Path("/workspace/docs/logs")
WATERMARK = "20 minutes"
SILVER = lake_path("silver", "orders_clean")
GOLD_TUMBLING = lake_path("gold", "kpi_city_10min")
GOLD_SLIDING = lake_path("gold", "cancel_rate_city_sliding")
GOLD_SESSIONS = lake_path("gold", "courier_sessions")


def ckpt(name: str) -> str:
    return lake_path("checkpoints", name)


def distance_band(col):
    return (F.when(col < 2, "court").when(col <= 5, "moyen").when(col > 5, "long"))


def merge_into(spark, path: str, keys: list[str]):
    """foreachBatch : upsert du micro-batch (mode update) dans une table Delta.

    Le mode update émet la valeur COMPLÈTE et à jour de chaque fenêtre modifiée :
    rejouer un micro-batch après une panne réécrit les mêmes valeurs (MERGE idempotent).
    """
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)

    def _merge(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df = batch_df.withColumn("updated_batch", F.lit(batch_id))
        if not DeltaTable.isDeltaTable(spark, path):
            batch_df.write.format("delta").mode("overwrite").save(path)
            return
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(batch_df.alias("s"), cond)
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    return _merge


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=int, default=900)
    ap.add_argument("--run", type=int, default=1, help="numéro d'exécution (journalisation)")
    ap.add_argument("--trigger", default="30 seconds")
    ap.add_argument("--starting-offsets", default="latest",
                    help="utilisé seulement au premier démarrage (sinon : checkpoint)")
    args = ap.parse_args()

    spark = get_spark("part5-pipeline", spark__sql__shuffle__partitions="4")
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger(LOGS / f"13_part5_progress_run{args.run}.jsonl",
                                             publish_groups=True))

    restaurants = F.broadcast(
        spark.read.schema(RESTAURANT_SCHEMA).json(RESTAURANTS_PATH)
        .select("restaurant_id", F.col("name").alias("restaurant_name"), "category"))

    def clean_stream():
        """Kafka -> colonnes typées -> watermark -> doublons (order_id, status) supprimés."""
        return (parse_orders(read_orders(spark, args.starting_offsets))
                .withWatermark("event_time", WATERMARK)
                .dropDuplicatesWithinWatermark(["order_id", "status"]))

    # 1-3 — Silver : nettoyé, enrichi (jointure stream-static), partitionné city/date
    silver = (clean_stream()
              .join(restaurants, "restaurant_id", "left")
              .withColumn("distance_band", distance_band(F.col("distance_km")))
              .withColumn("date", F.to_date("event_time")))
    q_silver = (silver.writeStream.queryName("p5_silver").format("parquet")
                .option("path", SILVER).option("checkpointLocation", ckpt("p5_silver"))
                .partitionBy("city", "date").outputMode("append")
                .trigger(processingTime=args.trigger).start())

    # 4a — tumbling 10 min : commandes créées, commandes livrées, CA livré
    tumbling = (clean_stream()
                .groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
                .agg(F.sum((F.col("status") == "CREATED").cast("int")).alias("orders_created"),
                     F.sum((F.col("status") == "DELIVERED").cast("int")).alias("orders_delivered"),
                     F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                   .otherwise(0.0)), 2).alias("revenue_mad"))
                .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                        "city", "orders_created", "orders_delivered", "revenue_mad"))
    q_tumbling = (tumbling.writeStream.queryName("p5_gold_tumbling").outputMode("update")
                  .foreachBatch(merge_into(spark, GOLD_TUMBLING, ["window_start", "city"]))
                  .option("checkpointLocation", ckpt("p5_gold_tumbling"))
                  .trigger(processingTime=args.trigger).start())

    # 4b — sliding 10 min glissant toutes les 5 min : taux d'annulation
    sliding = (clean_stream()
               .groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
               .agg(F.sum((F.col("status") == "CREATED").cast("int")).alias("created"),
                    F.sum((F.col("status") == "CANCELLED").cast("int")).alias("cancelled"))
               .select(F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                       "city", "created", "cancelled",
                       F.round(F.col("cancelled") / F.greatest(F.col("created"), F.lit(1)), 4)
                       .alias("cancel_rate")))
    q_sliding = (sliding.writeStream.queryName("p5_gold_sliding").outputMode("update")
                 .foreachBatch(merge_into(spark, GOLD_SLIDING, ["window_start", "city"]))
                 .option("checkpointLocation", ckpt("p5_gold_sliding"))
                 .trigger(processingTime=args.trigger).start())

    # 4c — session_window par livreur (inactivité 5 min) : durée de la session de travail
    sessions = (clean_stream()
                .groupBy(F.session_window("event_time", "5 minutes").alias("s"), "courier_id", "city")
                .agg(F.count("*").alias("events"),
                     F.approx_count_distinct("order_id").alias("orders"),
                     F.min("event_time").alias("first_event"), F.max("event_time").alias("last_event"))
                .select(F.col("s.start").alias("session_start"), F.col("s.end").alias("session_end"),
                        "courier_id", "city", "events", "orders", "first_event", "last_event",
                        F.round((F.col("last_event").cast("long") - F.col("first_event").cast("long")) / 60, 1)
                        .alias("active_minutes")))
    q_sessions = (sessions.writeStream.queryName("p5_gold_sessions").format("delta")
                  .outputMode("append").option("path", GOLD_SESSIONS)
                  .option("checkpointLocation", ckpt("p5_gold_sessions"))
                  .trigger(processingTime=args.trigger).start())

    print(f"[part5] run {args.run} application {spark.sparkContext.applicationId} — "
          f"{len(spark.streams.active)} requêtes, durée {args.duration}s", flush=True)
    run_for(spark, args.duration)
    last = {q.name: (q.lastProgress or {}).get("batchId") for q in
            (q_silver, q_tumbling, q_sliding, q_sessions)}
    print(f"[part5] run {args.run} arrêté — dernier batchId : {json.dumps(last)}", flush=True)
    time.sleep(2)
    spark.stop()


if __name__ == "__main__":
    main()
