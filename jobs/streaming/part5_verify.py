#!/usr/bin/env python3
"""Partie 5 — contrôles en batch du pipeline (exactly-once, Gold Delta, reprise).

  --stage after_run1 : état après le premier arrêt (offsets du checkpoint, comptages) ;
  --stage final      : contrôle complet après la reprise :
      * plage d'offsets consommée (checkpoint p5_silver : offset initial -> dernier commit) ;
      * relecture BATCH de Kafka sur exactement cette plage -> couples (order_id, status) attendus ;
      * comparaison avec Silver : ni perte, ni doublon ;
      * Gold tumbling recalculé depuis Silver = table Delta ;
      * DESCRIBE HISTORY et time travel sur la table Gold.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from common.schemas import ORDER_SCHEMA
from common.spark_session import KAFKA_BOOTSTRAP, get_spark, lake_path

LOGS = Path("/workspace/docs/logs")
SILVER = lake_path("silver", "orders_clean")
GOLD_TUMBLING = lake_path("gold", "kpi_city_10min")
GOLD_SLIDING = lake_path("gold", "cancel_rate_city_sliding")
GOLD_SESSIONS = lake_path("gold", "courier_sessions")


def read_json_tail(text: str) -> dict:
    """Dernière ligne JSON d'un fichier de checkpoint (format 'v1\\n{meta}\\n{offsets}')."""
    lines = [l for l in text.splitlines() if l.strip().startswith("{")]
    return json.loads(lines[-1])


def checkpoint_offsets(sc, name: str) -> dict:
    base = lake_path("checkpoints", name)
    files = dict(sc.wholeTextFiles(f"{base}/offsets").collect())
    commits = dict(sc.wholeTextFiles(f"{base}/commits").collect())
    initial = dict(sc.wholeTextFiles(f"{base}/sources/0").collect())
    ids = sorted(int(p.rsplit("/", 1)[1]) for p in files if p.rsplit("/", 1)[1].isdigit())
    committed = sorted(int(p.rsplit("/", 1)[1]) for p in commits if p.rsplit("/", 1)[1].isdigit())
    by_id = {int(p.rsplit("/", 1)[1]): read_json_tail(t) for p, t in files.items()
             if p.rsplit("/", 1)[1].isdigit()}
    init_text = next(iter(initial.values()))
    init = json.loads(init_text[init_text.index("{"):])
    last = committed[-1]
    return {"initial": init, "last_committed_batch": last, "last_offsets": by_id[last],
            "batches_in_offsets_log": len(ids), "batches_committed": len(committed)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["after_run1", "final"], required=True)
    args = ap.parse_args()
    spark = get_spark("part5-verify", cores_max=4)
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    out = {"stage": args.stage}

    ck = checkpoint_offsets(sc, "p5_silver")
    out["checkpoint_p5_silver"] = ck
    silver = spark.read.parquet(SILVER)
    n_silver = silver.count()
    n_keys = silver.select("order_id", "status").distinct().count()
    out["silver_rows"] = n_silver
    out["silver_distinct_order_status"] = n_keys
    out["silver_duplicates"] = n_silver - n_keys
    out["silver_partitions_city"] = sorted(r[0] for r in silver.select("city").distinct().collect())
    out["silver_offset_range"] = {str(r["kafka_partition"]): [r["lo"], r["hi"], r["n"]] for r in
                                  silver.groupBy("kafka_partition").agg(
                                      F.min("kafka_offset").alias("lo"), F.max("kafka_offset").alias("hi"),
                                      F.count("*").alias("n")).collect()}

    if args.stage == "final":
        start = {"orders": {p: int(o) for p, o in ck["initial"]["orders"].items()}}
        end = {"orders": {p: int(o) for p, o in ck["last_offsets"]["orders"].items()}}
        kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                 .option("subscribe", "orders")
                 .option("startingOffsets", json.dumps(start))
                 .option("endingOffsets", json.dumps(end)).load()
                 .select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
                 .select("o.*").cache())
        n_kafka = kafka.count()
        expected = kafka.select("order_id", "status").distinct()
        n_expected = expected.count()
        got = silver.select("order_id", "status")
        missing = expected.subtract(got).count()
        extra = got.distinct().subtract(expected).count()
        out["kafka_range"] = {"start": start, "end": end,
                              "messages": n_kafka,
                              "messages_expected_by_offsets": sum(end["orders"][p] - start["orders"][p]
                                                                  for p in end["orders"]),
                              "distinct_order_status": n_expected,
                              "duplicates_in_kafka": n_kafka - n_expected}
        out["exactly_once"] = {"missing_in_silver": missing, "unexpected_in_silver": extra,
                               "silver_duplicates": n_silver - n_keys,
                               "ok": missing == 0 and extra == 0 and n_silver == n_keys == n_expected}

        # Gold tumbling recalculé en batch depuis Silver
        recomputed = (silver.groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
                      .agg(F.sum((F.col("status") == "CREATED").cast("int")).alias("orders_created"),
                           F.sum((F.col("status") == "DELIVERED").cast("int")).alias("orders_delivered"),
                           F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                         .otherwise(0.0)), 2).alias("revenue_mad"))
                      .select(F.col("w.start").alias("window_start"), "city",
                              "orders_created", "orders_delivered", "revenue_mad"))
        gold = spark.read.format("delta").load(GOLD_TUMBLING)
        diff = (recomputed.alias("r").join(gold.alias("g"), ["window_start", "city"], "full_outer")
                .filter(~(F.col("r.orders_created").eqNullSafe(F.col("g.orders_created"))
                          & F.col("r.orders_delivered").eqNullSafe(F.col("g.orders_delivered"))
                          & (F.abs(F.col("r.revenue_mad") - F.col("g.revenue_mad")) < 0.05))))
        out["gold_vs_silver"] = {"gold_rows": gold.count(), "recomputed_rows": recomputed.count(),
                                 "mismatches": diff.count()}

        hist = (spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_TUMBLING}`")
                .select("version", "timestamp", "operation", "operationMetrics"))
        hist_rows = hist.orderBy("version").collect()
        out["gold_history_versions"] = len(hist_rows)
        print("== DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min` (10 premières et 3 dernières versions)")
        hist.orderBy("version").select(
            "version", F.date_format("timestamp", "HH:mm:ss").alias("time"), "operation",
            F.col("operationMetrics")["numTargetRowsInserted"].alias("inserted"),
            F.col("operationMetrics")["numTargetRowsUpdated"].alias("updated"),
            F.col("operationMetrics")["numOutputRows"].alias("output_rows")).show(10, truncate=False)
        hist.orderBy(F.desc("version")).select(
            "version", F.date_format("timestamp", "HH:mm:ss").alias("time"), "operation",
            F.col("operationMetrics")["numTargetRowsInserted"].alias("inserted"),
            F.col("operationMetrics")["numTargetRowsUpdated"].alias("updated")).show(3, truncate=False)
        (LOGS / "13_part5_describe_history.txt").write_text(
            "\n".join(f"{r.version}\t{r.timestamp}\t{r.operation}\t{json.dumps(r.operationMetrics)}"
                      for r in hist_rows) + "\n", encoding="utf-8")

        v1 = spark.read.format("delta").option("versionAsOf", 1).load(GOLD_TUMBLING).count()
        out["time_travel"] = {"rows_version_1": v1, "rows_latest": out["gold_vs_silver"]["gold_rows"]}

        print("== Gold kpi_city_10min (fenêtres les plus récentes)")
        gold.orderBy(F.desc("window_start"), F.desc("revenue_mad")).select(
            F.date_format("window_start", "HH:mm").alias("start"),
            F.date_format("window_end", "HH:mm").alias("end"), "city", "orders_created",
            "orders_delivered", "revenue_mad", "updated_batch").show(16, truncate=False)
        print("== Gold kpi_city_10min : totaux par fenêtre")
        tot = (gold.groupBy("window_start").agg(F.sum("orders_created").alias("created"),
                                                F.sum("orders_delivered").alias("delivered"),
                                                F.round(F.sum("revenue_mad"), 2).alias("revenue_mad"))
               .orderBy("window_start"))
        tot.show(30, truncate=False)
        out["gold_tumbling_totals"] = [{"window_start": str(r.window_start), "created": r.created,
                                        "delivered": r.delivered, "revenue_mad": r.revenue_mad}
                                       for r in tot.collect()]

        sl = spark.read.format("delta").load(GOLD_SLIDING)
        print("== Gold cancel_rate_city_sliding (fenêtres 10 min glissant de 5 min, Casablanca)")
        sl.filter("city = 'Casablanca'").orderBy("window_start").select(
            F.date_format("window_start", "HH:mm").alias("start"),
            F.date_format("window_end", "HH:mm").alias("end"), "city", "created", "cancelled",
            "cancel_rate").show(30, truncate=False)
        glob = sl.agg(F.sum("cancelled").alias("c"), F.sum("created").alias("n")).first()
        out["sliding"] = {"rows": sl.count(), "windows": sl.select("window_start").distinct().count()}

        se = spark.read.format("delta").load(GOLD_SESSIONS)
        print("== Gold courier_sessions (sessions closes, inactivité > 5 min)")
        se.orderBy(F.desc("active_minutes")).select(
            "courier_id", "city", F.date_format("session_start", "HH:mm:ss").alias("start"),
            F.date_format("session_end", "HH:mm:ss").alias("end"), "events", "orders",
            "active_minutes").show(12, truncate=False)
        st = se.agg(F.count("*").alias("n"), F.round(F.avg("active_minutes"), 1).alias("avg"),
                    F.max("active_minutes").alias("max"),
                    F.countDistinct("courier_id").alias("couriers")).first()
        out["sessions"] = st.asDict()
        out["sessions_history_versions"] = spark.sql(
            f"DESCRIBE HISTORY delta.`{GOLD_SESSIONS}`").count()

    print(json.dumps(out, indent=2, default=str, ensure_ascii=False))
    (LOGS / f"13_part5_verify_{args.stage}.json").write_text(
        json.dumps(out, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
