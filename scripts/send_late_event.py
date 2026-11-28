#!/usr/bin/env python3
"""Injecte dans le topic orders un événement de test arrivant avec N minutes de retard.

Sert à la démonstration du watermark (Partie 4.6) : l'événement porte un
event_time situé `--minutes` minutes dans le passé, mais il est publié maintenant.
Son order_id commence par ORD-LATE pour être repérable dans les logs.

  docker compose exec jupyter python3 scripts/send_late_event.py --minutes 15
"""
import argparse
import json
import os
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

ap = argparse.ArgumentParser()
ap.add_argument("--minutes", type=float, default=15.0)
ap.add_argument("--order-id", default="ORD-LATE-0001")
ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
args = ap.parse_args()

now = datetime.now(timezone.utc)
event = {
    "order_id": args.order_id, "restaurant_id": "R-001", "customer_id": "C-00001",
    "city": "Casablanca", "status": "CREATED", "amount_mad": 100.0, "items_count": 1,
    "distance_km": 1.0, "courier_id": "L-CAS-01",
    "event_time": (now - timedelta(minutes=args.minutes)).strftime("%Y-%m-%dT%H:%M:%SZ"),
}
producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all",
                         key_serializer=str.encode,
                         value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode())
meta = producer.send("orders", key=event["order_id"], value=event).get(timeout=10)
producer.flush()
print(json.dumps({"sent_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "event": event,
                  "partition": meta.partition, "offset": meta.offset}, ensure_ascii=False))
