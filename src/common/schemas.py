"""Schémas explicites partagés (définis en Partie 3, réutilisés en streaming).

Le streaming n'infère jamais le schéma d'une source Kafka : la colonne value
est un tableau d'octets qu'on décode avec from_json et ce schéma.
"""
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

ORDER_SCHEMA = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("restaurant_id", StringType(), nullable=False),
    StructField("customer_id", StringType(), nullable=False),
    StructField("city", StringType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("amount_mad", DoubleType(), nullable=False),
    StructField("items_count", IntegerType(), nullable=False),
    StructField("distance_km", DoubleType(), nullable=False),
    StructField("courier_id", StringType(), nullable=False),
    StructField("event_time", TimestampType(), nullable=False),
])

RESTAURANT_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), nullable=False),
    StructField("name", StringType(), nullable=False),
    StructField("city", StringType(), nullable=False),
    StructField("category", StringType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
])

RESTAURANTS_PATH = "file:///workspace/data/restaurants.json"
