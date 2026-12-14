"""Shared settings for the producer, Spark job and dashboard."""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "orders"

# Sink shared by Spark (writer) and Flask (reader)
DB_PATH = os.getenv("METRICS_DB", "metrics.db")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/order-dashboard-checkpoint")

# Streaming parameters
WINDOW_DURATION = "1 minute"
SLIDE_DURATION = "30 seconds"
WATERMARK_DELAY = "2 minutes"
TRIGGER_INTERVAL = "5 seconds"
