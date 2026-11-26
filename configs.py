"""Спільні налаштування: підключення до Kafka та назви топіків."""

import os

# Ідентифікатор, який додається до назв топіків, щоб вони не дублювалися
MY_NAME = os.getenv("MY_NAME", "alona")

BUILDING_SENSORS_TOPIC = f"{MY_NAME}_building_sensors"
ALERTS_TOPIC = f"{MY_NAME}_alerts"

BOOTSTRAP_SERVERS = "localhost:9092"
