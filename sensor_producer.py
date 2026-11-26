"""Етап 1. Імітація одного датчика: дані надсилаються в топік building_sensors.

Один запуск скрипту відповідає одному датчику.
"""

import json
import math
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.serializer import Serializer

from configs import BOOTSTRAP_SERVERS, BUILDING_SENSORS_TOPIC

INTERVAL_SECONDS = 2


class JsonSerializer(Serializer):
    """Перетворення повідомлень у JSON-байти."""

    def serialize(self, topic, headers, data):
        return json.dumps(data).encode("utf-8")


def wave(now, middle, amplitude, period, noise):
    """Плавне коливання навколо середнього значення з випадковим шумом."""
    value = middle + amplitude * math.sin(2 * math.pi * now / period)
    return round(value + random.uniform(-noise, noise), 1)


def read_sensor(sensor_id):
    # Усі датчики стоять в одній будівлі, тому їхні показники змінюються разом.
    # Суто випадкові значення мали б майже сталі середні за хвилину
    # (близько середини діапазону), і алерти ніколи б не спрацьовували.
    now = time.time()
    return {
        "id": sensor_id,
        "temperature": wave(now, middle=35, amplitude=12, period=240, noise=2),
        "humidity": wave(now, middle=50, amplitude=25, period=300, noise=5),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main():
    # ID постійний протягом одного запуску
    sensor_id = random.randint(1000, 9999)
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=JsonSerializer(),
        value_serializer=JsonSerializer(),
    )
    print(f"Датчик {sensor_id} надсилає дані в '{BUILDING_SENSORS_TOPIC}'. Ctrl+C — зупинка.")

    try:
        while True:
            data = read_sensor(sensor_id)
            # Ключ — ID датчика: повідомлення одного датчика потрапляють в одну партицію
            metadata = producer.send(
                BUILDING_SENSORS_TOPIC, key=sensor_id, value=data
            ).get(timeout=10)
            print(
                f"Надіслано в '{metadata.topic}' "
                f"(partition {metadata.partition}, offset {metadata.offset}): {data}"
            )
            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print(f"\nДатчик {sensor_id} зупинено.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
