"""Етапи 2–5. Spark Structured Streaming: агрегація, визначення алертів, запис у Kafka."""

import signal
from pathlib import Path
from threading import Event

from pyspark import __version__ as pyspark_version
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    current_timestamp,
    from_json,
    round as spark_round,
    struct,
    to_json,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from configs import ALERTS_TOPIC, BOOTSTRAP_SERVERS, BUILDING_SENSORS_TOPIC

WINDOW_DURATION = "1 minute"
SLIDING_INTERVAL = "30 seconds"
WATERMARK_DURATION = "10 seconds"

ALERTS_CONDITIONS_FILE = str(Path(__file__).with_name("alerts_conditions.csv"))
# Значення, яке означає, що межа для алерту не використовується
NOT_USED = -999

# Конектор Kafka тієї ж версії, що й PySpark (завантажується під час першого запуску)
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark_version}"

SENSOR_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("timestamp", TimestampType()),
])

CONDITIONS_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("humidity_min", DoubleType()),
    StructField("humidity_max", DoubleType()),
    StructField("temperature_min", DoubleType()),
    StructField("temperature_max", DoubleType()),
    StructField("code", StringType()),
    StructField("message", StringType()),
])


def read_sensors(spark):
    """Потік показників датчиків із Kafka."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", BUILDING_SENSORS_TOPIC)
        .option("startingOffsets", "latest")
        .load()
        .select(from_json(col("value").cast("string"), SENSOR_SCHEMA).alias("data"))
        .select("data.*")
    )


def aggregate(sensors):
    """Середні температура та вологість у ковзному вікні."""
    return (
        sensors.withWatermark("timestamp", WATERMARK_DURATION)
        .groupBy(window("timestamp", WINDOW_DURATION, SLIDING_INTERVAL))
        .agg(
            avg("temperature").alias("t_avg"),
            avg("humidity").alias("h_avg"),
        )
    )


def in_range(value, lower, upper):
    """Чи потрапляє значення в межі алерту з урахуванням невикористаних (-999)."""
    used = (col(lower) != NOT_USED) | (col(upper) != NOT_USED)
    above = (col(lower) == NOT_USED) | (col(value) >= col(lower))
    below = (col(upper) == NOT_USED) | (col(value) <= col(upper))
    return ~used | (above & below)


def find_alerts(averages, conditions):
    """Cross join середніх значень з умовами та фільтрація."""
    return (
        averages.crossJoin(conditions)
        .where(
            in_range("t_avg", "temperature_min", "temperature_max")
            & in_range("h_avg", "humidity_min", "humidity_max")
        )
        .select(
            "window",
            spark_round("t_avg", 2).alias("t_avg"),
            spark_round("h_avg", 2).alias("h_avg"),
            "code",
            "message",
            current_timestamp().alias("timestamp"),
        )
    )


def write_batch(batch, batch_id):
    """Виводить алерти мікробатчу на екран та записує їх у Kafka."""
    # persist: показ і запис використовують той самий результат
    batch.persist()
    try:
        if batch.isEmpty():
            return

        messages = batch.select(
            col("code").alias("key"),
            to_json(struct("*")).alias("value"),
        )
        (
            messages.write.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("topic", ALERTS_TOPIC)
            .save()
        )

        print(f"\nБатч {batch_id}: алерти надіслано в топік '{ALERTS_TOPIC}'")
        batch.orderBy("window", "code").show(truncate=False)
    finally:
        batch.unpersist()


def main():
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("SensorAlerts")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        # Без смуг прогресу вивід алертів легше читати
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    # Умови читаються під час запуску: щоб змінити критерії, достатньо
    # відредагувати файл і перезапустити програму, код не змінюється
    conditions = spark.read.csv(
        ALERTS_CONDITIONS_FILE, header=True, schema=CONDITIONS_SCHEMA, quote='"'
    )
    print("Умови алертів:")
    conditions.show(truncate=False)

    alerts = find_alerts(aggregate(read_sensors(spark)), conditions)

    # append: результат вікна видається один раз, коли watermark закриває вікно
    query = (
        alerts.writeStream.outputMode("append")
        .foreachBatch(write_batch)
        .start()
    )
    print(f"Читаю '{BUILDING_SENSORS_TOPIC}'. Ctrl+C — зупинка.")
    # Ctrl+C лише ставить прапорець, щоб не переривати обмін Python із JVM
    stop_requested = Event()
    signal.signal(signal.SIGINT, lambda *_: stop_requested.set())

    while not stop_requested.is_set() and not query.awaitTermination(1):
        pass

    # Зупинка між мікробатчами: переривання посеред батчу дає помилки в консолі
    while query.isActive and query.status["isTriggerActive"]:
        query.awaitTermination(0.05)
    query.stop()
    spark.stop()
    print("\nОбробку зупинено.")


if __name__ == "__main__":
    main()
