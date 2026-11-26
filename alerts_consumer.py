"""Перевірка результату: читання топіку алертів та виведення повідомлень на екран."""

from kafka import KafkaConsumer

from configs import ALERTS_TOPIC, BOOTSTRAP_SERVERS


def main():
    consumer = KafkaConsumer(
        ALERTS_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
    )
    print(f"Читаю '{ALERTS_TOPIC}'. Ctrl+C — зупинка.")

    try:
        for record in consumer:
            print(
                f"[{record.topic}] partition {record.partition}, offset {record.offset}: "
                f"{record.value.decode('utf-8')}"
            )
    except KeyboardInterrupt:
        print("\nЧитання зупинено.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
