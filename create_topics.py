"""Створення вхідного топіку датчиків та вихідного топіку алертів."""

from kafka.admin import KafkaAdminClient, NewTopic

from configs import ALERTS_TOPIC, BOOTSTRAP_SERVERS, BUILDING_SENSORS_TOPIC, MY_NAME

TOPICS = [BUILDING_SENSORS_TOPIC, ALERTS_TOPIC]


def main():
    admin_client = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    try:
        existing = set(admin_client.list_topics())
        new_topics = [
            NewTopic(name=name, num_partitions=2, replication_factor=1)
            for name in TOPICS
            if name not in existing
        ]

        if new_topics:
            admin_client.create_topics(new_topics=new_topics)
            for topic in new_topics:
                print(f"Топік '{topic.name}' створено.")
        else:
            print("Усі топіки вже існують.")

        print(f"\nТопіки з ідентифікатором '{MY_NAME}':")
        for topic in admin_client.list_topics():
            if MY_NAME in topic:
                print(topic)
    finally:
        admin_client.close()


if __name__ == "__main__":
    main()
