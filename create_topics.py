from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import kafka_config


def create_topics():
    admin_client = KafkaAdminClient(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
    )

    topic_names = [
        "building_sensors_degreez",
        "temperature_alerts_degreez",
        "humidity_alerts_degreez",
    ]

    topics = [
        NewTopic(name=topic, num_partitions=1, replication_factor=1)
        for topic in topic_names
    ]

    try:
        admin_client.create_topics(new_topics=topics, validate_only=False)
        print("Топіки успішно створені:")
        for topic in topic_names:
            print(f"  - {topic}")
    except TopicAlreadyExistsError:
        print("Один або більше топіків вже існують")

    print("\nСписок топіків з суфіксом '_degreez':")
    all_topics = admin_client.list_topics()
    my_topics = [topic for topic in all_topics if "degreez" in topic]
    for topic in my_topics:
        print(f"  {topic}")

    admin_client.close()
    print("\nГотово!")


if __name__ == "__main__":
    create_topics()
