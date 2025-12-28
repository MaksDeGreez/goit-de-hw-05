import json
from kafka import KafkaConsumer
from configs import kafka_config

def create_consumer():
    return KafkaConsumer(
        "temperature_alerts_degreez",
        "humidity_alerts_degreez",
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="alert_consumer",
    )


def display_alert(message):
    topic = message.topic
    data = message.value

    print("=" * 80)

    if topic == "temperature_alerts_degreez":
        print("АЛЕРТ ПО ТЕМПЕРАТУРІ")
        print(f"   Датчик: {data['sensor_id']}")
        print(f"   Температура: {data['temperature']}°C")
        print(f"   Час: {data['timestamp']}")
        print(f"   Повідомлення: {data['message']}")

    elif topic == "humidity_alerts_degreez":
        print("АЛЕРТ ПО ВОЛОГОСТІ")
        print(f"   Датчик: {data['sensor_id']}")
        print(f"   Вологість: {data['humidity']}%")
        print(f"   Час: {data['timestamp']}")
        print(f"   Повідомлення: {data['message']}")

    print("=" * 80)


def main():
    consumer = create_consumer()

    print("Консюмер алертів запущено")
    print("Читання з топіків: temperature_alerts_degreez, humidity_alerts_degreez")
    print("Очікування алертів...")
    print("=" * 80)

    try:
        for message in consumer:
            display_alert(message)

    except KeyboardInterrupt:
        print("\nКонсюмер алертів зупинено")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
