import json

from kafka import KafkaConsumer, KafkaProducer

from configs import kafka_config


def create_consumer():
    return KafkaConsumer(
        "building_sensors_degreez",
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="sensor_data_processor",
    )


def create_producer():
    return KafkaProducer(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def process_sensor_data(data, producer):
    sensor_id = data["sensor_id"]
    temperature = data["temperature"]
    humidity = data["humidity"]
    timestamp = data["timestamp"]

    print(
        f"Отримано дані | Датчик: {sensor_id} | "
        f"Темп: {temperature}°C | Вологість: {humidity}%"
    )

    if temperature > 40:
        alert = {
            "sensor_id": sensor_id,
            "temperature": temperature,
            "timestamp": timestamp,
            "message": f"УВАГА! Температура перевищує 40°C: {temperature}°C",
        }
        producer.send("temperature_alerts_degreez", value=alert)
        print(f"  -> Відправлено у temperature_alerts: {alert['message']}")

    if humidity > 80 or humidity < 20:
        alert = {
            "sensor_id": sensor_id,
            "humidity": humidity,
            "timestamp": timestamp,
            "message": f"УВАГА! Вологість за межами норми (20-80%): {humidity}%",
        }
        producer.send("humidity_alerts_degreez", value=alert)
        print(f"  -> Відправлено у humidity_alerts: {alert['message']}")


def main():
    consumer = create_consumer()
    producer = create_producer()

    print("Обробник даних запущено")
    print("Читання з топіку: building_sensors_degreez")
    print("Відправка алертів у: temperature_alerts_degreez, humidity_alerts_degreez")
    print("-" * 80)

    try:
        for message in consumer:
            data = message.value
            process_sensor_data(data, producer)
            producer.flush()

    except KeyboardInterrupt:
        print("\nОбробник даних зупинено")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
