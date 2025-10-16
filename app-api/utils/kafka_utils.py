import json
import logging
from confluent_kafka import Producer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from config import settings


# --- Инициализация Kafka Producer для CLIENT API (использует KAFKA_BROKER_URL) ---
client_producer_conf = {
    'bootstrap.servers': settings.bootstrap_servers,
    'client.id': 'clientapi-producer'
}
client_kafka_producer = None

try:
    client_kafka_producer = Producer(client_producer_conf)
    logging.info(f"Успешное подключение CLIENT API к Kafka по адресу {settings.bootstrap_servers}")
except KafkaException as e:
    logging.error(f"ОШИБКА CLIENT API: Не удалось подключиться к Kafka по адресу {settings.bootstrap_servers}. Ошибка: {e}")
    logging.error("Отправка сообщений CLIENT API в Kafka будет отключена.")
    client_kafka_producer = None
except Exception as e:
    logging.error(f"ОШИБКА CLIENT API: Произошла непредвиденная ошибка при инициализации Kafka Producer: {e}")
    client_kafka_producer = None

# --- Инициализация Kafka Producer для SHOP API (использует KAFKA_BROKERS) ---
shop_producer_conf = {
    'bootstrap.servers': settings.bootstrap_servers,
    'client.id': 'shopapi-producer'
}
shop_kafka_producer = None

try:
    shop_kafka_producer = Producer(shop_producer_conf)
    logging.info(f"Успешное подключение SHOP API к Kafka по адресу {settings.bootstrap_servers}")
except KafkaException as e:
    logging.error(f"ОШИБКА SHOP API: Не удалось подключиться к Kafka по адресу {settings.bootstrap_servers}. Ошибка: {e}")
    logging.error("Отправка сообщений SHOP API в Kafka будет отключена.")
    shop_kafka_producer = None
except Exception as e:
    logging.error(f"ОШИБКА SHOP API: Произошла непредвиденная ошибка при инициализации Kafka Producer: {e}")
    shop_kafka_producer = None

# --- Инициализация Schema Registry Client и Avro Serializer для SHOP API ---
schema_registry_client = None
avro_serializer = None

try:
    schema_registry_conf = {'url': settings.schema_registry_url}
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    with open(settings.avro_schema_file) as f:
        value_schema = f.read()
    avro_serializer = AvroSerializer(schema_registry_client, value_schema)
    logging.info(f"Успешное подключение к Schema Registry по адресу {settings.schema_registry_url} и загрузка Avro схемы.")
except FileNotFoundError:
    logging.error(f"Ошибка: файл схемы Avro '{settings.avro_schema_file}' не найден. Avro сериализация для SHOP API будет отключена.")
    avro_serializer = None
except Exception as e:
    logging.error(f"ОШИБКА: Не удалось инициализировать Schema Registry или Avro Serializer: {e}. Avro сериализация для SHOP API будет отключена.")
    avro_serializer = None


def delivery_report(err, msg):
    """
    Callback функция, вызываемая при успешной доставке или ошибке.
    """
    if err is not None:
        logging.error(f"KAFKA_ERROR: Ошибка доставки сообщения в топик {msg.topic()}: {err}")
    # else:
    #     logging.debug(f"KAFKA: Сообщение успешно доставлено в топик {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


def send_to_kafka(producer_instance, topic, message, use_avro=False):
    """
    Отправляет сообщение в указанный топик Kafka, используя заданный producer.
    """
    if producer_instance:
        try:
            key_bytes = str(message.get("event_id", message.get("product_id"))).encode('utf-8')
            if use_avro and avro_serializer:
                value_bytes = avro_serializer(message, SerializationContext(topic, MessageField.VALUE))
            else:
                value_bytes = json.dumps(message, ensure_ascii=False).encode('utf-8')
            producer_instance.produce(topic, key=key_bytes, value=value_bytes, callback=delivery_report)
            producer_instance.poll(0)
            logging.info(f"KAFKA: Сообщение на отправку в топик '{topic}' поставлено в очередь.")
        except KafkaException as e:
            logging.error(f"KAFKA_ERROR: Не удалось поставить сообщение в очередь для топика '{topic}'. Ошибка: {e}")
        except Exception as e:
            logging.error(f"KAFKA_ERROR: Произошла непредвиденная ошибка при отправке в Kafka: {e}")
    else:
        logging.warning(f"KAFKA_SKIP: Отправка в топик '{topic}' пропущена (Kafka недоступен).")


def flush_producer(producer_instance, timeout=10):
    """
    Ожидает отправки всех сообщений в producer.
    """
    if producer_instance:
        remaining_messages = producer_instance.flush(timeout)
        if remaining_messages > 0:
            logging.warning(f"Осталось {remaining_messages} сообщений, которые не удалось отправить за {timeout} секунд.")
        else:
            logging.info("Все ожидающие сообщения успешно отправлены.")
