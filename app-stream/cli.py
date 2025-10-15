import argparse
import json
from confluent_kafka import Producer
from .config import settings


def create_producer():
    """Создает Kafka продюсера с использованием confluent_kafka."""
    try:
        producer = Producer({
            'bootstrap.servers': settings.bootstrap_servers
        })
        return producer
    except Exception as e:
        print(f"Ошибка при создании Kafka продюсера: {e}")
        return None


def delivery_report(err, msg):
    """Callback function to handle message delivery reports."""
    if err is not None:
        print(f'Ошибка доставки сообщения: {err}')
    else:
        print(f'Сообщение доставлено в {msg.topic()} [{msg.partition()}]')


def send_message(producer, topic, message):
    """Отправляет сообщение в Kafka топик."""
    try:
        producer.produce(topic, json.dumps(message).encode('utf-8'), callback=delivery_report)
        producer.flush() 
        print(f"Сообщение '{message}' отправлено в топик '{topic}'")
    except Exception as e:
        print(f"Ошибка при отправке сообщения: {e}")


def add_product(producer, product_id):
    """Добавляет товар в список (отправляет сообщение в Kafka)."""
    message = {"action": "add", "product_id": product_id}
    send_message(producer, settings.blocked_products_topic, message)


def remove_product(producer, product_id):
    """Удаляет товар из списка (отправляет сообщение в Kafka)."""
    message = {"action": "remove", "product_id": product_id}
    send_message(producer, settings.blocked_products_topic, message)


def main():
    """Основная функция для обработки аргументов командной строки."""
    parser = argparse.ArgumentParser(description="Управление списком запрещенных товаров и отправка в Kafka.")
    parser.add_argument("action", choices=["add", "remove"], help="Действие: add или remove")
    parser.add_argument("product_id", help="ID товара")

    args = parser.parse_args()

    producer = create_producer()
    if producer is None:
        exit(1)

    if args.action == "add":
        add_product(producer, args.product_id)
    elif args.action == "remove":
        remove_product(producer, args.product_id)

    producer.flush()
    producer.close()


if __name__ == "__main__":
    main()
