import logging
import uuid
from datetime import datetime

from utils.config import settings
from utils.file_utils import write_to_json_file
from utils.kafka_utils import (client_kafka_producer, flush_producer,
                               send_to_kafka)

logging.basicConfig(level=logging.INFO)


def handle_product_search(user_id, product_name):
    """
    Обрабатывает поиск товара: формирует событие, отправляет в Kafka и пишет в файл.
    """
    logging.info(f"--- Поиск товара: '{product_name}' для пользователя '{user_id}' ---")

    event_data = {
        "event_id": str(uuid.uuid4()),
        "event_type": "product_search",
        "user_id": user_id,
        "search_query": product_name,
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

    # 1. Отправка в Kafka
    send_to_kafka(client_kafka_producer, settings.search_topic, event_data)

    # 2. Запись в файл (реализовано чз KafkaConnect в шаге 5)
    # write_to_json_file(SEARCH_EVENTS_FILE, event_data)


def handle_recommendation_request(user_id):
    """
    Обрабатывает запрос рекомендаций: формирует событие, отправляет в Kafka и пишет в файл.
    """
    logging.info(f"--- Запрос рекомендаций для пользователя '{user_id}' ---")
    event_data = {
        "event_id": str(uuid.uuid4()),
        "event_type": "recommendation_request",
        "user_id": user_id,
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

    # 1. Отправка в Kafka
    send_to_kafka(client_kafka_producer, settings.recommendation_topic, event_data)

    # 2. Запись в файл (реализовано чз KafkaConnect в шаге 5)
    # write_to_json_file(RECOMMENDATION_EVENTS_FILE, event_data)


def main():
    """
    Главная функция, запускающая терминальный интерфейс CLIENT API.
    """
    user_id = f"user_{uuid.uuid4().hex[:6]}"
    logging.info("Добро пожаловать в CLIENT API!")
    logging.info(f"Ваш идентификатор сессии: {user_id}")

    if client_kafka_producer is None:
        logging.error("Kafka Producer для CLIENT API не инициализирован. Функции Kafka будут недоступны.")

    while True:
        print("\nДоступные команды:")
        print("  1 - Поиск товара по имени")
        print("  2 - Запросить персональные рекомендации")
        print("  exit - Выход")

        command = input("Введите команду: ").strip()
        if command == "1":
            product_name = input("Введите название товара для поиска: ").strip()
            if product_name:
                handle_product_search(user_id, product_name)
            else:
                print("Название товара не может быть пустым.")

        elif command == "2":
            handle_recommendation_request(user_id)

        elif command == "exit":
            flush_producer(client_kafka_producer)
            logging.info("Завершение работы CLIENT API.")
            break

        else:
            print("Неизвестная команда. Пожалуйста, попробуйте снова.")

if __name__ == "__main__":
    main()
