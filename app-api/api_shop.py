import json
import logging
import time
import os
from utils.config import settings
from utils.kafka_utils import shop_kafka_producer, avro_serializer, send_to_kafka, flush_producer


if __name__ == "__main__":

    if shop_kafka_producer is None or avro_serializer is None:
        logging.error("Kafka Producer или Avro Serializer не инициализирован.")
        exit(1)
    sent_ids = set()
    logging.info(f"Запуск SHOP API Producer. Отслеживаемый файл: {settings.product_file_path}")

    while True:
        products = []

        try:
            if os.path.exists(settings.product_file_path) and os.path.getsize(settings.product_file_path) > 0:
                with open(settings.product_file_path, "r", encoding="utf-8") as f:
                    products = json.load(f)
                logging.debug(f"Прочитано {len(products)} продуктов из файла '{settings.product_file_path}'.")
            else:
                logging.warning(f"Файл '{settings.product_file_path}' не найден или пуст. Ожидание данных...")
        except (FileNotFoundError, json.JSONDecodeError) as e:
            logging.error(f"Ошибка чтения или декодирования JSON из файла '{settings.product_file_path}': {e}. Пропускаем текущую итерацию.")
        except Exception as e:
            logging.error(f"Непредвиденная ошибка при чтении файла '{settings.product_file_path}': {e}. Пропускаем текущую итерацию.")

        for product in products:
            product_id = product.get('product_id')
            if not product_id:
                logging.warning(f"Найден продукт без 'product_id'. Продукт будет пропущен: {product}")
                continue
            if product_id not in sent_ids:
                send_to_kafka(shop_kafka_producer, settings.shop_products_topic, product, use_avro=True)
                sent_ids.add(product_id)
            else:
                logging.debug(f"Продукт '{product_id}' уже был отправлен.")

        flush_producer(shop_kafka_producer)

        time.sleep(settings.polling_interval_seconds)
