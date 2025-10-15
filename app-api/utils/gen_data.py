import logging
import random
import time

from config import settings
from faker import Faker
from file_utils import write_to_json_file

fake = Faker('ru_RU')


def generate_product_data():
    """
    Генерирует данные одного продукта в формате JSON.
    """
    return {
        "product_id": str(random.randint(10000, 99999)),
        "name": fake.word().capitalize() + " " + fake.word().upper(),
        "description": fake.sentence(),
        "price": {"amount": round(random.uniform(1000, 10000), 2), "currency": "RUB"},
        "category": fake.word(),
        "brand": fake.company(),
        "stock": {"available": random.randint(1, 200), "reserved": random.randint(0, 50)},
        "sku": "SKU-" + str(random.randint(10000,99999)),
        "tags": [fake.word() for _ in range(3)],
        "images": [{"url": fake.image_url(), "alt": fake.word()} for _ in range(2)],
        "specifications": {
            "weight": f"{random.randint(10,200)}g",
            "dimensions": f"{random.randint(10,99)}mm x {random.randint(10,99)}mm x {random.randint(10,20)}mm",
            "battery_life": f"{random.randint(10,96)} hours",
            "water_resistance": random.choice(["IP67", "IP68", "NONE"]),
        },
        "created_at": fake.date_time_this_year().isoformat(),
        "updated_at": fake.date_time_this_year().isoformat(),
        "index": "products",
        "store_id": "store_" + fake.pystr_format("###")
    }


if __name__ == "__main__":

    logging.info(f"Запуск генератора продуктов. Целевой файл: {settings.product_file_path}")

    while True:

        product = generate_product_data()
        write_to_json_file(settings.product_file_path, product)
        logging.info(f"Сгенерирован и добавлен продукт: {product['product_id']}")
        time.sleep(settings.generation_interval_seconds)
