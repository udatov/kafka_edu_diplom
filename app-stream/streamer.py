import json
import logging

import faust

from .config import settings


class Product(faust.Record):
    product_id: str
    name: str
    description: str
    price: dict # {"amount": float, "currency": str}
    category: str
    brand: str
    stock: dict # {"available": int, "reserved": int}
    sku: str
    tags: list[str]
    images: list[dict] # [{"url": str, "alt": str}]
    specifications: dict # {"weight": str, "dimensions": str, "battery_life": str, "water_resistance": str}
    created_at: str
    updated_at: str
    index: str
    store_id: str


app = faust.App(
    settings.app_name,
    broker=settings.bootstrap_servers,
    store=settings.faust_store,
)

products = app.topic(settings.shop_products_topic, value_type=bytes)
filtered_products = app.topic(settings.filtered_shop_products_topic, value_type=Product)
blocked_products_output = app.topic(settings.blocked_shop_products_topic, key_type=bytes, value_type=Product)
blocked_products_input = app.topic(settings.blocked_products_topic, value_type=str)

prohibited_items_table = app.Table("prohibited_items", default=set)


def load_product_schema(schema_file):
    try:
        with open(schema_file, "r") as f:
            return json.load(f) 
    except FileNotFoundError:
        logging.error(f"Error: {schema_file} not found.")
        return None
    except json.JSONDecodeError:
        logging.error(f"Error: Invalid JSON in {schema_file}.")
        return None

PRODUCT_SCHEMA = load_product_schema(settings.avro_schema_file)


@app.agent(blocked_products_input)
async def update_prohibited_items(blocked_product_ids):
    async for product_id in blocked_product_ids:
        if isinstance(product_id, bytes):
            product_id = product_id.decode('utf-8')
        prohibited_items_table.add(product_id)
        logging.info(f"Added prohibited product ID: {product_id}")


@app.agent(products)
async def process_products(product_stream):
    async for product_message in product_stream:
        try:
            if PRODUCT_SCHEMA is None:
                logging.error("Product schema not loaded. Skipping message.")
                continue
            from io import BytesIO

            import fastavro
            bytes_io = BytesIO(product_message)
            product_data = fastavro.schemaless_reader(bytes_io, PRODUCT_SCHEMA)

            product = Product(**product_data)

            if product.product_id in prohibited_items_table.value():
                logging.warning(f"Blocked prohibited product: {product.product_id}")
                await blocked_products_output.send(key=product.product_id.encode('utf-8'), value=product)
            else:
                logging.info(f"Allowed product: {product.product_id}")
                await filtered_products.send(value=product)

        except Exception as e:
            logging.exception(f"Error processing product: {e}")


if __name__ == '__main__':
    app.main()
