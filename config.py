import logging
from pydantic import BaseSettings, Field

logging.basicConfig(level=logging.INFO)

class KafkaSettings(BaseSettings):
    bootstrap_servers: str = Field('kafka-0:9092,kafka-1:9092,kafka-2:9092', env='KAFKA_BROKERS')
    schema_registry_url: str = Field('http://schemaregistry:8081', env='SCHEMA_REGISTRY_URL')
    shop_products_topic: str = Field('shop-products', env='SHOP_PRODUCTS_TOPIC')
    search_topic: str = Field('client-searches', env='SEARCH_TOPIC')
    recommendation_topic: str = Field('client-recommendations', env='RECOMMENDATION_TOPIC')
    product_file_path: str = Field('data/products.json', env='PRODUCT_FILE_PATH')
    search_events_file: str = Field('data/searches.json', env='SEARCH_EVENTS_FILE')
    recommendation_events_file: str = Field('data/recommendations.json', env='RECOMMENDATION_EVENTS_FILE')
    avro_schema_file: str = Field('data/product.avsc', env='AVRO_SCHEMA_FILE')
    generation_interval_seconds: int = Field(25, env='GENERATION_INTERVAL_SECONDS')
    polling_interval_seconds: int = Field(25, env='POLLING_INTERVAL_SECONDS')
    app_name: str = Field("product-streamer", env='APP_NAME')
    product_schema_file: str = Field("product.avsc", env='PRODUCT_SCHEMA_FILE')
    faust_store: str = Field('memory://', env='FAUST_STORE')
    blocked_shop_products_topic: str = Field('blocked-shop-products', env='BLOCKED_SHOP_PRODUCTS_TOPIC')
    filtered_shop_products_topic: str = Field('filtered-shop-products', env='FILTERED_SHOP_PRODUCTS_TOPIC')
    blocked_products_topic: str = Field('blocked-products', env='BLOCKED_PRODUCTS_TOPIC') 

settings = KafkaSettings()
