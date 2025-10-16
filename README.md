# Kafka Diplom

## Задание. Разработать аналитическую платформу для маркетплейса

* создан PR main --> review

## Шаг 1. Создайте источники данных

### SHOP API
* реализация через python [api_shop](./app-api/api_shop.py), который читает [файл](./data/products.json) и пишет в топик shop-products
* для генерации продуктов в файл используется [простой генератор](./app-api/utils/gen_data.py), который пишет в [файл](./data/products.json)
* используется SchemaRegistry и [схема продукта](./data/product.avsc)
* запуск (запустится Kafka кластер, SchemaRegistry и соберётся [контейнер api](./app-api/Dockerfile)):
```bash 
docker compose --profile api up -d               
```
* после запуска в логе контейнера api будут сообщения вида:
```bash 
docker compose logs api
api  | INFO:root:Сгенерирован и добавлен продукт: 54028
api  | INFO:httpx:HTTP Request: POST http://schemaregistry:8081/subjects/shop-products-value/versions?normalize=False "HTTP/1.1 200 OK"
api  | INFO:root:KAFKA: Сообщение на отправку в топик 'shop-products' поставлено в очередь.
api  | INFO:root:Все ожидающие сообщения успешно отправлены.
api  | INFO:root:FILE: Данные успешно записаны в файл 'data/products.json'.
api  | INFO:root:Сгенерирован и добавлен продукт: 35209
api  | INFO:root:KAFKA: Сообщение на отправку в топик 'shop-products' поставлено в очередь.
api  | INFO:root:Все ожидающие сообщения успешно отправлены.
```

### CLIENT API
* реализация через python [client_shop](./app-api/api_client.py)
* запускается внутри [контейнера app-api](./app-api/Dockerfile)
* при вводе комманд, информация о действиях пользователя пишется в топики client-searches и client-recommendations
* использование:
```bash 
docker compose exec -it app-api bash
root@app-api:/opt/app# python api_client.py
\INFO:root:Успешное подключение CLIENT API к Kafka по адресу kafka-0:9092,kafka-1:9092,kafka-2:9092
INFO:root:Успешное подключение SHOP API к Kafka по адресу kafka-0:9092,kafka-1:9092,kafka-2:9092
INFO:root:Успешное подключение к Schema Registry по адресу http://schemaregistry:8081 и загрузка Avro схемы.
INFO:root:Добро пожаловать в CLIENT API!
INFO:root:Ваш идентификатор сессии: user_e4192b

Доступные команды:
  1 - Поиск товара по имени
  2 - Запросить персональные рекомендации
  exit - Выход
Введите команду:1
Введите название товара для поиска: Moscow
INFO:root:--- Поиск товара: 'Moscow' для пользователя 'user_e4192b' ---
INFO:root:KAFKA: Сообщение на отправку в топик 'client-searches' поставлено в очередь.

Доступные команды:
  1 - Поиск товара по имени
  2 - Запросить персональные рекомендации
  exit - Выход
Введите команду: 2
INFO:root:--- Запрос рекомендаций для пользователя 'user_e4192b' ---
INFO:root:KAFKA: Сообщение на отправку в топик 'client-recommendations' поставлено в очередь.

Доступные команды:
  1 - Поиск товара по имени
  2 - Запросить персональные рекомендации
  exit - Выход
Введите команду: exit
INFO:root:Все ожидающие сообщения успешно отправлены.
INFO:root:Завершение работы CLIENT API.
root@app-api:/opt/app# exit
exit
```
* проверка автоматического создания топиков:
```bash 
docker compose exec kafka-0 kafka-topics.sh --bootstrap-server kafka-0:9092 --list
```

## Шаг 2. Разверните Apache Kafka и настройте топики

* основной kafka cluster поднимается в рамках запуска API
* для настройки ACL:
```bash
# Запуск через Docker Compose.
docker compose --profile kafka-tools up -d

# Разрешить shop-api писать в топик shop-products:
docker compose exec kafka-tools kafka-acls.sh \
  --bootstrap-server kafka-0:9092 \
  --add --allow-principal "User:shopapi-producer" \
  --producer --topic shop-products

# Разрешить client-api писать в топики client-searches и client-recommendations:
docker compose exec kafka-tools kafka-acls.sh \
  --bootstrap-server kafka-0:9092 \
  --add --allow-principal "User:clientapi-producer" \
  --producer --topic client-searches

docker compose exec kafka-tools kafka-acls.sh \
  --bootstrap-server kafka-0:9092 \
  --add --allow-principal "User:clientapi-producer" \
  --producer --topic client-recommendations

# Проверить ACL:
docker compose exec kafka-tools kafka-acls.sh \
  --bootstrap-server kafka-0:9092 \
  --list
```
* резервный kafka cluster поднимается командой:
```bash
docker compose --profile kafka-sec up -d
```
* для запуска [mm2](./kafka/mm2.properties) для старта репликации команда:
```bash 
docker compose --profile kafka-mirror up -d

# Проверка наличия топиков после репликации на резервном Kafka кластере 
docker compose exec kafka-secondary-0 kafka-topics.sh --bootstrap-server kafka-secondary-0:9092 --list
```
* для запуска юзер-интерфейса (будет доступен по [адресу](http://0.0.0.0:8080)):
```bash 
docker compose --profile kafka-ui up -d
```
   
## Шаг 3. Разработайте аналитическую систему

* аналитическая система основана на ksqlDB (контейнер ksqldb-server и ksqldb-cli)
* система отслеживает поступление данных в топике client-searches
* последняя поисковая фраза заносится в рекомендации пользователя в топик client-recommendations_from_analytics. Это реализует простейшую логику: рекомендовать пользователю то, что он искал последним.
* запуск, настройка и использование:
```bash 
docker compose --profile ksqldb up -d
```
* подключиться к ksqlDB:
```bash 
docker exec -it ksqldb-cli bash
ksql http://ksqldb-server:8088
```
* создать таблицы\настройки:
```sql 
CREATE STREAM client_searches (
   event_id VARCHAR,
   event_type VARCHAR,
   user_id VARCHAR,
   search_query VARCHAR,
   timestamp VARCHAR
) WITH (
   KAFKA_TOPIC = 'client-searches',
   VALUE_FORMAT = 'JSON'
);

CREATE TABLE client_recommendations_from_analytics WITH (
    KAFKA_TOPIC='client-recommendations_from_analytics',
    VALUE_FORMAT='JSON'
) AS
SELECT
    user_id,
    LATEST_BY_OFFSET(search_query) AS recommended_product,
    'search_based' AS recommendation_type,
    UNIX_TIMESTAMP() AS recommendation_timestamp
FROM client_searches
GROUP BY user_id
EMIT CHANGES;
```
* проверка рекомендаций:
```sql
-- пользователь по ID
SELECT user_id, recommended_product, recommendation_type FROM client_recommendations_from_analytics WHERE user_id = 'user123';
-- все рекомендации для всех пользователей
SELECT * FROM client_recommendations_from_analytics;
+----------------------------------+----------------------------------+----------------------------------+----------------------------------+      
|USER_ID                           |RECOMMENDED_PRODUCT               |RECOMMENDATION_TYPE               |RECOMMENDATION_TIMESTAMP          |      
+----------------------------------+----------------------------------+----------------------------------+----------------------------------+      
|user_8800a1                       |test                              |search_based                      |1760417781771                     |      
Query terminated

```

## Шаг 4. Реализуйте потоковую обработку данных

### Streamer
* реализация через python faust [app-stream](./app-stream/streamer.py), используя Kafka, фильтрует потоки данных о продуктах: он получает данные о продуктах из топика shop_products_topic, проверяет, не находятся ли они в списке заблокированных (prohibited_items_table, который обновляется из топика blocked_products_topic), и затем отправляет разрешенные продукты в топик filtered_shop_products_topic, а заблокированные - в blocked_shop_products_topic, применяя Avro схему для десериализации данных.
* используется SchemaRegistry и [схема продукта](./data/product.avsc)
* запуск (запустится Kafka кластер, SchemaRegistry и соберётся [контейнер app-stream](./app-stream/Dockerfile)):
```bash 
docker compose --profile stream up -d               
```

### CLI
* для управления заблокированными товарами используется cli интерфейс.
* реализация через python [cli](./app-stream/cli.py)
* запускается внутри [контейнера app-stream](./app-stream/Dockerfile)
* при вводе комманд, информация о заблокированных продуктах пишется в топик blocked_products_topic
* использование:
```bash 
# Добавление товара с ID 67890
docker compose exec python cli.py add 67890
# Сообщение доставлено в blocked_products_topic [0]
# Сообщение '{'action': 'add', 'product_id': '67890'}' отправлено в топик 'blocked_products_topic'

# Удаление товара с ID 12345
docker compose exec python cli.py remove 12345
# Сообщение доставлено в blocked_products_topic [0]
# Сообщение '{'action': 'remove', 'product_id': '12345'}' отправлено в топик 'blocked_products_topic'
```

## Шаг 5. Настройте систему для хранения и поиска данных
* реализовано через [kafka.connect.file.FileStreamSinkConnector](.kafka/), данные читаются из топика shop-products и пишутся в файл /opt/data/products.txt
* запуск:
```bash 
docker compose --profile connect up -d
```
* регистрация и проверка:
```bash 
# Проверка, что Kafka Connect работает:
curl -s localhost:8083

# Проверка подключенных плагинов, убедиться, что присутствует org.apache.kafka.connect.file.FileStreamSinkConnector
curl localhost:8083/connector-plugins | jq .[].class | grep "org.apache.kafka.connect.file.FileStreamSinkConnector"

# Создание коннектора (POST)
docker exec -i kafka-connect bash -c 'curl -X POST -H "Content-Type: application/json" -d @/opt/data/file-sink-connector.json http://localhost:8083/connectors'

# Статус коннектора и задач:
curl -s http://localhost:8083/connectors/file-sink-connector/status | jq .
```

## Шаг 6. Настройте мониторинг Kafka
* запуск:
```bash 
docker compose --profile mon up -d
```
* проверка метрик prometheus
```bash
curl -s http://localhost:9090/metrics | head -n 50
```
* проверка дашборда графана
```bash
Grafana: http://localhost:3000 (admin/admin)
```

## Шаг 7. Оформите документацию
* выполнено!
* остановить всЁ:
```bash 
docker compose --profile all down
```