## Kafka Lab: API + Data Services

Проект демонстрирует микросервисную архитектуру с использованием Apache Kafka для асинхронной передачи данных, PostgreSQL для хранения и двух сервисов на Flask, взаимодействующих через HTTP и Kafka.

## Архитектура

    api-service – внешний HTTP API (порт 8080):

        принимает новые записи (посты/комментарии) и отправляет их в Kafka;

        проксирует запросы поиска и отчётов к data-service.

    data-service – внутренний сервис (порт 5001):

        фоновый Kafka consumer сохраняет данные из топика в PostgreSQL;

        предоставляет эндпоинты для поиска и агрегации отчётов.

    Kafka + ZooKeeper – брокер сообщений.

    PostgreSQL – база данных для хранения постов и комментариев.

    Kafdrop – веб-интерфейс для мониторинга Kafka.

Все компоненты запускаются через Docker Compose.
## Требования

    Docker и Docker Compose (версия 3.8+)

    Порт 8080, 5432, 9000, 9092 не заняты (можно изменить в .env)

## Быстрый старт

    Клонируйте репозиторий (или скопируйте файлы).

    Создайте файл .env в корне проекта со следующим содержимым (при необходимости измените пароли и порты):

env
```
# Kafka
KAFKA_BROKER_ID=1
KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092

# PostgreSQL
POSTGRES_USER=appuser
POSTGRES_PASSWORD=apppass
POSTGRES_DB=appdb

# Порты сервисов
DATA_SERVICE_PORT=5000
API_SERVICE_PORT=5000
KAFDROP_PORT=9000

# Топик Kafka
KAFKA_TOPIC=data-events

```
    Запустите все сервисы:

docker-compose up -d

    Проверьте, что все контейнеры запущены:

docker-compose ps

    Откройте Kafdrop для просмотра топиков

## Использование API

API доступен на http://localhost:8080. Все запросы и ответы в формате JSON.
1. Добавление данных (POST /data)

Пост:

curl -X POST http://localhost:8080/data \
  -H "Content-Type: application/json" \
  -d '{"type":"post","data":{"title":"Заголовок","content":"Текст поста"}}'

Комментарий:

curl -X POST http://localhost:8080/data \
  -H "Content-Type: application/json" \
  -d '{"type":"comment","data":{"post_id":1,"content":"Текст комментария"}}'

Ответ: 202 Accepted (данные приняты, отправлены в Kafka).

2. Поиск (GET /search?q=...)

curl "http://localhost:8080/search?q=python"

Возвращает массив объектов с полями type (post/comment), id, content, created_at и др.

Пример ответа:
json

[
  {
    "type": "post",
    "id": 1,
    "title": "Введение в Python",
    "content": "Python — интерпретируемый язык...",
    "created_at": "2025-03-18T10:15:00"
  }
]

3. Отчёты (GET /reports?type=...)

Доступны три типа отчётов:

    top_posts – топ-10 постов по количеству комментариев.

    daily_stats – статистика постов и комментариев за последние 30 дней (по дням).

    avg_comments – среднее количество комментариев на пост.

Пример:
bash

curl "http://localhost:8080/reports?type=top_posts"

json

[
  {"id": 1, "title": "Заголовок", "comment_count": 5}
]


## Замечания

    Data-service автоматически создаёт таблицы posts и comments при первом запуске.

    Kafka consumer в data-service работает в фоновом потоке и автоматически переподключается при ошибках.