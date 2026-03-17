import os
import json
import threading
import time
from datetime import datetime
from flask import Flask, request, jsonify
from confluent_kafka import Consumer, KafkaError
from sqlalchemy import create_engine, Column, Integer, String, DateTime, func, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

app = Flask(__name__)

DB_HOST = os.getenv('DB_HOST', 'postgres')
DB_PORT = os.getenv('DB_PORT', '5432')
DB_USER = os.getenv('DB_USER', 'appuser')
DB_PASSWORD = os.getenv('DB_PASSWORD', 'apppass')
DB_NAME = os.getenv('DB_NAME', 'appdb')
DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

class Post(Base):
    __tablename__ = 'posts'
    id = Column(Integer, primary_key=True)
    title = Column(String, nullable=False)
    content = Column(String, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

class Comment(Base):
    __tablename__ = 'comments'
    id = Column(Integer, primary_key=True)
    post_id = Column(Integer, nullable=False)
    content = Column(String, nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)

Base.metadata.create_all(engine)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'data-events')

def kafka_consumer_loop():
    while True:
        try:
            conf = {
                'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
                'group.id': 'data-service-group',
                'auto.offset.reset': 'earliest',
                'enable.auto.commit': True
            }
            consumer = Consumer(conf)
            consumer.subscribe([KAFKA_TOPIC])
            print("Kafka consumer subscribed successfully")
            break
        except Exception as e:
            print(f"Failed to connect to Kafka: {e}. Retrying in 5 seconds...")
            time.sleep(5)

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Consumer error: {msg.error()}")
                continue

        raw_value = msg.value()
        print(f"--- Received message ---")
        print(f"Key: {msg.key()}")
        print(f"Raw value type: {type(raw_value)}, length: {len(raw_value) if raw_value else 0}")
        if raw_value:
            print(f"Raw value (first 100 bytes): {raw_value[:100]}")

        try:
            if not raw_value:
                print("Empty message, skipping")
                continue

            value = json.loads(raw_value.decode('utf-8'))
            print(f"Parsed value: {value}")

            with SessionLocal() as session:
                if value['type'] == 'post':
                    post = Post(title=value['data']['title'], content=value['data']['content'])
                    session.add(post)
                elif value['type'] == 'comment':
                    comment = Comment(
                        post_id=value['data']['post_id'],
                        content=value['data']['content']
                    )
                    session.add(comment)
                session.commit()
                print("Data saved to database")
        except json.JSONDecodeError as e:
            print(f"JSON decode error: {e}. Skipping message.")
        except KeyError as e:
            print(f"Missing key in message: {e}. Skipping.")
        except Exception as e:
            print(f"Unexpected error: {e}. Skipping.")

    consumer.close()

thread = threading.Thread(target=kafka_consumer_loop, daemon=True)
thread.start()

@app.route('/search', methods=['GET'])
def search():
    query = request.args.get('q', '')
    if not query:
        return jsonify([])

    with SessionLocal() as session:
        posts = session.query(Post).filter(
            (Post.title.ilike(f'%{query}%')) | (Post.content.ilike(f'%{query}%'))
        ).all()
        comments = session.query(Comment).filter(Comment.content.ilike(f'%{query}%')).all()

    results = []
    for p in posts:
        results.append({
            'type': 'post',
            'id': p.id,
            'title': p.title,
            'content': p.content,
            'created_at': p.created_at.isoformat()
        })
    for c in comments:
        results.append({
            'type': 'comment',
            'id': c.id,
            'post_id': c.post_id,
            'content': c.content,
            'created_at': c.created_at.isoformat()
        })
    return jsonify(results)

@app.route('/reports/top_posts')
def top_posts():
    with SessionLocal() as session:
        result = session.execute(
            text("""
                SELECT p.id, p.title, COUNT(c.id) AS comment_count
                FROM posts p
                LEFT JOIN comments c ON p.id = c.post_id
                GROUP BY p.id
                ORDER BY comment_count DESC
                LIMIT 10
            """)
        ).fetchall()
    return jsonify([{'id': r[0], 'title': r[1], 'comment_count': r[2]} for r in result])

@app.route('/reports/daily_stats')
def daily_stats():
    with SessionLocal() as session:
        posts_by_day = session.execute(
            text("""
                SELECT DATE(created_at) AS day, COUNT(*) AS count
                FROM posts
                WHERE created_at >= CURRENT_DATE - INTERVAL '30 days'
                GROUP BY day
                ORDER BY day
            """)
        ).fetchall()
        comments_by_day = session.execute(
            text("""
                SELECT DATE(created_at) AS day, COUNT(*) AS count
                FROM comments
                WHERE created_at >= CURRENT_DATE - INTERVAL '30 days'
                GROUP BY day
                ORDER BY day
            """)
        ).fetchall()

    days = set([r[0] for r in posts_by_day] + [r[0] for r in comments_by_day])
    stats = []
    for day in sorted(days):
        stats.append({
            'day': day.isoformat(),
            'posts': next((r[1] for r in posts_by_day if r[0] == day), 0),
            'comments': next((r[1] for r in comments_by_day if r[0] == day), 0)
        })
    return jsonify(stats)

@app.route('/reports/avg_comments')
def avg_comments():
    with SessionLocal() as session:
        result = session.execute(
            text("""
                SELECT AVG(comment_count) FROM (
                    SELECT p.id, COUNT(c.id) AS comment_count
                    FROM posts p
                    LEFT JOIN comments c ON p.id = c.post_id
                    GROUP BY p.id
                ) AS counts
            """)
        ).scalar()
    return jsonify({'average_comments_per_post': float(result) if result else 0})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)