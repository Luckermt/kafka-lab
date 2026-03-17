import os
import json
from flask import Flask, request, jsonify
from confluent_kafka import Producer
import requests

app = Flask(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'data-events')
DATA_SERVICE_URL = os.getenv('DATA_SERVICE_URL', 'http://data-service:5000')

producer = Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS})

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

@app.route('/data', methods=['POST'])
def post_data():
    """Принимает новые данные и отправляет в Kafka"""
    data = request.get_json()
    if not data or 'type' not in data:
        return jsonify({'error': 'Missing type field'}), 400

    try:
        producer.produce(
            KAFKA_TOPIC,
            key=data['type'],
            value=json.dumps(data).encode('utf-8'),
            callback=delivery_report
        )
        producer.poll(1)
    except Exception as e:
        print(f"Kafka produce error: {e}")
        return jsonify({'error': 'Failed to send message'}), 500
    return jsonify({'status': 'accepted'}), 202

@app.route('/search')
def search():
    """Поиск через Data Service"""
    query = request.args.get('q', '')
    if not query:
        return jsonify({'error': 'Missing query parameter'}), 400
    resp = requests.get(f"{DATA_SERVICE_URL}/search", params={'q': query})
    return jsonify(resp.json()), resp.status_code

@app.route('/reports')
def reports():
    """Получение отчётов через Data Service"""
    report_type = request.args.get('type')
    if not report_type:
        return jsonify({'error': 'Missing report type'}), 400

    endpoints = {
        'top_posts': '/reports/top_posts',
        'daily_stats': '/reports/daily_stats',
        'avg_comments': '/reports/avg_comments'
    }
    if report_type not in endpoints:
        return jsonify({'error': 'Unknown report type'}), 400

    resp = requests.get(f"{DATA_SERVICE_URL}{endpoints[report_type]}")
    return jsonify(resp.json()), resp.status_code

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=False)