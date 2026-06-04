from kafka import KafkaConsumer
from collections import defaultdict
from datetime import datetime
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest',
    group_id='velocity-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

user_timestamps = defaultdict(list)

print("Monitoring for velocity anomalies...")

for message in consumer:
    tx = message.value
    user_id = tx['user_id']
    now = datetime.fromisoformat(tx['timestamp'])

    user_timestamps[user_id].append(now)
    user_timestamps[user_id] = [
        t for t in user_timestamps[user_id]
        if (now - t).total_seconds() <= 60
    ]

    count = len(user_timestamps[user_id])
    if count > 3:
        print(f"VELOCITY ALERT: {user_id} made {count} transactions in 60s! "
              f"Latest: {tx['tx_id']} | {tx['amount']} PLN | {tx['store']}")
