import json
import random
from datetime import datetime, timedelta

stores = ["Warsaw", "Krakow", "Gdansk", "Wroclaw"]
categories = ["electronics", "clothing", "food", "books"]
users = [f"u{i:02d}" for i in range(1, 21)]

start_time = datetime(2026, 1, 1, 8, 0, 0)

import os
os.makedirs("data", exist_ok=True)

with open("data/transactions_10k.jsonl", "w") as f:
    for i in range(1, 10001):
        seconds_offset = random.randint(0, 3 * 3600)
        ts = start_time + timedelta(seconds=seconds_offset)
        record = {
            "tx_id": f"TX{i:05d}",
            "user_id": random.choice(users),
            "amount": round(random.uniform(5.0, 5000.0), 2),
            "store": random.choice(stores),
            "category": random.choice(categories),
            "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S")
        }
        f.write(json.dumps(record) + "\n")

print("Done — 10,000 transactions saved to data/transactions_10k.jsonl")
