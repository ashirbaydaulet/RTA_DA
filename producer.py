{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "43687331-642c-4e63-9d27-6c40443b9fbb",
   "metadata": {},
   "outputs": [],
   "source": []
  },
  {
   "cell_type": "code",
   "execution_count": 1,
   "id": "b894db4e-7552-48da-9108-75641588b063",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "Writing producer.py\n"
     ]
    }
   ],
   "source": [
    "%%file producer.py\n",
    "from kafka import KafkaProducer\n",
    "import json, random, time\n",
    "from datetime import datetime\n",
    "\n",
    "producer = KafkaProducer(\n",
    "    bootstrap_servers='broker:9092',\n",
    "    value_serializer=lambda v: json.dumps(v).encode('utf-8')\n",
    ")\n",
    "\n",
    "def generate_transaction(i):\n",
    "    return {\n",
    "        'tx_id': f'TX{i:04d}',\n",
    "        'user_id': f'u{random.randint(1, 20):02d}',\n",
    "        'amount': round(random.uniform(5.0, 5000.0), 2),\n",
    "        'store': random.choice(['Warsaw', 'Krakow', 'Gdansk', 'Wroclaw']),\n",
    "        'category': random.choice(['electronics', 'clothing', 'food', 'books']),\n",
    "        'timestamp': datetime.now().isoformat()\n",
    "    }\n",
    "\n",
    "for i in range(1, 51):\n",
    "    tx = generate_transaction(i)\n",
    "    producer.send('transactions', value=tx)\n",
    "    print(f\"Sent: {tx}\")\n",
    "    time.sleep(1)\n",
    "\n",
    "producer.flush()\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 2,
   "id": "7d554e16-de1d-4cef-a1bc-99def45df512",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "Writing consumer_filter.py\n"
     ]
    }
   ],
   "source": [
    "%%file consumer_filter.py\n",
    "from kafka import KafkaConsumer\n",
    "import json\n",
    "\n",
    "consumer = KafkaConsumer(\n",
    "    'transactions',\n",
    "    bootstrap_servers='broker:9092',\n",
    "    auto_offset_reset='earliest',\n",
    "    group_id='filter-group',\n",
    "    value_deserializer=lambda x: json.loads(x.decode('utf-8'))\n",
    ")\n",
    "\n",
    "print(\"Listening for large transactions (amount > 1000)...\")\n",
    "\n",
    "for message in consumer:\n",
    "    tx = message.value\n",
    "    if tx['amount'] > 1000:\n",
    "        print(f\"ALERT: {tx['tx_id']} | {tx['amount']} PLN | {tx['store']} | {tx['category']}\")"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 3,
   "id": "5704cb7e-d63e-4646-90a7-bf442a9910fe",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "Writing consumer_enrich.py\n"
     ]
    }
   ],
   "source": [
    "%%file consumer_enrich.py\n",
    "from kafka import KafkaConsumer\n",
    "import json\n",
    "\n",
    "consumer = KafkaConsumer(\n",
    "    'transactions',\n",
    "    bootstrap_servers='broker:9092',\n",
    "    auto_offset_reset='earliest',\n",
    "    group_id='enrich-group',\n",
    "    value_deserializer=lambda x: json.loads(x.decode('utf-8'))\n",
    ")\n",
    "\n",
    "for message in consumer:\n",
    "    tx = message.value\n",
    "    if tx['amount'] > 3000:\n",
    "        tx['risk_level'] = 'HIGH'\n",
    "    elif tx['amount'] > 1000:\n",
    "        tx['risk_level'] = 'MEDIUM'\n",
    "    else:\n",
    "        tx['risk_level'] = 'LOW'\n",
    "    print(tx)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 4,
   "id": "8542f3dc-5ed3-48a2-a378-d264886c5680",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "Writing consumer_count.py\n"
     ]
    }
   ],
   "source": [
    "%%file consumer_count.py\n",
    "from kafka import KafkaConsumer\n",
    "from collections import Counter\n",
    "import json\n",
    "\n",
    "consumer = KafkaConsumer(\n",
    "    'transactions',\n",
    "    bootstrap_servers='broker:9092',\n",
    "    auto_offset_reset='earliest',\n",
    "    group_id='count-group',\n",
    "    value_deserializer=lambda x: json.loads(x.decode('utf-8'))\n",
    ")\n",
    "\n",
    "store_counts = Counter()\n",
    "total_amount = {}\n",
    "msg_count = 0\n",
    "\n",
    "for message in consumer:\n",
    "    tx = message.value\n",
    "    store = tx['store']\n",
    "    store_counts[store] += 1\n",
    "    total_amount[store] = total_amount.get(store, 0) + tx['amount']\n",
    "    msg_count += 1\n",
    "\n",
    "    if msg_count % 10 == 0:\n",
    "        print(f\"\\n--- Summary after {msg_count} messages ---\")\n",
    "        print(f\"{'Store':<12} {'Count':>6} {'Total':>10} {'Avg':>10}\")\n",
    "        for s, cnt in store_counts.items():\n",
    "            avg = total_amount[s] / cnt\n",
    "            print(f\"{s:<12} {cnt:>6} {total_amount[s]:>10.2f} {avg:>10.2f}\")"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 5,
   "id": "ba1afdcc-106a-454c-95f7-5442639d2b38",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "Writing consumer_velocity.py\n"
     ]
    }
   ],
   "source": [
    "%%file consumer_velocity.py\n",
    "from kafka import KafkaConsumer\n",
    "from collections import defaultdict\n",
    "from datetime import datetime\n",
    "import json\n",
    "\n",
    "consumer = KafkaConsumer(\n",
    "    'transactions',\n",
    "    bootstrap_servers='broker:9092',\n",
    "    auto_offset_reset='earliest',\n",
    "    group_id='velocity-group',\n",
    "    value_deserializer=lambda x: json.loads(x.decode('utf-8'))\n",
    ")\n",
    "\n",
    "user_timestamps = defaultdict(list)\n",
    "\n",
    "print(\"Monitoring for velocity anomalies...\")\n",
    "\n",
    "for message in consumer:\n",
    "    tx = message.value\n",
    "    user_id = tx['user_id']\n",
    "    now = datetime.fromisoformat(tx['timestamp'])\n",
    "\n",
    "    user_timestamps[user_id].append(now)\n",
    "    user_timestamps[user_id] = [\n",
    "        t for t in user_timestamps[user_id]\n",
    "        if (now - t).total_seconds() <= 60\n",
    "    ]\n",
    "\n",
    "    count = len(user_timestamps[user_id])\n",
    "    if count > 3:\n",
    "        print(f\"VELOCITY ALERT: {user_id} made {count} transactions in 60s! \"\n",
    "              f\"Latest: {tx['tx_id']} | {tx['amount']} PLN | {tx['store']}\")"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": null,
   "id": "f3500599-f472-4047-a395-08b1ec035f77",
   "metadata": {},
   "outputs": [],
   "source": []
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3 (ipykernel)",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.11.10"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
