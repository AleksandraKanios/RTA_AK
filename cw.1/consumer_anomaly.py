from kafka import KafkaConsumer
import json
from collections import defaultdict
from datetime import datetime, timedelta

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='anomaly-detector-group'
)

user_windows = defaultdict(list)

print("DETEKTOR ANOMALII: Prędkość transakcji (>3 w 60s)")

for message in consumer:
    tx = message.value
    user_id = tx['user_id']
    current_tx_time = datetime.fromisoformat(tx['timestamp'])
    
    user_windows[user_id].append(current_tx_time)

    one_minute_ago = current_tx_time - timedelta(seconds=60)
    user_windows[user_id] = [t for t in user_windows[user_id] if t > one_minute_ago]
    
    count = len(user_windows[user_id])
    if count > 3:
        print(f"  ANOMALIA! Użytkownik {user_id} wykonał {count} transakcje w ciągu minuty!")
        print(f"   Szczegóły ostatniej: {tx['tx_id']} | {tx['amount']} PLN | {tx['store']}")
    else:
        # Opcjonalne: wypisuj kropkę, żeby widzieć, że skrypt żyje
        print(".", end="", flush=True)
