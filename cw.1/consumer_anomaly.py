from kafka import KafkaConsumer
import json
from collections import defaultdict
from datetime import datetime, timedelta

# Inicjalizacja konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='anomaly-detector-group'
)

# Słownik przechowujący historię czasów transakcji dla każdego użytkownika
# user_windows['u01'] = [timestamp1, timestamp2, ...]
user_windows = defaultdict(list)

print("--- DETEKTOR ANOMALII: Prędkość transakcji (>3 w 60s) ---")

for message in consumer:
    tx = message.value
    user_id = tx['user_id']
    # Parsujemy czas transakcji z ISO formatu na obiekt datetime
    current_tx_time = datetime.fromisoformat(tx['timestamp'])
    
    # 1. Dodaj obecny czas do historii użytkownika
    user_windows[user_id].append(current_tx_time)
    
    # 2. Usuń stare wpisy (starsze niż 60 sekund od OBECNEJ transakcji)
    one_minute_ago = current_tx_time - timedelta(seconds=60)
    user_windows[user_id] = [t for t in user_windows[user_id] if t > one_minute_ago]
    
    # 3. Sprawdź warunek anomalii
    count = len(user_windows[user_id])
    if count > 3:
        print(f"  ANOMALIA! Użytkownik {user_id} wykonał {count} transakcje w ciągu minuty!")
        print(f"   Szczegóły ostatniej: {tx['tx_id']} | {tx['amount']} PLN | {tx['store']}")
    else:
        # Opcjonalne: wypisuj kropkę, żeby widzieć, że skrypt żyje
        print(".", end="", flush=True)