from kafka import KafkaConsumer
import json

# Inicjalizacja konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest' 
)

print("--- Nasłuchuję na DUŻE transakcje (amount > 3000) ---")

for message in consumer:
    tx = message.value
    # Zadanie 3.1: Filtrowanie
    if tx['amount'] > 3000:
        print(f" ALERT: {tx['tx_id']} | {tx['amount']:>8.2f} PLN | {tx['store']:10} | {tx['category']}")