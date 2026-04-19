from kafka import KafkaConsumer
import json

# Inicjalizacja konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='latest',
    group_id='enricher-group' 
)

print("--- Wzbogacanie transakcji o poziom ryzyka ---")

for message in consumer:
    tx = message.value
    
    # Logika wzbogacania (Zadanie 3.2)
    amount = tx['amount']
    if amount > 3000:
        tx['risk_level'] = 'HIGH'
    elif amount > 1000:
        tx['risk_level'] = 'MEDIUM'
    else:
        tx['risk_level'] = 'LOW'
    
    print(f"ID: {tx['tx_id']} | Kwota: {tx['amount']:>8.2f} | RYZYKO: {tx['risk_level']}")