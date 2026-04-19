from kafka import KafkaConsumer
from collections import defaultdict
import json

# Inicjalizacja konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='stats-category-group'
)

# Nasz stan: słownik przechowujący statystyki dla każdej kategorii
# Struktura: stats[kategoria] = {count, total, min, max}
category_stats = defaultdict(lambda: {'count': 0, 'total': 0.0, 'min': float('inf'), 'max': 0.0})
msg_count = 0

print("--- Zadanie 4.2: Statystyki per kategoria (raport co 10 wiadomości) ---")

for message in consumer:
    tx = message.value
    cat = tx['category']
    amt = tx['amount']
    
    # Aktualizacja stanu dla konkretnej kategorii
    s = category_stats[cat]
    s['count'] += 1
    s['total'] += amt
    if amt < s['min']: s['min'] = amt
    if amt > s['max']: s['max'] = amt
    
    msg_count += 1
    
    # Co 10 wiadomości wyświetlamy tabelę
    if msg_count % 10 == 0:
        print(f"\n[STATYSTYKI KATEGORII] Sumarycznie wiadomości: {msg_count}")
        print(f"{'Kategoria':<15} | {'Liczba':<6} | {'Suma':<10} | {'Min':<8} | {'Max':<8}")
        print("-" * 60)
        
        for c_name in sorted(category_stats.keys()):
            st = category_stats[c_name]
            print(f"{c_name:<15} | {st['count']:<6} | {st['total']:>10.2f} | {st['min']:>8.2f} | {st['max']:>8.2f}")