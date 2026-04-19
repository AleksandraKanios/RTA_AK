from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json
import os

# Inicjalizacja konsumenta
consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8')),
    auto_offset_reset='earliest',
    group_id='aggregator-group'
)

# Nasz "stan" (pamięć programu)
store_counts = Counter()        # Licznik wystąpień każdego sklepu
total_amounts = defaultdict(float) # Suma kwot dla każdego sklepu
msg_count = 0

print("--- Agregacja: Statystyki per sklep (raport co 10 wiadomości) ---")

for message in consumer:
    tx = message.value
    store = tx['store']
    amount = tx['amount']
    
    # Aktualizacja stanu
    store_counts[store] += 1
    total_amounts[store] += amount
    msg_count += 1
    
    # Co 10 wiadomości wyświetlamy raport
    if msg_count % 10 == 0:
        # Czyścimy ekran terminala (opcjonalne, dla czytelności)
        # os.system('clear') 
        
        print(f"\n[RAPORT] Przetworzono już {msg_count} transakcji:")
        print(f"{'Sklep':<12} | {'Liczba':<8} | {'Suma (PLN)':<12} | {'Średnia':<10}")
        print("-" * 55)
        
        # Sortujemy po nazwie sklepu, żeby tabela "nie skakała"
        for s in sorted(store_counts.keys()):
            count = store_counts[s]
            total = total_amounts[s]
            avg = total / count
            print(f"{s:<12} | {count:<8} | {total:>10.2f} | {avg:>10.2f}")