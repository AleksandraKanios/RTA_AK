import json, os, random, time
from datetime import datetime

output_dir = "data/stream"
os.makedirs(output_dir, exist_ok=True)

sklepy = ['Warszawa', 'Kraków', 'Gdańsk', 'Wrocław']
kategorie = ['elektronika', 'odzież', 'żywność', 'książki']

def generate_transaction():
    return {
        'tx_id': f'TX{random.randint(1000,9999)}',
        'user_id': f'u{random.randint(1,20):02d}',
        'amount': round(random.uniform(5.0, 5000.0), 2),
        'store': random.choice(sklepy),
        'category': random.choice(kategorie),
        'timestamp': datetime.now().isoformat(),
    }

print("Uruchamiam nowy generator (10 transakcji co 5 sekund)...")

# Symulacja strumienia plików
while True:
    # ZMIANA: range(10) zamiast range(2)
    batch = [generate_transaction() for _ in range(10)]
    filename = f"{output_dir}/events_{int(time.time())}.json"
    
    with open(filename, "w") as f:
        for e in batch:
            f.write(json.dumps(e) + "\n")
            
    print(f"Zapisano: {filename} (10 transakcji)")
    time.sleep(5)
