import os
import time
import random
import pandas as pd
from kafka_client import MockKafkaProducer

# Metadata pools for dashboard enrichment
NAMES = [
    "Alex Rivera", "Sophia Chen", "Marcus Vance", "Emma Lindqvist", 
    "Carlos Mendez", "Yuki Tanaka", "Amina Diop", "Liam Gallagher", 
    "Elena Petrova", "Zari Al-Fayed", "James O'Connor", "Chloe Laurent"
]

BRANDS = ["Visa", "Mastercard", "Amex", "Discover"]

LOCATIONS = [
    "New York, US", "London, UK", "Tokyo, JP", "Paris, FR", 
    "San Francisco, US", "Berlin, DE", "Sydney, AU", "Toronto, CA",
    "Mumbai, IN", "São Paulo, BR", "Dubai, AE", "Cape Town, ZA"
]

MERCHANTS = [
    "Amazon US", "Uber Ride", "Netflix Billing", "Starbucks Coffee", 
    "Apple Store", "Steam Games", "Chevron Gas", "McDonald's FastFood",
    "Delta Air Lines", "Target Retail", "Target Online", "BestBuy Tech"
]

SUSPICIOUS_MERCHANTS = [
    "Luxury Watches Inc", "CryptoSwap Pro", "HighStake Casino", 
    "Electronics DropShip", "Bulk Giftcards Online"
]

def simulate_stream(interval=0.5):
    print("Starting Transaction Producer...")
    
    if not os.path.exists("data/test.csv"):
        print("[Producer] Test data not found. Running training script first to generate it...")
        from train import train_model
        train_model()
        
    df_test = pd.read_csv("data/test.csv")
    print(f"[Producer] Loaded {len(df_test)} test records for replay.")
    
    producer = MockKafkaProducer(bootstrap_servers=["localhost:9092"])
    print("[Producer] Connected to mock Kafka broker at localhost:9092")
    
    tx_count = 0
    batch_size = 50
    batch = []
    
    # Loop infinitely over the test dataset
    try:
        while True:
            # Shuffle the dataset indices to make the replay less predictable
            shuffled_df = df_test.sample(frac=1.0).reset_index(drop=True)
            
            for _, row in shuffled_df.iterrows():
                tx_count += 1
                
                # Extract original features
                tx_data = row.to_dict()
                
                # Determine brand & card details
                brand = random.choice(BRANDS)
                if brand == "Amex":
                    card_num = f"xxxx-xxxxxx-{random.randint(10000, 99999)}"
                else:
                    card_num = f"xxxx-xxxx-xxxx-{random.randint(1000, 9999)}"
                    
                # Determine cardholder
                cardholder = random.choice(NAMES)
                
                # Determine location
                location = random.choice(LOCATIONS)
                
                # Determine merchant
                is_actual_fraud = int(tx_data.get("Class", 0))
                if is_actual_fraud:
                    # Fraudulent transactions often happen at high-risk merchants
                    merchant = random.choice(SUSPICIOUS_MERCHANTS)
                else:
                    merchant = random.choice(MERCHANTS)
                
                # Generate unique transaction ID
                tx_id = f"tx_{1000000 + tx_count}"
                
                # Attach aesthetic metadata
                tx_data["transaction_id"] = tx_id
                tx_data["timestamp"] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
                tx_data["cardholder"] = cardholder
                tx_data["card_brand"] = brand
                tx_data["card_number"] = card_num
                tx_data["location"] = location
                tx_data["merchant"] = merchant
                
                batch.append(tx_data)
                
                if len(batch) >= batch_size:
                    # Count actual fraud cases in this batch for logging
                    fraud_count = sum(1 for tx in batch if int(tx.get("Class", 0)) == 1)
                    fraud_label = f" [Contains {fraud_count} FRAUD outlier(s)]" if fraud_count > 0 else ""
                    print(f"[Producer] Sent batch of {len(batch)} transactions ({batch[0]['transaction_id']} to {batch[-1]['transaction_id']}){fraud_label}")
                    
                    # Send to Kafka Topic as a list batch
                    producer.send("transactions", batch)
                    batch = []
                    
                    # Sleep between events
                    time.sleep(interval)
                
    except KeyboardInterrupt:
        print("[Producer] Replay stopped by user.")
    finally:
        producer.close()

if __name__ == "__main__":
    # Configure stream delay (e.g. 0.5s)
    simulate_stream(interval=0.8)
