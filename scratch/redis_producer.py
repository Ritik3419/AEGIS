import os
import sys
import time
import json
import random
import pandas as pd
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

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

def simulate_redis_stream(interval=1.0):
    print(f"Starting Redis Transaction Producer. Connecting to: {REDIS_URL}")
    
    if not os.path.exists("data/test.csv"):
        print("[Producer] Test data not found. Please run main.py or training pipeline first.")
        sys.exit(1)
        
    df_test = pd.read_csv("data/test.csv")
    print(f"[Producer] Loaded {len(df_test)} test records for replay.")
    
    tx_count = 0
    batch_size = 50
    batch = []
    
    # Establish connection to Redis
    r = None
    while r is None:
        try:
            r = redis.from_url(REDIS_URL, decode_responses=True)
            r.ping()
            print("[Producer] Connected to Redis successfully!")
        except Exception as e:
            print(f"[Producer Error] Connection failed: {e}. Retrying in 5 seconds...")
            r = None
            time.sleep(5)
            
    # Loop infinitely over the test dataset
    try:
        while True:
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
                    
                cardholder = random.choice(NAMES)
                location = random.choice(LOCATIONS)
                
                is_actual_fraud = int(tx_data.get("Class", 0))
                if is_actual_fraud:
                    merchant = random.choice(SUSPICIOUS_MERCHANTS)
                else:
                    merchant = random.choice(MERCHANTS)
                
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
                    fraud_count = sum(1 for tx in batch if int(tx.get("Class", 0)) == 1)
                    
                    try:
                        # Publish batch to Redis channel
                        payload_str = json.dumps(batch)
                        r.publish("aegis_transactions", payload_str)
                        print(f"[Producer] Published batch of {len(batch)} transactions [Contains {fraud_count} FRAUD outlier(s)]")
                    except Exception as e:
                        print(f"[Producer Error] Publish failed: {e}. Reconnecting...")
                        r = None
                        while r is None:
                            try:
                                r = redis.from_url(REDIS_URL, decode_responses=True)
                                r.ping()
                                print("[Producer] Reconnected to Redis successfully!")
                            except Exception as rc_err:
                                print(f"[Producer Error] Reconnection failed: {rc_err}. Retrying in 5 seconds...")
                                r = None
                                time.sleep(5)
                                
                    batch = []
                    time.sleep(interval)
                    
    except KeyboardInterrupt:
        print("[Producer] Stopping simulation.")

if __name__ == "__main__":
    simulate_redis_stream()
