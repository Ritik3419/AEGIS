import os
import numpy as np
import pandas as pd

def generate_synthetic_data(num_samples=20000, fraud_ratio=0.005, random_state=42):
    np.random.seed(random_state)
    os.makedirs("data", exist_ok=True)
    
    n_fraud = int(num_samples * fraud_ratio)
    n_normal = num_samples - n_fraud
    
    # Generate Normal Transactions (Class 0)
    # V1 to V28: centered around 0 with small variance
    V_normal = np.random.normal(loc=0.0, scale=1.0, size=(n_normal, 28))
    # Amount: lognormal distributed (most transactions are small, some are larger)
    amount_normal = np.random.lognormal(mean=3.5, sigma=1.0, size=n_normal)
    # Time: linear progression with noise
    time_normal = np.linspace(0, 86400, n_normal) + np.random.normal(0, 10, n_normal)
    
    df_normal = pd.DataFrame(V_normal, columns=[f"V{i}" for i in range(1, 29)])
    df_normal["Amount"] = amount_normal
    df_normal["Time"] = time_normal
    df_normal["Class"] = 0
    
    # Generate Fraudulent Transactions (Class 1)
    # V1 to V28: shifted means and higher variance (anomalous)
    V_fraud = np.random.normal(loc=1.5, scale=2.5, size=(n_fraud, 28))
    # Some features can be highly negative
    V_fraud[:, :5] = np.random.normal(loc=-3.0, scale=3.0, size=(n_fraud, 5))
    # Amount: tends to be larger on average
    amount_fraud = np.random.lognormal(mean=5.5, sigma=1.2, size=n_fraud)
    # Time: distributed throughout the day
    time_fraud = np.random.uniform(0, 86400, n_fraud)
    
    df_fraud = pd.DataFrame(V_fraud, columns=[f"V{i}" for i in range(1, 29)])
    df_fraud["Amount"] = amount_fraud
    df_fraud["Time"] = time_fraud
    df_fraud["Class"] = 1
    
    # Combine and shuffle
    df = pd.concat([df_normal, df_fraud], ignore_index=True)
    df = df.sample(frac=1.0, random_state=random_state).reset_index(drop=True)
    
    # Sort Time
    df = df.sort_values("Time").reset_index(drop=True)
    
    # Split: 80% train, 20% test
    train_size = int(len(df) * 0.8)
    train_df = df.iloc[:train_size]
    test_df = df.iloc[train_size:]
    
    train_df.to_csv("data/train.csv", index=False)
    test_df.to_csv("data/test.csv", index=False)
    
    print(f"Dataset generated and saved to 'data/':")
    print(f"  Total samples: {len(df)}")
    print(f"  Normal: {len(df_normal)} ({100*n_normal/len(df):.2f}%)")
    print(f"  Fraudulent: {len(df_fraud)} ({100*n_fraud/len(df):.2f}%)")
    print(f"  Train set: {len(train_df)} rows")
    print(f"  Test set: {len(test_df)} rows")

if __name__ == "__main__":
    generate_synthetic_data()
