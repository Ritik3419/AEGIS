import os
import sqlite3
import json
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score

def generate_and_train(num_samples=20000, fraud_ratio=0.005, random_state=42):
    print("--- [ML Training Pipeline] Starting ---")
    np.random.seed(random_state)
    os.makedirs("data", exist_ok=True)
    os.makedirs("models", exist_ok=True)
    
    train_path = "data/train.csv"
    test_path = "data/test.csv"
    
    # 1. Load or Generate Synthetic Data
    if os.path.exists(train_path) and os.path.exists(test_path):
        print("Loading existing base synthetic datasets...")
        train_df = pd.read_csv(train_path)
        test_df = pd.read_csv(test_path)
    else:
        print("Base synthetic datasets not found. Generating new ones...")
        n_fraud = int(num_samples * fraud_ratio)
        n_normal = num_samples - n_fraud
        
        # Generate Synthetic Normal Transactions (Class 0)
        V_normal = np.random.normal(loc=0.0, scale=1.0, size=(n_normal, 28))
        amount_normal = np.random.lognormal(mean=3.5, scale=1.0, size=n_normal)
        time_normal = np.linspace(0, 86400, n_normal) + np.random.normal(0, 10, n_normal)
        
        df_normal = pd.DataFrame(V_normal, columns=[f"V{i}" for i in range(1, 29)])
        df_normal["Amount"] = amount_normal
        df_normal["Time"] = time_normal
        df_normal["Class"] = 0
        
        # Generate Synthetic Fraudulent Transactions (Class 1)
        V_fraud = np.random.normal(loc=1.5, scale=2.5, size=(n_fraud, 28))
        V_fraud[:, :5] = np.random.normal(loc=-3.0, scale=3.0, size=(n_fraud, 5))
        amount_fraud = np.random.lognormal(mean=5.5, scale=1.2, size=n_fraud)
        time_fraud = np.random.uniform(0, 86400, n_fraud)
        
        df_fraud = pd.DataFrame(V_fraud, columns=[f"V{i}" for i in range(1, 29)])
        df_fraud["Amount"] = amount_fraud
        df_fraud["Time"] = time_fraud
        df_fraud["Class"] = 1
        
        df = pd.concat([df_normal, df_fraud], ignore_index=True)
        df = df.sample(frac=1.0, random_state=random_state).reset_index(drop=True)
        df = df.sort_values("Time").reset_index(drop=True)
        
        train_size = int(len(df) * 0.8)
        train_df = df.iloc[:train_size].copy()
        test_df = df.iloc[train_size:].copy()
        
        train_df.to_csv(train_path, index=False)
        test_df.to_csv(test_path, index=False)
        print(f"Base data saved to 'data/': Train={len(train_df)} rows, Test={len(test_df)} rows")

    # 2. Load human-audited labels from SQLite DB
    db_path = "data/fraud_system.db"
    audited_rows = []
    
    if os.path.exists(db_path):
        print(f"Connecting to SQLite database at {db_path} to retrieve human audits...")
        try:
            conn = sqlite3.connect(db_path)
            cursor = conn.cursor()
            cursor.execute("""
                SELECT features_json, audit_status 
                FROM transactions_log 
                WHERE audit_status IN ('Confirmed Fraud', 'False Positive')
            """)
            rows = cursor.fetchall()
            conn.close()
            
            print(f"Found {len(rows)} human-audited records in database.")
            
            for features_json, audit_status in rows:
                features = json.loads(features_json)
                feature_keys = [f"V{i}" for i in range(1, 29)] + ["Amount"]
                row_dict = {}
                for k in feature_keys:
                    row_dict[k] = features.get(k, 0.0)
                
                row_dict["Class"] = 1 if audit_status == "Confirmed Fraud" else 0
                audited_rows.append(row_dict)
                
        except Exception as e:
            print(f"Error querying SQLite database: {e}")
    else:
        print("No SQLite database found. Retraining only on base synthetic data.")

    # 3. Combine base training data with human audits (Active Learning)
    if audited_rows:
        audited_df = pd.DataFrame(audited_rows)
        print(f"Combining base synthetic data ({len(train_df)} rows) with audited feedback ({len(audited_df)} rows)...")
        train_df = pd.concat([train_df, audited_df], ignore_index=True)

    # 4. Preprocessing & Standardization
    feature_cols = [f"V{i}" for i in range(1, 29)] + ["Amount"]
    X_train = train_df[feature_cols]
    y_train = train_df["Class"]
    X_test = test_df[feature_cols]
    y_test = test_df["Class"]
    
    print("Standardizing transaction features...")
    scaler = StandardScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)
    
    # 5. Fit Supervised RandomForestClassifier
    print("Training RandomForestClassifier...")
    model = RandomForestClassifier(
        n_estimators=100,
        random_state=random_state,
        class_weight="balanced",
        n_jobs=-1
    )
    model.fit(X_train_scaled, y_train)
    
    # 6. Evaluate Model
    y_pred_test = model.predict(X_test_scaled)
    # Estimate anomaly scores as fraud class probability
    scores_test = model.predict_proba(X_test_scaled)[:, 1]
    
    print("\n--- Test Set Classification Evaluation ---")
    print(classification_report(y_test, y_pred_test))
    print("Confusion Matrix (Test Set):")
    print(confusion_matrix(y_test, y_pred_test))
    
    auc_score = roc_auc_score(y_test, scores_test)
    print(f"ROC-AUC Score: {auc_score:.4f}")
    
    # 7. Save Model & Scaler Artifacts
    joblib.dump(model, "models/model.joblib")
    joblib.dump(scaler, "models/scaler.joblib")
    print("\nSerialized RandomForest model and scaler written to 'models/' directory.")
    print("--- [ML Training Pipeline] Completed Successfully ---")

if __name__ == "__main__":
    generate_and_train()
