import os
import joblib
import pandas as pd
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score

def train_model():
    print("Loading datasets...")
    if not os.path.exists("data/train.csv"):
        print("Data files not found. Generating synthetic data first...")
        from generate_data import generate_synthetic_data
        generate_synthetic_data()
        
    train_df = pd.read_csv("data/train.csv")
    test_df = pd.read_csv("data/test.csv")
    
    # Feature columns: V1-V28 and Amount
    feature_cols = [f"V{i}" for i in range(1, 29)] + ["Amount"]
    
    X_train = train_df[feature_cols]
    y_train = train_df["Class"]
    
    X_test = test_df[feature_cols]
    y_test = test_df["Class"]
    
    # Standardize features
    print("Standardizing features...")
    scaler = StandardScaler()
    X_train_scaled = scaler.fit_transform(X_train)
    X_test_scaled = scaler.transform(X_test)
    
    # Train Isolation Forest
    # We estimate contamination to be around the true fraud ratio
    contamination_rate = 0.005
    print(f"Training Isolation Forest model (contamination={contamination_rate})...")
    model = IsolationForest(
        n_estimators=150,
        max_samples="auto",
        contamination=contamination_rate,
        random_state=42,
        n_jobs=-1
    )
    
    model.fit(X_train_scaled)
    
    # Evaluate model
    # IsolationForest predicts: 1 for normal, -1 for anomaly/fraud
    y_pred_train_raw = model.predict(X_train_scaled)
    y_pred_test_raw = model.predict(X_test_scaled)
    
    # Map predictions: 1 -> 0 (normal), -1 -> 1 (fraud)
    y_pred_train = np.where(y_pred_train_raw == -1, 1, 0)
    y_pred_test = np.where(y_pred_test_raw == -1, 1, 0)
    
    # Decision function values (anomaly scores, lower = more anomalous)
    scores_train = -model.decision_function(X_train_scaled)
    scores_test = -model.decision_function(X_test_scaled)
    
    print("\n--- Training Set Evaluation ---")
    print(classification_report(y_train, y_pred_train))
    
    print("\n--- Test Set Evaluation ---")
    print(classification_report(y_test, y_pred_test))
    
    print("Confusion Matrix (Test Set):")
    print(confusion_matrix(y_test, y_pred_test))
    
    auc_score = roc_auc_score(y_test, scores_test)
    print(f"\nROC-AUC Score (Test Set): {auc_score:.4f}")
    
    # Save model files
    os.makedirs("models", exist_ok=True)
    joblib.dump(model, "models/model.joblib")
    joblib.dump(scaler, "models/scaler.joblib")
    print("\nModel and scaler successfully saved to 'models/' directory.")

if __name__ == "__main__":
    train_model()
