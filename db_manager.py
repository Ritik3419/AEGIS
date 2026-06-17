import os
import sqlite3
import json

def init_db(db_path="data/fraud_system.db"):
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS transactions_log (
                    transaction_id TEXT PRIMARY KEY,
                    timestamp TEXT,
                    cardholder TEXT,
                    card_brand TEXT,
                    card_number TEXT,
                    amount REAL,
                    merchant TEXT,
                    location TEXT,
                    features_json TEXT,
                    risk_score REAL,
                    anomaly_score REAL,
                    prediction INTEGER,
                    audit_status TEXT DEFAULT 'Unreviewed',
                    analyst_notes TEXT DEFAULT NULL
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT UNIQUE,
                    password_hash TEXT
                )
            """)
            
            # Seed default admin account if not already present
            cursor = conn.cursor()
            cursor.execute("SELECT 1 FROM users WHERE username = 'admin'")
            if not cursor.fetchone():
                import hashlib
                admin_pass_hash = hashlib.sha256("password123".encode()).hexdigest()
                conn.execute(
                    "INSERT INTO users (username, password_hash) VALUES ('admin', ?)",
                    (admin_pass_hash,)
                )
                print("[Database] Default admin account seeded successfully.")
                
        print(f"[Database] SQLite DB initialized at {db_path}")
    except Exception as e:
        print(f"[Database Error] Initialization failed: {e}")
    finally:
        conn.close()

def insert_transactions_batch(db_path, tx_list):
    if not tx_list:
        return
        
    rows = []
    for tx in tx_list:
        feature_keys = [f"V{i}" for i in range(1, 29)] + ["Amount"]
        features = {k: tx[k] for k in feature_keys if k in tx}
        features_json = json.dumps(features)
        
        rows.append((
            tx["transaction_id"],
            tx["timestamp"],
            tx["cardholder"],
            tx["card_brand"],
            tx["card_number"],
            float(tx["Amount"]),
            tx["merchant"],
            tx["location"],
            features_json,
            float(tx["risk_score"]),
            float(tx["anomaly_score"]),
            int(tx["prediction"]),
            tx.get("audit_status", "Unreviewed")
        ))
        
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            conn.executemany("""
                INSERT OR IGNORE INTO transactions_log (
                    transaction_id, timestamp, cardholder, card_brand, card_number,
                    amount, merchant, location, features_json, risk_score,
                    anomaly_score, prediction, audit_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, rows)
    except Exception as e:
        print(f"[Database Error] Batch insert failed: {e}")
    finally:
        conn.close()

def update_audit_status(db_path, tx_id, status, notes):
    conn = sqlite3.connect(db_path)
    try:
        with conn:
            conn.execute("""
                UPDATE transactions_log
                SET audit_status = ?, analyst_notes = ?
                WHERE transaction_id = ?
            """, (status, notes, tx_id))
        print(f"[Database] Transaction {tx_id} audited: status={status}")
        return True
    except Exception as e:
        print(f"[Database Error] Status update failed for {tx_id}: {e}")
        return False
    finally:
        conn.close()

def get_historical_stats(db_path):
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT 
                SUM(CASE WHEN prediction = 1 AND audit_status = 'Confirmed Fraud' THEN 1 ELSE 0 END) as tp,
                SUM(CASE WHEN prediction = 1 AND audit_status = 'False Positive' THEN 1 ELSE 0 END) as fp,
                SUM(CASE WHEN prediction = 0 AND audit_status = 'Confirmed Fraud' THEN 1 ELSE 0 END) as fn,
                SUM(CASE WHEN prediction = 0 AND audit_status = 'False Positive' THEN 1 ELSE 0 END) as tn
            FROM transactions_log
            WHERE audit_status IN ('Confirmed Fraud', 'False Positive')
        """)
        row = cursor.fetchone()
        
        tp = row[0] or 0
        fp = row[1] or 0
        fn = row[2] or 0
        tn = row[3] or 0
        
        total_audited = tp + fp + fn + tn
        
        precision = (tp / (tp + fp) * 100) if (tp + fp) > 0 else 100.0
        recall = (tp / (tp + fn) * 100) if (tp + fn) > 0 else 100.0
        accuracy = ((tp + tn) / total_audited * 100) if total_audited > 0 else 100.0
        
        return {
            "total_audited": total_audited,
            "confirmed_fraud": tp + fn,
            "false_positives": fp,
            "precision": round(precision, 1),
            "recall": round(recall, 1),
            "accuracy": round(accuracy, 1)
        }
    except Exception as e:
        print(f"[Database Error] Failed to aggregate metrics: {e}")
        return {
            "total_audited": 0,
            "confirmed_fraud": 0,
            "false_positives": 0,
            "precision": 100.0,
            "recall": 100.0,
            "accuracy": 100.0
        }
    finally:
        conn.close()

def get_historical_trends(db_path, days=30):
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        # Filter trends based on the specified day count
        cursor.execute("""
            SELECT date(timestamp), 
                   COUNT(*), 
                   SUM(CASE WHEN audit_status = 'Confirmed Fraud' THEN 1 ELSE 0 END) as true_positives,
                   SUM(CASE WHEN audit_status = 'False Positive' THEN 1 ELSE 0 END) as false_positives,
                   SUM(CASE WHEN prediction = 1 AND audit_status = 'Unreviewed' THEN 1 ELSE 0 END) as unreviewed_alerts,
                   SUM(CASE WHEN audit_status = 'Confirmed Fraud' THEN amount ELSE 0 END) as capital_defended
            FROM transactions_log
            WHERE timestamp >= date('now', ?)
            GROUP BY date(timestamp)
            ORDER BY date(timestamp) ASC;
        """, (f"-{days} days",))
        
        rows = cursor.fetchall()
        trends = []
        for row in rows:
            trends.append({
                "date": row[0],
                "total_volume": row[1] or 0,
                "true_positives": row[2] or 0,
                "false_positives": row[3] or 0,
                "unreviewed_alerts": row[4] or 0,
                "capital_defended": round(row[5] or 0.0, 2)
            })
        return trends
    except Exception as e:
        print(f"[Database Error] Failed to aggregate daily trends: {e}")
        return []
    finally:
        conn.close()

def verify_user_credentials(db_path, username, password):
    import hashlib
    pass_hash = hashlib.sha256(password.encode()).hexdigest()
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM users WHERE username = ? AND password_hash = ?", (username, pass_hash))
        row = cursor.fetchone()
        return row is not None
    except Exception as e:
        print(f"[Database Error] Verify user failed: {e}")
        return False
    finally:
        conn.close()

def execute_read_query(db_path, query):
    # Strict read-only query check
    forbidden = ["DROP", "DELETE", "UPDATE", "INSERT", "ALTER"]
    query_upper = query.upper()
    for word in forbidden:
        if word in query_upper:
            raise ValueError(f"Security Alert: Query contains forbidden keyword '{word}'")
            
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        
        # Format results as a list of dicts to preserve column schema context for Aegis model
        colnames = [desc[0] for desc in cursor.description] if cursor.description else []
        results = []
        for row in rows:
            results.append(dict(zip(colnames, row)))
        return results
    except Exception as e:
        print(f"[Database Error] execute_read_query failed: {e}")
        raise e
    finally:
        conn.close()
