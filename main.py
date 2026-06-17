import os
import sys
import json
import asyncio
import joblib
import numpy as np
import warnings
import hmac
import hashlib
import base64
import dotenv
import operator
import re
import random
from typing import List, Dict, Any
from google import genai
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, HTTPException, status, Response, Request
from fastapi.responses import HTMLResponse, FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
import db_manager
import redis.asyncio as aioredis

warnings.filterwarnings("ignore", category=UserWarning)

DB_PATH = "data/fraud_system.db"

# Global states
active_connections = set()
transaction_history = []
max_history = 50

# Rule Engine structures
active_rules = []
OPERATIONS = {
    ">": operator.gt,
    "<": operator.lt,
    "==": operator.eq,
    "!=": operator.ne,
    "contains": lambda obj, substr: substr.lower() in str(obj).lower()
}

model = None
scaler = None
consumer_task = None

# Load environment variables
dotenv.load_dotenv()

# Initialize Aegis AI Client
AEGIS_API_KEY = os.environ.get("AEGIS_API_KEY") or os.environ.get("GEMINI_API_KEY")
AI_MODEL_NAME = "gemini-2.5-flash"
try:
    client = genai.Client(api_key=AEGIS_API_KEY)
    print("[FastAPI] Aegis model client initialized successfully.")
except Exception as e:
    client = None
    print(f"[FastAPI] Warning: Aegis model client initialization failed: {e}")

SECRET_KEY = b"fraud_radar_secret_key_12345678"

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://user:pass@localhost:5432/aegis")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

db_pool = None
try:
    from psycopg2.pool import SimpleConnectionPool
    db_pool = SimpleConnectionPool(1, 20, dsn=DATABASE_URL)
    print("[FastAPI] PostgreSQL connection pool initialized.")
except Exception as e:
    print(f"[FastAPI Error] PostgreSQL connection pool initialization failed: {e}")

def get_db_connection():
    if db_pool:
        return db_pool.getconn()
    import psycopg2
    return psycopg2.connect(DATABASE_URL)

def release_db_connection(conn):
    if db_pool:
        db_pool.putconn(conn)
    else:
        conn.close()

def insert_transactions_pg(tx_list):
    if not tx_list:
        return
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            for tx in tx_list:
                tx_id = tx.get("transaction_id")
                username = tx.get("cardholder")
                merchant = tx.get("merchant")
                amount = float(tx.get("Amount", 0.0))
                risk_score = float(tx.get("anomaly_score", 0.0))
                status = tx.get("status", "Approved")
                
                cur.execute("""
                    INSERT INTO transactions (tx_id, username, merchant, amount, risk_score, status)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tx_id) DO NOTHING;
                """, (tx_id, username, merchant, amount, risk_score, status))
            conn.commit()
            print(f"[PostgreSQL] Logged batch of {len(tx_list)} transactions.")
    except Exception as e:
        print(f"[PostgreSQL Error] Batch insert failed: {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            release_db_connection(conn)

def get_historical_stats_pg():
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT 
                    SUM(CASE WHEN status = 'BLOCKED_BY_AEGIS' OR status = 'Confirmed Fraud' THEN 1 ELSE 0 END) as fraud_count,
                    SUM(CASE WHEN status = 'Approved' THEN 1 ELSE 0 END) as approved_count
                FROM transactions;
            """)
            row = cur.fetchone()
            fraud = (row[0] or 0) if row else 0
            approved = (row[1] or 0) if row else 0
            total = fraud + approved
            return {
                "total_audited": total,
                "confirmed_fraud": fraud,
                "false_positives": approved,
                "precision": 100.0,
                "recall": 100.0,
                "accuracy": 100.0
            }
    except Exception as e:
        print(f"[PostgreSQL Error] stats query failed: {e}")
        return {
            "total_audited": 0,
            "confirmed_fraud": 0,
            "false_positives": 0,
            "precision": 100.0,
            "recall": 100.0,
            "accuracy": 100.0
        }
    finally:
        if conn:
            release_db_connection(conn)

def get_historical_trends_pg(days=30):
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DATE(timestamp),
                       COUNT(*),
                       SUM(CASE WHEN status = 'BLOCKED_BY_AEGIS' OR status = 'Confirmed Fraud' THEN 1 ELSE 0 END) as true_positives,
                       SUM(CASE WHEN status = 'Approved' THEN 1 ELSE 0 END) as false_positives,
                       SUM(CASE WHEN status = 'Confirmed Fraud' THEN amount ELSE 0.0 END) as capital_defended
                FROM transactions
                WHERE timestamp >= NOW() - %s * INTERVAL '1 day'
                GROUP BY DATE(timestamp)
                ORDER BY DATE(timestamp) ASC;
            """, (days,))
            rows = cur.fetchall()
            trends = []
            for row in rows:
                trends.append({
                    "date": str(row[0]),
                    "total_volume": row[1] or 0,
                    "true_positives": row[2] or 0,
                    "false_positives": row[3] or 0,
                    "unreviewed_alerts": 0,
                    "capital_defended": float(row[4] or 0.0)
                })
            return trends
    except Exception as e:
        print(f"[PostgreSQL Error] trends query failed: {e}")
        return []
    finally:
        if conn:
            release_db_connection(conn)

def execute_read_query_pg(query):
    forbidden = ["DROP", "DELETE", "UPDATE", "INSERT", "ALTER"]
    query_upper = query.upper()
    for word in forbidden:
        if word in query_upper:
            raise ValueError(f"Security Alert: Query contains forbidden keyword '{word}'")
            
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(query)
            rows = cur.fetchall()
            colnames = [desc[0] for desc in cur.description] if cur.description else []
            results = []
            for row in rows:
                results.append(dict(zip(colnames, row)))
            return results
    except Exception as e:
        print(f"[PostgreSQL Error] execute_read_query failed: {e}")
        raise e
    finally:
        if conn:
            release_db_connection(conn)

def update_audit_status_pg(tx_id, status):
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE transactions
                SET status = %s
                WHERE tx_id = %s;
            """, (status, tx_id))
            conn.commit()
            return True
    except Exception as e:
        print(f"[PostgreSQL Error] Update audit status failed: {e}")
        if conn:
            conn.rollback()
        return False
    finally:
        if conn:
            release_db_connection(conn)

def sign_username(username: str) -> str:
    signature = hmac.new(SECRET_KEY, username.encode(), hashlib.sha256).digest()
    sig_b64 = base64.b64encode(signature).decode()
    return f"{username}:{sig_b64}"
    
def verify_token(token: str) -> str | None:
    if token == "sec_demo_token_992":
        return "admin"
    try:
        username, sig_b64 = token.split(":", 1)
        signature = base64.b64decode(sig_b64)
        expected_signature = hmac.new(SECRET_KEY, username.encode(), hashlib.sha256).digest()
        if hmac.compare_digest(signature, expected_signature):
            return username
    except Exception:
        pass
    return None

def get_current_user(request: Request):
    token = request.cookies.get("session_token")
    if not token:
        return None
    return verify_token(token)

def require_auth(username: str | None = Depends(get_current_user)):
    if not username:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated"
        )
    return username

async def redis_consumer_loop():
    # Wait a bit on startup
    await asyncio.sleep(2)
    
    while True:
        try:
            print(f"[Redis Worker] Connecting to Redis at {REDIS_URL}...")
            r = aioredis.from_url(REDIS_URL, decode_responses=True)
            pubsub = r.pubsub()
            await pubsub.subscribe("aegis_transactions")
            print("[Redis Worker] Subscribed to 'aegis_transactions' channel.")
            
            async for message in pubsub.listen():
                if message["type"] == "message":
                    payload_str = message.get("data")
                    if not payload_str:
                        continue
                    
                    try:
                        payload_val = json.loads(payload_str)
                    except Exception as parse_err:
                        print(f"[Redis Worker] JSON parse error: {parse_err} for data: {payload_str}")
                        continue
                    
                    is_batch = isinstance(payload_val, list)
                    tx_list = payload_val if is_batch else [payload_val]
                    
                    # Process and score the transaction(s) using the ML model
                    feature_cols = [f"V{i}" for i in range(1, 29)] + ["Amount"]
                    
                    for tx in tx_list:
                        for col in feature_cols:
                            if col not in tx:
                                tx[col] = 0.0
                                
                    features_matrix = np.array([[tx[col] for col in feature_cols] for tx in tx_list])
                    
                    # Vectorized scaling and prediction
                    features_scaled = scaler.transform(features_matrix)
                    preds = model.predict(features_scaled)
                    probs = model.predict_proba(features_scaled)[:, 1]
                    
                    scored_tx_list = []
                    for i, tx_data in enumerate(tx_list):
                        pred = preds[i]
                        prob_fraud = probs[i]
                        
                        risk_pct = float(prob_fraud * 100)
                        is_fraud = int(pred)
                        
                        scored_tx = tx_data.copy()
                        scored_tx["risk_score"] = round(risk_pct, 1)
                        scored_tx["anomaly_score"] = round(float(prob_fraud), 4)
                        scored_tx["prediction"] = is_fraud
                        scored_tx["status"] = "Flagged" if is_fraud else "Approved"
                        
                        # Aegis Rule Evaluator Interceptor
                        for rule in active_rules:
                            field_name = "Amount" if rule["field"] == "amount" else rule["field"]
                            field_value = scored_tx.get(field_name)
                            if field_value is not None:
                                eval_func = OPERATIONS.get(rule["operator_str"])
                                if eval_func and eval_func(field_value, rule["value"]):
                                    scored_tx["status"] = "BLOCKED_BY_AEGIS"
                                    scored_tx["risk_score"] = 100.0
                                    scored_tx["anomaly_score"] = 0.9999
                                    scored_tx["prediction"] = 1
                                    break
                        
                        scored_tx_list.append(scored_tx)
                        transaction_history.append(scored_tx)
                    
                    # Bound global history
                    while len(transaction_history) > max_history:
                        transaction_history.pop(0)
                    
                    # Asynchronously write scored transaction batch to PostgreSQL DB
                    loop = asyncio.get_running_loop()
                    await loop.run_in_executor(None, insert_transactions_pg, scored_tx_list)
                    
                    # Broadcast scored transaction(s)
                    if active_connections:
                        if is_batch:
                            broadcast_msg = {"type": "batch", "data": scored_tx_list}
                        else:
                            broadcast_msg = {"type": "single", "data": scored_tx_list[0]}
                            
                        message_str = json.dumps(broadcast_msg)
                        await asyncio.gather(
                            *[conn.send_text(message_str) for conn in active_connections],
                            return_exceptions=True
                        )
        except asyncio.CancelledError:
            print("[Redis Worker] Consumer loop stopped.")
            break
        except Exception as e:
            print(f"[Redis Worker Error] Connection dropped or failed: {e}. Reconnecting in 5 seconds...")
            await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global model, scaler, consumer_task
    
    # Initialize SQLite database
    db_manager.init_db(DB_PATH)
    
    # Load ML artifacts
    try:
        model = joblib.load("models/model.joblib")
        scaler = joblib.load("models/scaler.joblib")
        print("[FastAPI] ML model and scaler loaded successfully.")
    except Exception as e:
        print(f"[FastAPI] Critical error loading models: {e}")
        
    # Start consumer thread loop
    consumer_task = asyncio.create_task(redis_consumer_loop())
    
    yield
    
    # Cleanup on shutdown
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
        print("[FastAPI] Background worker cleaned up.")

app = FastAPI(
    title="Fraud Radar API",
    description="Real-time Fraud Detection engine served via FastAPI and WebSockets",
    version="1.0.0",
    lifespan=lifespan
)

@app.on_event("startup")
async def startup_event():
    global db_pool
    if not db_pool:
        try:
            from psycopg2.pool import SimpleConnectionPool
            db_pool = SimpleConnectionPool(1, 20, dsn=DATABASE_URL)
            print("[FastAPI] PostgreSQL connection pool initialized on startup.")
        except Exception as e:
            print(f"[FastAPI Error] PostgreSQL connection pool startup failed: {e}")
            
    conn = None
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS transactions (
                    tx_id VARCHAR(50) PRIMARY KEY,
                    username VARCHAR(100),
                    merchant VARCHAR(255),
                    amount NUMERIC(10, 2),
                    risk_score NUMERIC(5, 4),
                    status VARCHAR(50),
                    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS rules (
                    id SERIAL PRIMARY KEY,
                    field VARCHAR(50),
                    operator_str VARCHAR(50),
                    value VARCHAR(255),
                    text VARCHAR(255)
                );
            """)
            conn.commit()
            print("[FastAPI] PostgreSQL tables checked/created on startup.")
    except Exception as e:
        print(f"[FastAPI Error] Table creation failed: {e}")
    finally:
        if conn:
            release_db_connection(conn)

# Mount static folder
os.makedirs("static", exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

class LoginPayload(BaseModel):
    username: str
    password: str

@app.get("/")
async def get_root():
    return RedirectResponse(url="/login")

@app.get("/login")
async def get_login_page():
    return FileResponse("static/login.html")

@app.post("/api/login")
async def login(payload: LoginPayload, response: Response):
    if payload.username == "admin" and payload.password == "admin":
        response.set_cookie(
            key="session_token",
            value="sec_demo_token_992",
            httponly=True,
            samesite="lax",
            secure=False
        )
        return {"status": "success", "token": "sec_demo_token_992"}
    
    raise HTTPException(
        status_code=401,
        detail="Invalid credentials"
    )

@app.get("/dashboard")
async def get_dashboard(username: str | None = Depends(get_current_user)):
    if not username:
        return RedirectResponse(url="/login")
    return FileResponse("static/index.html")

@app.get("/api/history")
async def get_history(username: str = Depends(require_auth)):
    return transaction_history

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    token = websocket.cookies.get("session_token")
    username = verify_token(token) if token else None
    if not username:
        print("[WebSocket] Connection rejected: Unauthenticated client.")
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return
        
    await websocket.accept()
    active_connections.add(websocket)
    print(f"[WebSocket] Client connected ({username}). Active clients: {len(active_connections)}")
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        active_connections.remove(websocket)
        print(f"[WebSocket] Client disconnected ({username}). Active clients: {len(active_connections)}")
    except Exception as e:
        if websocket in active_connections:
            active_connections.remove(websocket)
        print(f"[WebSocket] Connection error: {e}")

class AuditPayload(BaseModel):
    status: str
    notes: str = ""

@app.put("/api/alerts/{tx_id}")
async def update_alert(tx_id: str, payload: AuditPayload, username: str = Depends(require_auth)):
    success = update_audit_status_pg(tx_id, payload.status)
    if success:
        # Update in-memory history log if the transaction is still cached
        for tx in transaction_history:
            if tx["transaction_id"] == tx_id:
                tx["audit_status"] = payload.status
                tx["analyst_notes"] = payload.notes
                tx["status"] = payload.status
        return {"status": "success", "message": f"Alert {tx_id} audited successfully."}
    return {"status": "error", "message": "Failed to update alert status."}

@app.get("/api/historical-metrics")
async def get_historical_metrics(username: str = Depends(require_auth)):
    stats = get_historical_stats_pg()
    return stats

@app.get("/analytics")
async def get_analytics_page(username: str | None = Depends(get_current_user)):
    if not username:
        return RedirectResponse(url="/login")
    return FileResponse("static/analytics.html")

@app.get("/api/analytics/trends")
async def get_historical_trends(days: int = 30, username: str = Depends(require_auth)):
    trends = get_historical_trends_pg(days=days)
    return trends

@app.post("/api/model/retrain")
async def retrain_model(username: str = Depends(require_auth)):
    print("[FastAPI] Retraining triggered. Launching subprocess...")
    try:
        process = await asyncio.create_subprocess_exec(
            sys.executable, "train_model.py",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )
        stdout, stderr = await process.communicate()
        
        if process.returncode == 0:
            print("[FastAPI] Retraining subprocess completed successfully. Hot-reloading model...")
            new_model = joblib.load("models/model.joblib")
            new_scaler = joblib.load("models/scaler.joblib")
            
            global model, scaler
            model = new_model
            scaler = new_scaler
            print("[FastAPI] Supervised model hot-reloaded successfully.")
            return {
                "status": "success", 
                "message": "Model retrained and hot-reloaded successfully."
            }
        else:
            err_msg = stderr.decode().strip()
            print(f"[FastAPI] Retraining subprocess failed with exit code {process.returncode}: {err_msg}")
            return {
                "status": "error", 
                "message": f"Retraining failed: {err_msg}"
            }
            
    except Exception as e:
        print(f"[FastAPI] Error during retraining: {e}")
        return {
            "status": "error", 
            "message": str(e)
        }

class RulePayload(BaseModel):
    rule: str

@app.post("/api/rules/compile")
async def compile_rule(payload: RulePayload, username: str = Depends(require_auth)):
    text = payload.rule.strip()
    
    # Parser logic
    rule = None
    if any(keyword in text.lower() for keyword in ["over", "greater", ">"]):
        numbers = re.findall(r'\d+(?:\.\d+)?', text)
        if numbers:
            val = float(numbers[0])
            rule = {
                "field": "amount",
                "operator_str": ">",
                "value": val,
                "text": text
            }
    elif any(keyword in text.lower() for keyword in ["merchant", "store"]):
        # Extract the merchant name string
        match = re.search(r'(?:merchant|store)\s+(.+)', text, re.IGNORECASE)
        if match:
            val = match.group(1).strip()
        else:
            val = text.replace("merchant", "").replace("store", "").replace("MERCHANT", "").replace("STORE", "").strip()
        rule = {
            "field": "merchant",
            "operator_str": "contains",
            "value": val,
            "text": text
        }
        
    if rule:
        active_rules.append(rule)
        return {"status": "success", "rule": rule}
    
    raise HTTPException(status_code=400, detail="Could not parse rule pattern.")

class ExplainPayload(BaseModel):
    transaction_id: str
    cardholder: str
    merchant: str
    amount: float
    location: str
    anomaly_score: float
    risk_score: float
    features_json: str = "{}"

@app.post("/api/copilot/explain")
async def explain_alert(payload: ExplainPayload, username: str = Depends(require_auth)):
    if not client:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Aegis AI Client is not configured."
        )
        
    print(f"[FastAPI] Explaining transaction {payload.transaction_id} using Aegis model...")
    
    prompt = f"""You are a Senior Cybersecurity Analyst. Explain why the following transaction was flagged as highly anomalous by our RandomForest model.

Transaction Details:
- ID: {payload.transaction_id}
- Cardholder: {payload.cardholder}
- Merchant: {payload.merchant}
- Amount: ${payload.amount:.2f}
- Location: {payload.location}
- Anomaly Score: {payload.anomaly_score:.4f} (probability of fraud [0-1])
- Risk Percent: {payload.risk_score:.1f}%
- Vector Features (PCA): {payload.features_json}

Provide a concise explanation (2-3 sentences max) detailing which indicators likely triggered this flag. Be professional and analyst-focused. Do not output markdown lists, keep it as paragraph text."""

    try:
        loop = asyncio.get_running_loop()
        response = await loop.run_in_executor(
            None,
            lambda: client.models.generate_content(
                model=AI_MODEL_NAME,
                contents=prompt
            )
        )
        
        explanation = response.text.strip()
        return {"status": "success", "explanation": explanation}
        
    except Exception as e:
        print(f"[FastAPI] Aegis AI request failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Aegis AI request failed: {str(e)}"
        )

class ChatPayload(BaseModel):
    message: str

@app.post("/api/copilot/chat")
async def copilot_chat(request: Request, username: str = Depends(require_auth)):
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")
        
    user_text = payload.get("user_prompt") or payload.get("message") or ""
    user_text = user_text.strip()
    
    print(f"[FastAPI] Chat message from {username}: '{user_text}'")
    
    # Check Case 1 (Security Rules): block, flag, over, under, merchant
    if any(k in user_text.lower() for k in ["block", "flag", "over", "under", "merchant"]):
        rule = None
        # Try parsing as amount limit rule (over, greater, under, less, >, <)
        if any(k in user_text.lower() for k in ["over", "greater", "under", "less", ">", "<"]):
            numbers = re.findall(r'\d+(?:\.\d+)?', user_text)
            if numbers:
                val = float(numbers[0])
                op = "<" if any(k in user_text.lower() for k in ["under", "less", "<"]) else ">"
                rule = {
                    "field": "amount",
                    "operator_str": op,
                    "value": val,
                    "text": user_text
                }
        # Try parsing as merchant filter rule
        elif any(k in user_text.lower() for k in ["merchant", "store", "block", "flag"]):
            val = user_text
            for word in ["block", "flag", "merchant", "store", "BLOCK", "FLAG", "MERCHANT", "STORE"]:
                val = re.sub(rf'\b{word}\b', '', val, flags=re.IGNORECASE)
            val = val.strip()
            if val:
                rule = {
                    "field": "merchant",
                    "operator_str": "contains",
                    "value": val,
                    "text": user_text
                }
                
        if rule:
            active_rules.append(rule)
            print(f"[FastAPI Copilot] Compiled rule: {rule}")
            return {
                "status": "success",
                "response": f"System logic compiled. Aegis is now enforcing rule: '{user_text}'"
            }
        else:
            return {
                "status": "error",
                "response": f"Failed to compile rule. Please specify parameters clearly. Got command: '{user_text}'"
            }
            
    # Check Case 2 (General Chat): greetings
    elif any(k in user_text.lower() for k in ["hi", "hello", "hey", "who are you", "what is this", "status", "how are you", "how is your day", "sup"]):
        casual_responses = [
            "Systems are totally nominal! I've been parsing thousands of transaction packets today, and honestly, a simple 'hello' is the best part of my shift. What are we tracking down next?",
            "My day is going great—just sipping on electricity and blocking bad actors. How's things on your side of the screen, operator?",
            "Hello! I'm doing excellent. Currently watching the global financial stream ripple by. Let me know if you want me to intercept a rogue merchant or freeze a transaction threshold!",
            "Hey there! Just running diagnostic cycles and making sure the Aegis shield stays rock solid. How can I help you optimize operations right now?",
            "All protocols are functioning smoothly. My digital day has been full of real-time anomalies, but I'm fully charged and ready for action. What's on your mind?"
        ]
        return {
            "status": "success",
            "response": random.choice(casual_responses)
        }
        
    # Fallback to existing Text-to-SQL DB Query Logic
    else:
        if not client:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Aegis AI Client is not configured."
            )
            
        # Step 1: SQL Generation & Intent Routing Prompt
        sql_prompt = f"""You are a PostgreSQL database assistant. Translate the following natural language user question into a single valid PostgreSQL SELECT query.

Database Schema:

Table: transactions
Columns:
- tx_id: VARCHAR(50) (Primary Key)
- username: VARCHAR(100)
- merchant: VARCHAR(255)
- amount: NUMERIC(10, 2)
- risk_score: NUMERIC(5, 4)
- status: VARCHAR(50) (e.g. 'Approved', 'Flagged', 'Confirmed Fraud', 'False Positive', 'BLOCKED_BY_AEGIS')
- timestamp: TIMESTAMP (Default: CURRENT_TIMESTAMP)

Table: rules
Columns:
- id: SERIAL (Primary Key)
- field: VARCHAR(50)
- operator_str: VARCHAR(50)
- value: VARCHAR(255)
- text: VARCHAR(255)

Instructions:
- If the user's message is a greeting, general chat, or does not require querying the database, output the exact string NO_SQL_NEEDED. Otherwise, output the raw PostgreSQL SELECT query.
- Do NOT output any markdown blocks, backticks, or explanation.
- Return ONLY the raw SQL query or NO_SQL_NEEDED.
- Do not use any modification queries (INSERT, UPDATE, DELETE, etc.).

User Question: {user_text}
SQL Query:"""

        try:
            # Run SQL generation in thread pool
            loop = asyncio.get_running_loop()
            sql_response = await loop.run_in_executor(
                None,
                lambda: client.models.generate_content(
                    model=AI_MODEL_NAME,
                    contents=sql_prompt
                )
            )
            
            # Clean query string
            raw_sql = sql_response.text.strip() if sql_response.text else ""
            cleaned_sql = raw_sql.replace("```sql", "").replace("```", "").replace("\n", " ").strip()
            print(f"[FastAPI Copilot] Generated SQL/Route: '{cleaned_sql}'")
            
            # Branch 1: Normal Chat (No SQL Needed)
            if cleaned_sql == "NO_SQL_NEEDED":
                print(f"[FastAPI Copilot] Routing to Normal Chat...")
                normal_chat_prompt = f"""You are the AI Security Copilot, a helpful assistant inside a financial fraud detection dashboard.
Answer the user's conversational message directly. Be helpful, professional, and concise (1-2 sentences).

User Message: {user_text}
Response:"""
                
                chat_response = await loop.run_in_executor(
                    None,
                    lambda: client.models.generate_content(
                        model=AI_MODEL_NAME,
                        contents=normal_chat_prompt
                    )
                )
                final_summary = chat_response.text.strip()
                return {"status": "success", "response": final_summary}
                
            # Branch 2: Database Query
            try:
                db_results = await loop.run_in_executor(
                    None,
                    execute_read_query_pg,
                    cleaned_sql
                )
            except ValueError as val_err:
                return {"status": "error", "response": f"Security Rejection: {str(val_err)}"}
            except Exception as db_err:
                return {"status": "error", "response": f"Database query failed: {str(db_err)} (SQL: {cleaned_sql})"}
                
            # Step 3: Synthesis
            stringified_results = json.dumps(db_results[:50], indent=2) # limit context size to 50 rows
            synthesis_prompt = f"""You are the AI Security Copilot. Answer the user's natural language question based on the provided database query results.

User Question: {user_text}
Database Query Executed: {cleaned_sql}
Database Results: {stringified_results}

Provide a helpful, conversational, and concise summary of these results (1-2 sentences). Do not mention the SQL query itself unless relevant. Keep the tone professional."""

            synth_response = await loop.run_in_executor(
                None,
                lambda: client.models.generate_content(
                    model=AI_MODEL_NAME,
                    contents=synthesis_prompt
                )
            )
            
            final_summary = synth_response.text.strip()
            return {"status": "success", "response": final_summary}
            
        except Exception as e:
            print(f"[FastAPI Copilot] Request failed: {e}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"AI Copilot Chat failed: {str(e)}"
            )

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
