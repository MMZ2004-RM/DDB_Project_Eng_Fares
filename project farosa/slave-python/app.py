import json
import os
import requests
import threading
import time
from flask import Flask, request, jsonify
from storage import (
    load_database, apply_request, select_rows,
    get_tables, analyze_table
)

app = Flask(__name__)
from flask_cors import CORS
CORS(app)
SLAVE_ID = os.getenv("SLAVE_ID", "slave-python")
SLAVE_PORT = int(os.getenv("SLAVE_PORT", "8082"))
SLAVE_HOST = os.getenv("SLAVE_HOST", "localhost")
SLAVE_ADDRESS = os.getenv("SLAVE_ADDRESS", f"http://{SLAVE_HOST}:{SLAVE_PORT}")
MASTER_ADDRESS = os.getenv("MASTER_ADDRESS", "http://localhost:8080")
is_master = False
master_address = MASTER_ADDRESS

# ===== Health Check =====
@app.route("/health", methods=["GET"])
def health():
    role = "master" if is_master else "slave"
    return jsonify({"success": True, "message": f"{role} is alive"})

# ===== Replication من الـ Master =====
@app.route("/replicate", methods=["POST"])
def replicate():
    req = request.get_json()
    success, msg = apply_request(req)
    return jsonify({"success": success, "message": msg})

# ===== Sync كامل من الـ Master =====
@app.route("/sync", methods=["POST"])
def sync():
    from storage import db, save_database, lock
    new_db = request.get_json()
    with lock:
        db.clear()
        db.update(new_db)
        save_database()
    return jsonify({"success": True, "message": "synced"})

# ===== Select =====
@app.route("/select", methods=["POST"])
def select():
    req = request.get_json()
    table = req.get("table", "")
    where = req.get("where", {})
    rows, err = select_rows(table, where)
    if err:
        return jsonify({"success": False, "message": err})
    return jsonify({"success": True, "data": rows})

# ===== Get Tables =====
@app.route("/tables", methods=["GET"])
def tables():
    return jsonify({"success": True, "data": get_tables()})

# ===== Shard Insert =====
@app.route("/shard-insert", methods=["POST"])
def shard_insert():
    req = request.get_json()
    success, msg = apply_request({
        "type": "INSERT",
        "table": req.get("table"),
        "data": req.get("data")
    })
    return jsonify({"success": success, "message": msg})

# ===== Election =====
@app.route("/election", methods=["POST"])
def election():
    global is_master, master_address
    msg = request.get_json()
    master_address = msg.get("new_master_address")
    is_master = False
    print(f"✅ New master: {msg.get('new_master_id')} at {master_address}")
    return jsonify({"success": True, "message": "acknowledged"})

# ===== الحاجة الـ Special: Data Analysis =====
@app.route("/analyze", methods=["POST"])
def analyze():
    """
    ده الـ special feature بتاع الـ Python Slave
    بيعمل تحليل إحصائي للداتا زي:
    - عدد الـ rows
    - min, max, avg لكل column رقمية
    - عدد القيم الـ unique
    """
    req = request.get_json()
    table = req.get("table", "")
    result, err = analyze_table(table)
    if err:
        return jsonify({"success": False, "message": err})
    return jsonify({"success": True, "data": result})
@app.route("/add-node", methods=["POST"])
def add_node():
    # Python مش محتاج يعرف الـ nodes التانية
    # بس لازم يرد بـ 200 عشان الـ Master ميعملش error
    return jsonify({"success": True, "message": "noted"})
# ===== Watch Master =====
def watch_master():
    global is_master, master_address
    while True:
        time.sleep(3)
        if is_master:
            continue
        try:
            resp = requests.get(f"{master_address}/health", timeout=2)
            if resp.status_code != 200:
                raise Exception("not ok")
        except:
            print("⚠️ Master is down! Python slave checking election...")
            # Python مش بيعمل election لوحده — بس بيستنى إعلان من الـ Go slave
            # لو مفيش حد تاني، هو يبقى Master
            time.sleep(2)  # استنى شوية عشان الـ Go slaves يعملوا election الأول
            if not is_master and master_address == MASTER_ADDRESS:
                print("⚠️ No new master elected, Python staying as slave")
# ===== Register مع الـ Master =====
def register_with_master():
    try:
        resp = requests.post(f"{MASTER_ADDRESS}/register", json={
            "id": SLAVE_ID,
            "address": SLAVE_ADDRESS,
            "role": "slave",
            "alive": True
        }, timeout=3)
        print(f"✅ Registered with master at {MASTER_ADDRESS}")
    except Exception as e:
        print(f"⚠️ Could not register with master: {e}")

if __name__ == "__main__":
    load_database()
    print(f"✅ Database loaded for {SLAVE_ID}")

    register_with_master()

    # ابدأ الـ watch master في background
    threading.Thread(target=watch_master, daemon=True).start()

    print(f"🚀 Python Slave ({SLAVE_ID}) running on port {SLAVE_PORT}")
    print("================================")
    print("Endpoints:")
    print("  POST /replicate")
    print("  POST /sync")
    print("  POST /select")
    print("  POST /analyze  ← Special Feature!")
    print("  GET  /tables")
    print("  GET  /health")

    app.run(host="0.0.0.0", port=SLAVE_PORT, debug=False)