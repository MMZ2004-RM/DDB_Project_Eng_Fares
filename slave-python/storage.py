import json
import os
import threading

lock = threading.RLock()
db = {"name": "mydb", "tables": {}}

def load_database(name="mydb"):
    global db
    with lock:
        filename = f"{name}_python-data.json"
        if os.path.exists(filename):
            with open(filename, "r") as f:
                db = json.load(f)
        else:
            db = {"name": name, "tables": {}}
            save_database()

def save_database():
    filename = f"{db.get('name', 'mydb')}_python-data.json"
    with open(filename, "w") as f:
        json.dump(db, f, indent=2)

def apply_request(req):
    with lock:
        req_type = req.get("type", "")
        table_name = req.get("table", "")

        if req_type == "CREATE_DB":
            db["name"] = table_name
            db["tables"] = {}

        elif req_type == "CREATE_TABLE":
            columns = json.loads(req.get("data", {}).get("columns", "[]"))
            db["tables"][table_name] = {
                "name": table_name,
                "columns": columns,
                "rows": []
            }

        elif req_type == "INSERT":
            if table_name not in db["tables"]:
                return False, "table not found"
            db["tables"][table_name]["rows"].append(req.get("data", {}))

        elif req_type == "UPDATE":
            if table_name not in db["tables"]:
                return False, "table not found"
            where = req.get("where", {})
            data = req.get("data", {})
            for row in db["tables"][table_name]["rows"]:
                if all(row.get(k) == v for k, v in where.items()):
                    row.update(data)

        elif req_type == "DELETE":
            if table_name not in db["tables"]:
                return False, "table not found"
            where = req.get("where", {})
            rows = db["tables"][table_name]["rows"]
            db["tables"][table_name]["rows"] = [
                row for row in rows
                if not all(row.get(k) == v for k, v in where.items())
            ]

        elif req_type == "DROP_TABLE":
            db["tables"].pop(table_name, None)

        elif req_type == "DROP_DB":
            db["tables"] = {}

        save_database()
        return True, "ok"

def select_rows(table_name, where=None):
    with lock:
        if table_name not in db["tables"]:
            return None, "table not found"
        rows = db["tables"][table_name]["rows"]
        if not where:
            return rows, None
        result = [
            row for row in rows
            if all(row.get(k) == v for k, v in where.items())
        ]
        return result, None

def get_tables():
    with lock:
        return db["tables"]

# ===== الحاجة الـ Special بتاعة الـ Python Slave =====
def analyze_table(table_name):
    """بتعمل تحليل إحصائي للداتا"""
    with lock:
        if table_name not in db["tables"]:
            return None, "table not found"

        rows = db["tables"][table_name]["rows"]
        if not rows:
            return {"message": "no data to analyze"}, None

        analysis = {
            "table": table_name,
            "total_rows": len(rows),
            "columns": {}
        }

        # تحليل كل column
        for col_name in rows[0].keys():
            values = [row.get(col_name, "") for row in rows]
            numeric_values = []

            for v in values:
                try:
                    numeric_values.append(float(v))
                except:
                    pass

            col_analysis = {
                "unique_values": len(set(values)),
                "null_count": values.count(""),
            }

            # لو في قيم رقمية، احسب الإحصائيات
            if numeric_values:
                col_analysis["min"] = min(numeric_values)
                col_analysis["max"] = max(numeric_values)
                col_analysis["avg"] = sum(numeric_values) / len(numeric_values)
                col_analysis["sum"] = sum(numeric_values)

            analysis["columns"][col_name] = col_analysis

        return analysis, None