# Distributed Database System 🗄️

A distributed database built with Go, featuring replication, fault tolerance, sharding, and relationships.

## Architecture

This system implements a Master-Slave replication model with automatic failover.

```
       +------------------+
       |   Client (CLI)   |
       +--------+---------+
                |
     Write (Forwarded) / Read
                |
                v
       +------------------+
       |   Master Node    | <==============================+
       |     (:8080)      |                                |
       +--------+---------+                                |
                |                                          |
     Replicate  | Concurrent Goroutines                    |
     via MQ     | (simulating Message Queue)               | Heartbeat
                v                                          | / Health Check
       +--------+---------+                                | (every 3s)
       |                  |                                |
       v                  v                                v
+-------------+    +-------------+                  +-------------+
|   Slave 1   |    |   Slave 2   |                  |   Slave 3   |
|   (:8081)   |    |   (:8082)   |                  |   (:8083)   |
+-------------+    +-------------+                  +-------------+
  (Go Node)         (Python Node)                    (Node.js Node)
       ^                  ^
       +--------+---------+
                |
      Bully Algorithm Election
      (Promotes lowest ID node on Master fail)
```

- **Master Node (Go)**: Handles all write operations (inserts, updates, deletes) and concurrently replicates changes to all slaves using Go channel-based simulated message queues.
- **Slave Nodes (Go, Python, Node.js)**: Handle read queries. In case a write query is directed to a slave node, it automatically forwards the request to the Master.
- **Failover / Leader Election**: Slaves run a background heartbeat monitoring the Master. Upon master failure detection, the Bully algorithm is automatically triggered to elect a new Master from the active slaves (favoring the lowest node ID).

## Features

- **Master/Slave Architecture** — Master handles writes, Slaves handle reads
- **Replication** — All writes replicated to all Slaves simultaneously using Goroutines
- **Fault Tolerance** — If Master dies, a Slave is elected as new Master automatically
- **Sharding** — Data distributed across nodes using hash-based sharding
- **Relationships** — Foreign keys and INNER/LEFT JOINs between tables
- **CLI** — Command-line interface for all DB operations
- **Web GUI** — Browser-based dashboard with auto master discovery
- **Forward Write** — Slaves forward write requests to Master automatically

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Master + Slave | Go (Golang) |
| Python Slave | Python + Flask |
| Node.js Slave | Node.js + Express |
| Storage | JSON files |
| Communication | HTTP/REST |
| GUI | HTML + CSS + JavaScript |

## Prerequisites

- Go 1.22+
- Python 3.x
- Node.js 20+

## Setup & Run

### 1. Clone and install dependencies

```bash
# Python dependencies
cd slave-python
pip install flask flask-cors

# Node.js dependencies
cd slave-node
npm install
```

### 2. Start all nodes (in order)

```bash
# Terminal 1 - Master
cd master
go run .

# Terminal 2 - Go Slave
cd slave-go
go run .

# Terminal 3 - Python Slave
cd slave-python
python app.py

# Terminal 4 - Node.js Slave
cd slave-node
node server.js

# Terminal 5 - Web GUI
cd web-gui
python -m http.server 8090
```

### 3. Open GUI
Navigate to `http://localhost:8090`

### 4. Use CLI
```bash
cd cli
go run .
```

## CLI Commands

The Command Line Interface (CLI) allows you to interact with the database cluster. Run the CLI using `go run .` in the `cli/` directory.

- `create-table <table> <col1:type> <col2:type>` — Creates a table with specified schema.
- `insert <table> <key>=<value> <key2>=<value2>` — Inserts a record.
- `select <table> [where <key>=<value>]` — Retrieves rows from a table.
- `update <table> <key>=<value> where <key>=<value>` — Updates rows matching a condition.
- `delete <table> where <key>=<value>` — Deletes rows matching a condition.
- `drop-table <table>` — Drops a table.
- `join <table1> <table2> on <col1>=<col2> [left/inner]` — Performs a JOIN operation between two tables.
- `exit` — Exits the CLI.

## API Endpoints

### Master (:8080)
| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | /create-table | Create a new table |
| POST | /insert | Insert a row |
| POST | /select | Select rows |
| POST | /update | Update rows |
| POST | /delete | Delete rows |
| POST | /drop-table | Drop a table |
| POST | /drop-db | Drop the database |
| POST | /join | JOIN two tables |
| POST | /register | Register a slave |
| GET | /slaves | List all slaves |
| GET | /health | Health check |
| GET | /tables | List all tables |

### Python Slave (:8082)
| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | /analyze | Statistical analysis |
| POST | /replicate | Receive replication |
| GET | /health | Health check |

### Node.js Slave (:8083)
| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | /search | Full-text search |
| POST | /aggregate | SUM/AVG/MIN/MAX/COUNT |
| POST | /replicate | Receive replication |
| GET | /health | Health check |

## Bonus Features

- ✅ Python Slave (different tech stack)
- ✅ Node.js Slave (different tech stack)
- ✅ Web GUI
- ✅ CLI Prompt
- ✅ Sharding
- ✅ Relationships (Foreign Keys + JOINs)
- ✅ Fault Tolerance with Leader Election

## Known Limitations

- Sharding may cause duplicate data in search results
- JOIN only works on data stored on the same node
- GUI auto-discovers new Master every 5 seconds

## Curl Examples

Here are some curl examples to interact with the system:

- **Insert a row:**
  ```bash
  curl -X POST http://localhost:8080/insert -H "Content-Type: application/json" -d '{"table": "users", "data": {"id": "1", "name": "Alice"}}'
  ```

- **Select/Read rows:**
  ```bash
  curl -X POST http://localhost:8080/select -H "Content-Type: application/json" -d '{"table": "users"}'
  ```

- **Check node health:**
  ```bash
  curl http://localhost:8081/health
  ```