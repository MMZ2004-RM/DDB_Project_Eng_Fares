# Distributed Database System 🗄️

A distributed database built with Go, featuring replication, fault tolerance, sharding, and relationships.

## Architecture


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