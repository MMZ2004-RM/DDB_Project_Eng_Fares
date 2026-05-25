# Final Report: Distributed Database System

**Project:** Building a Distributed Database Using Go  
**Team:** [الجامدين]  
**Date:** May 2026

---

## 1. Architecture Overview

The system follows a **Master-Slave** architecture with 4 nodes:

- **Master Node (Go :8080)** — The only node with write access. Handles all DB operations and broadcasts changes to all slaves simultaneously.
- **Slave Go (:8081)** — Read-only replica. Can be promoted to Master if the original Master fails.
- **Slave Python (:8082)** — Read-only replica with special statistical analysis feature.
- **Slave Node.js (:8083)** — Read-only replica with special full-text search and aggregation features.


---

## 2. Design Decisions

### 2.1 HTTP/REST over TCP
We chose HTTP for node communication because:
- Easier to debug (human-readable)
- Built-in Go `net/http` package
- Works seamlessly with all three tech stacks (Go, Python, Node.js)

### 2.2 JSON File Storage
Instead of an external database, we store data as JSON files because:
- No external dependencies
- Simple to implement and understand
- Sufficient for demonstrating distributed concepts

### 2.3 Goroutines for Replication
When the Master writes data, it spawns one goroutine per slave:
```go
var wg sync.WaitGroup
for _, slave := range slaves {
    wg.Add(1)
    go func(s shared.Node) {
        defer wg.Done()
        http.Post(s.Address+"/replicate", ...)
    }(slave)
}
```
This ensures all slaves receive updates **simultaneously**, not sequentially.

### 2.4 sync.RWMutex for Concurrency
We use `sync.RWMutex` to protect shared data:
- Multiple goroutines can **read** at the same time (`RLock`)
- Only one goroutine can **write** at a time (`Lock`)

---

## 3. Key Features Implementation

### 3.1 Replication
Every write operation on the Master triggers replication:
1. Master writes to local JSON file
2. Master spawns goroutines — one per alive slave
3. Each goroutine sends HTTP POST to `/replicate`
4. Slaves apply the change locally

### 3.2 Fault Tolerance — Leader Election
We implemented a simplified **Bully Algorithm**:
1. Each slave sends health check to Master every 3 seconds
2. If Master doesn't respond → election starts
3. The slave with the **smallest ID** wins (slave-1 < slave-python < slave-node)
4. Winner announces itself to all other nodes via `/election` endpoint
5. Other nodes update their `masterAddress` variable

### 3.3 Forward Write
When a Slave receives a write request:
1. Slave detects it's not the Master (`isMaster == false`)
2. Forwards the request body to `masterAddress + endpoint`
3. Returns Master's response to the client

This allows clients to send writes to any node.

### 3.4 Sharding
Data is distributed using **hash-based sharding**:
```go
func getShardIndex(key string, totalNodes int) int {
    h := fnv.New32a()
    h.Write([]byte(key))
    return int(h.Sum32()) % totalNodes
}
```
- Hash of the shard key determines which node stores the row
- Index 0 → Master, Index 1+ → Slaves

### 3.5 Relationships
Tables support foreign keys:
```json
{"name": "user_id", "type": "int", "foreign_key": "users.id"}
```
JOIN operations perform in-memory nested loop joins between two tables.

---

## 4. Special Features (Bonus)

### 4.1 Python Slave — Statistical Analysis
Endpoint: `POST /analyze`  
The Python slave analyzes any table and returns:
- Total rows
- Per column: unique values, null count, min, max, avg, sum

### 4.2 Node.js Slave — Full-Text Search
Endpoint: `POST /search`  
Searches all rows in a table and returns results ranked by **relevance score**:
- Exact match → score 10
- Partial match → score 5

### 4.3 Node.js Slave — Aggregation
Endpoint: `POST /aggregate`  
Supports: `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` on any numeric column.

---

## 5. Challenges & Solutions

| Challenge | Solution |
|-----------|----------|
| Deadlock in mutex | Removed lock from `saveDatabase()` since callers already hold the lock |
| Split Brain (multiple masters) | Bully Algorithm — smallest ID wins election |
| GUI not updating after failover | `findMaster()` runs before every API call, checks all nodes |
| Duplicate rows in sharded select | Deduplication using row ID as unique key |
| CORS errors in browser | Added CORS middleware to all HTTP servers |
| PowerShell curl issues | Used `Invoke-RestMethod` instead |

---

## 6. System Flow Diagram

Here is the sequence diagram showing the flow of a write request (insert) sent to a Slave node, which is then forwarded to the Master and replicated concurrently across all nodes:

```mermaid
sequenceDiagram
    participant Client
    participant Slave Node (Go/Python/JS)
    participant Master Node
    participant Slave Go
    participant Slave Python
    participant Slave Node JS

    Client ->> Slave Node (Go/Python/JS): POST /insert {"table": "users", "data": {...}}
    Note over Slave Node (Go/Python/JS): Detects not Master (isMaster == false)
    Slave Node (Go/Python/JS) ->> Master Node: Forward /insert to Master
    Note over Master Node: Lock & perform write to local JSON store
    Master Node ->> Master Node: Push change to Message Queue (channel)
    par Concurrent Replication
        Master Node ->> Slave Go: POST /replicate
        Master Node ->> Slave Python: POST /replicate
        Master Node ->> Slave Node JS: POST /replicate
    end
    Note over Slave Go, Slave Node JS: Apply replication & save to JSON file
    Slave Go -->> Master Node: 200 OK
    Slave Python -->> Master Node: 200 OK
    Slave Node JS -->> Master Node: 200 OK
    Master Node -->> Slave Node (Go/Python/JS): Success Response
    Slave Node (Go/Python/JS) -->> Client: Success Response
```

---

## 7. Conclusion

The system successfully implements all required features of a distributed database:
- **Master-Slave replication** with simultaneous goroutine-based broadcasting
- **Fault tolerance** with automatic leader election
- **Sharding** for data distribution
- **Relationships** with foreign key validation and JOIN support
- **Multi-technology** slaves (Go, Python, Node.js) each with unique capabilities
- **CLI and Web GUI** for easy interaction

The project demonstrates core distributed systems concepts including consistency, availability, and partition tolerance (CAP theorem trade-offs).