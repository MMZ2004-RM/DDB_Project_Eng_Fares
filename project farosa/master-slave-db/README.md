# Distributed Master-Slave Database in Go

## Project Overview and Architecture
This project implements a concurrent, distributed Master-Slave database replication system using Go. It simulates a database where one Master node handles all write operations, and multiple Slave nodes handle read operations. If the Master node fails, the system automatically detects the failure and elects a new Master from the pool of Slaves, allowing operations to continue seamlessly.

Communication between nodes is simulated using Go channels, which act as a Message Queue. All nodes and concurrent tasks (such as broadcasting replication logs and heartbeat monitoring) are executed using goroutines.

### Architecture Diagram
```text
      Writes               +-----------------+
    --------> [Master] --->|   MASTER NODE   |
                           +-----------------+
                             /      |      \ (Concurrent Replicate / Heartbeat)
                            /       |       \
               +----------+   +----------+   +----------+
 Reads ------> | SLAVE 1  |   | SLAVE 2  |   | SLAVE 3  | <---- Reads
               +----------+   +----------+   +----------+
                   |                |               |
                   +-------+--------+---------------+
                           |
                     (Peer Election)
```

## Setup and Run Instructions
1. Ensure you have Go installed.
2. Navigate to the project directory: `cd master-slave-db`
3. Run the simulation: `go run main.go`

## Example Usage
The `main.go` file provides an automated demo scenario. Here is an overview of what the demo does programmatically:

1. **Triggering a Write**: A client sends a write request `Key: user:1, Value: Alice` to Slave 1. Slave 1 forwards this to the Master. The Master performs the write and broadcasts it concurrently to Slaves 1, 2, and 3.
2. **Triggering a Read**: A client sends a read request for `user:1` to Slave 2. Slave 2 serves the read from its local data store independently.
3. **Master Failure & Failover**: The demo deliberately stops the Master. The slaves stop receiving heartbeats. Once the timeout passes, an election is triggered. The slave with the lowest ID (Slave 1) is promoted to Master.
4. **Writing to the New Master**: A new write request `Key: user:2, Value: Bob` is sent directly to the new Master (formerly Slave 1). The new Master writes the data and replicates it to the remaining Slaves 2 and 3.
