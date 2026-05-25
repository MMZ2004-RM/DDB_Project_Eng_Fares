package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"distributed-db/shared"
)

// بتضيف node للقائمة
func addNode(node shared.Node) {
	nodesMu.Lock()
	defer nodesMu.Unlock()

	for _, n := range allNodes {
		if n.ID == node.ID {
			return
		}
	}
	allNodes = append(allNodes, node)
}

// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
// Master pushes replication events; consumer goroutine dispatches to slaves
func replicateToNodes(req shared.Request) {
	msg := shared.MQMessage{
		Operation: req.Type,
		Payload:   req,
		From:      slaveID,
	}
	// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
	// Master pushes replication events
	shared.MessageQueue <- msg
}

func startMQConsumer() {
	go func() {
		for msg := range shared.MessageQueue {
			// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
			// consumer goroutine dispatches to slaves
			if req, ok := msg.Payload.(shared.Request); ok {
				performNodeReplication(req)
			}
		}
	}()
}

// بتبعت التغيير لكل الـ nodes التانية (لما الـ Slave يبقى Master)
func performNodeReplication(req shared.Request) {
	nodesMu.RLock()
	defer nodesMu.RUnlock()

	data, _ := json.Marshal(req)

	var wg sync.WaitGroup

	for _, node := range allNodes {
		if node.ID == slaveID {
			continue
		}

		wg.Add(1)
		go func(n shared.Node) {
			defer wg.Done()
			url := n.Address + "/replicate"
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(data))
			if err != nil {
				fmt.Printf("❌ Failed to replicate to %s: %v\n", n.ID, err)
				return
			}
			defer resp.Body.Close()
			fmt.Printf("✅ Replicated to %s\n", n.ID)
		}(node)
	}

	wg.Wait()
}

// بتعمل insert في الـ storage (محتاجها الـ handlers)
func createTable(name string, columns []shared.Column) error {
	mu.Lock()
	defer mu.Unlock()

	db.Tables[name] = shared.Table{
		Name:    name,
		Columns: columns,
		Rows:    []map[string]string{},
	}
	return saveDatabase()
}

func insertRow(tableName string, row map[string]string) error {
	mu.Lock()
	defer mu.Unlock()

	table, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table not found")
	}

	table.Rows = append(table.Rows, row)
	db.Tables[tableName] = table
	return saveDatabase()
}

func updateRows(tableName string, data map[string]string, where map[string]string) error {
	mu.Lock()
	defer mu.Unlock()

	table, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table not found")
	}

	for i, row := range table.Rows {
		match := true
		for k, v := range where {
			if row[k] != v {
				match = false
				break
			}
		}
		if match {
			for k, v := range data {
				table.Rows[i][k] = v
			}
		}
	}

	db.Tables[tableName] = table
	return saveDatabase()
}

func deleteRows(tableName string, where map[string]string) error {
	mu.Lock()
	defer mu.Unlock()

	table, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table not found")
	}

	var remaining []map[string]string
	for _, row := range table.Rows {
		match := true
		for k, v := range where {
			if row[k] != v {
				match = false
				break
			}
		}
		if !match {
			remaining = append(remaining, row)
		}
	}

	table.Rows = remaining
	db.Tables[tableName] = table
	return saveDatabase()
}

func dropTable(tableName string) error {
	mu.Lock()
	defer mu.Unlock()

	delete(db.Tables, tableName)
	return saveDatabase()
}
