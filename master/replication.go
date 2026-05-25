package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"distributed-db/shared"
)

var (
	slaves   []shared.Node
	slavesMu sync.RWMutex
)

func registerSlave(node shared.Node) {
	slavesMu.Lock()
	for _, s := range slaves {
		if s.ID == node.ID {
			slavesMu.Unlock()
			return
		}
	}
	slaves = append(slaves, node)
	slavesMu.Unlock()

	fmt.Printf("✅ Slave registered: %s (%s)\n", node.ID, node.Address)

	// بلّغ كل الـ slaves الموجودين بالـ node الجديدة
	go broadcastNewSlave(node)
}

// بتبعت لكل الـ Slaves في نفس الوقت باستخدام goroutines
// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
// Master pushes replication events; consumer goroutine dispatches to slaves
func replicateToSlaves(req shared.Request) {
	msg := shared.MQMessage{
		Operation: req.Type,
		Payload:   req,
		From:      "master",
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
				performReplication(req)
			}
		}
	}()
}

// بتبعت لكل الـ Slaves في نفس الوقت باستخدام goroutines
func performReplication(req shared.Request) {
	slavesMu.RLock()
	defer slavesMu.RUnlock()

	data, _ := json.Marshal(req)

	var wg sync.WaitGroup

	for _, slave := range slaves {
		if !slave.Alive {
			continue
		}

		wg.Add(1)

		// goroutine لكل Slave — كلهم بيشتغلوا في نفس الوقت
		go func(s shared.Node) {
			defer wg.Done()

			url := s.Address + "/replicate"
			resp, err := http.Post(url, "application/json", bytes.NewBuffer(data))
			if err != nil {
				fmt.Printf("❌ Failed to replicate to %s: %v\n", s.ID, err)
				markSlaveDown(s.ID)
				return
			}
			defer resp.Body.Close()
			fmt.Printf("✅ Replicated to %s\n", s.ID)
		}(slave) // بنبعت الـ slave كـ argument عشان كل goroutine يشتغل على نسخته
	}

	// Wait for all concurrent slave broadcasts to complete before returning.
	// This ensures the master confirms full replication before acknowledging the write.
	wg.Wait()
}

func markSlaveDown(id string) {
	slavesMu.Lock()
	defer slavesMu.Unlock()

	for i, s := range slaves {
		if s.ID == id {
			slaves[i].Alive = false
			fmt.Printf("⚠️ Slave %s marked as down\n", id)
			return
		}
	}
}

func startHealthCheck() {
	go func() {
		for {
			time.Sleep(5 * time.Second)
			checkSlaves()
		}
	}()
}

func checkSlaves() {
	slavesMu.Lock()
	defer slavesMu.Unlock()

	for i, slave := range slaves {
		url := slave.Address + "/health"
		resp, err := http.Get(url)
		if err != nil || resp.StatusCode != 200 {
			if slaves[i].Alive {
				fmt.Printf("⚠️ Slave %s is down!\n", slave.ID)
				slaves[i].Alive = false
			}
		} else {
			if !slaves[i].Alive {
				fmt.Printf("✅ Slave %s is back online!\n", slave.ID)
				slaves[i].Alive = true
				go syncSlave(slaves[i])
			}
		}
	}
}

func syncSlave(slave shared.Node) {
	mu.RLock()
	defer mu.RUnlock()

	data, _ := json.Marshal(db)
	url := slave.Address + "/sync"
	http.Post(url, "application/json", bytes.NewBuffer(data))
	fmt.Printf("✅ Synced full DB to %s\n", slave.ID)
}
func broadcastNewSlave(newNode shared.Node) {
	slavesMu.RLock()
	defer slavesMu.RUnlock()

	data, _ := json.Marshal(newNode)

	for _, slave := range slaves {
		if slave.ID == newNode.ID || !slave.Alive {
			continue
		}
		go func(s shared.Node) {
			http.Post(s.Address+"/add-node", "application/json", bytes.NewBuffer(data))
			fmt.Printf("📋 Notified %s about new node %s\n", s.ID, newNode.ID)
		}(slave)
	}
}
