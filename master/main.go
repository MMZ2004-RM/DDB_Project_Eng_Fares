package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"distributed-db/shared"
)

func main() {
	// حمل الـ DB
	loadDatabase("mydb")
	fmt.Println("✅ Database loaded")

	// ابدأ الـ health check على الـ Slaves
	startHealthCheck()
	fmt.Println("✅ Health check started")

	// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
	// Start replication queue consumer
	startMQConsumer()
	fmt.Println("✅ Message Queue consumer started")

	// الـ Routes
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "master is alive"})
	})

	// Slave بيسجل نفسه عند الـ Master
	http.HandleFunc("/register", func(w http.ResponseWriter, r *http.Request) {
		var node shared.Node
		if err := json.NewDecoder(r.Body).Decode(&node); err != nil {
			json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
			return
		}
		node.Alive = true
		registerSlave(node)

		// ارجع قائمة كل الـ slaves للـ node الجديدة
		slavesMu.RLock()
		defer slavesMu.RUnlock()
		json.NewEncoder(w).Encode(shared.Response{
			Success: true,
			Message: "registered",
			Data:    slaves,
		})
	})

	// بتجيب قائمة الـ Slaves
	http.HandleFunc("/slaves", func(w http.ResponseWriter, r *http.Request) {
		slavesMu.RLock()
		defer slavesMu.RUnlock()
		json.NewEncoder(w).Encode(shared.Response{Success: true, Data: slaves})
	})

	// DB Operations
	http.HandleFunc("/create-db", handleCreateDB)
	http.HandleFunc("/tables", handleGetTables)
	http.HandleFunc("/create-table", handleCreateTable)
	http.HandleFunc("/insert", handleInsert)
	http.HandleFunc("/select", handleSelect)
	http.HandleFunc("/search", handleSearch)
	http.HandleFunc("/update", handleUpdate)
	http.HandleFunc("/delete", handleDelete)
	http.HandleFunc("/drop-table", handleDropTable)
	http.HandleFunc("/drop-db", handleDropDB)
	http.HandleFunc("/join", handleJoin)
	http.HandleFunc("/shutdown", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "Shutting down master..."})
		fmt.Println("🛑 Shutdown requested. Exiting...")
		go func() {
			time.Sleep(500 * time.Millisecond)
			os.Exit(0)
		}()
	})

	fmt.Println("🚀 Master running on port 8080")
	fmt.Println("================================")
	fmt.Println("Endpoints:")
	fmt.Println("  POST /create-table")
	fmt.Println("  POST /insert")
	fmt.Println("  POST /select")
	fmt.Println("  POST /update")
	fmt.Println("  POST /delete")
	fmt.Println("  POST /drop-table")
	fmt.Println("  POST /drop-db")
	fmt.Println("  POST /register")
	fmt.Println("  GET  /slaves")
	fmt.Println("  GET  /health")
	http.ListenAndServe(":8080", corsMiddleware(http.DefaultServeMux))
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
