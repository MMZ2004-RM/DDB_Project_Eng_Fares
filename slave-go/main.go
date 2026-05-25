package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"distributed-db/shared"
)

var (
	slaveID       string
	slaveHost     string
	slavePort     string
	slaveAddress  string
	masterAddress string
	isMaster      bool
	allNodes      []shared.Node
	nodesMu       sync.RWMutex

	// stateMu protects isMaster and masterAddress from concurrent access
	// by HTTP handlers and the background watchMaster goroutine
	stateMu sync.RWMutex
)

func main() {
	slaveID = getEnv("SLAVE_ID", "slave-1")
	slaveHost = getEnv("SLAVE_HOST", "localhost")
	slavePort = getEnv("SLAVE_PORT", "8081")
	slaveAddress = fmt.Sprintf("http://%s:%s", slaveHost, slavePort)
	stateMu.Lock()
	masterAddress = getEnv("MASTER_ADDRESS", "http://localhost:8080")
	stateMu.Unlock()

	loadDatabase("mydb")
	fmt.Printf("✅ Database loaded for %s\n", slaveID)

	registerWithMaster()

	// MQ channel simulates a message queue broker (e.g., RabbitMQ/Kafka)
	// Start replication queue consumer
	// Start replication queue consumer
	startMQConsumer()
	fmt.Println("✅ Message Queue consumer started")

	// ابدأ الـ healthcheck على الـ Master
	go watchMaster()
	http.HandleFunc("/shard-insert", handleShardInsert)
	http.HandleFunc("/health", handleHealth)
	http.HandleFunc("/replicate", handleReplicate)
	http.HandleFunc("/sync", handleSync)
	http.HandleFunc("/select", handleSelect)
	http.HandleFunc("/search", handleSearch)
	http.HandleFunc("/tables", handleGetTables)
	http.HandleFunc("/shutdown", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "Shutting down slave..."})
		fmt.Println("🛑 Shutdown requested. Exiting...")
		go func() {
			time.Sleep(500 * time.Millisecond)
			os.Exit(0)
		}()
	})

	// Endpoints جديدة للـ Fault Tolerance
	http.HandleFunc("/election", handleElection)
	http.HandleFunc("/promote", handlePromote)
	http.HandleFunc("/forward-insert", handleForwardWrite)
	// Master endpoints (هتتفعل لو اتحول Master)
	http.HandleFunc("/create-db", handleCreateDB)
	http.HandleFunc("/create-table", handleCreateTable)
	http.HandleFunc("/insert", handleInsert)
	http.HandleFunc("/update", handleUpdate)
	http.HandleFunc("/delete", handleDelete)
	http.HandleFunc("/drop-table", handleDropTable)
	http.HandleFunc("/drop-db", handleDropDB)
	http.HandleFunc("/register", handleRegister)
	http.HandleFunc("/add-node", func(w http.ResponseWriter, r *http.Request) {
		var node shared.Node
		json.NewDecoder(r.Body).Decode(&node)
		nodesMu.Lock()
		found := false
		for _, n := range allNodes {
			if n.ID == node.ID {
				found = true
				break
			}
		}
		if !found {
			allNodes = append(allNodes, node)
			fmt.Printf("📋 Added node: %s (%s)\n", node.ID, node.Address)
		}
		nodesMu.Unlock()
		json.NewEncoder(w).Encode(shared.Response{Success: true})
	})
	http.HandleFunc("/slaves", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		nodesMu.RLock()
		defer nodesMu.RUnlock()
		json.NewEncoder(w).Encode(shared.Response{Success: true, Data: allNodes})
	})
	fmt.Printf("🚀 Slave (%s) running on port %s\n", slaveID, slavePort)
	http.ListenAndServe(":"+slavePort, corsMiddleware(http.DefaultServeMux))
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

// بتراقب الـ Master كل 3 ثواني
func watchMaster() {
	for {
		time.Sleep(3 * time.Second)
		if getIsMaster() {
			continue
		}

		mAddr := getMasterAddress()
		resp, err := http.Get(mAddr + "/health")
		if err != nil || resp.StatusCode != 200 {
			fmt.Println("⚠️ Master is down! Starting election...")
			startElection()
		}
	}
}

// بتبدأ election وتعلن نفسها Master
func startElection() {
	fmt.Println("🗳️ Starting election...")

	// جيب كل الـ nodes المتاحة
	nodesMu.RLock()
	allAlive := []shared.Node{}
	for _, n := range allNodes {
		allAlive = append(allAlive, n)
	}
	nodesMu.RUnlock() // هنا بس — مش defer

	// ضيف نفسك
	allAlive = append(allAlive, shared.Node{
		ID:      slaveID,
		Address: slaveAddress,
	})

	// الـ node اللي عندها أصغر ID تبقى Master
	winnerID := slaveID
	winnerAddr := slaveAddress

	for _, n := range allAlive {
		if n.ID < winnerID {
			winnerID = n.ID
			winnerAddr = n.Address
		}
	}

	_ = winnerAddr

	// لو انت الفايز
	if winnerID == slaveID {
		setIsMaster(true)
		setMasterAddress(slaveAddress)
		fmt.Printf("👑 %s is now the Master!\n", slaveID)

		msg := shared.ElectionMessage{
			NewMasterID:      slaveID,
			NewMasterAddress: getMasterAddress(),
		}
		data, _ := json.Marshal(msg)

		// بلّغ كل الـ nodes في نفس الوقت
		var wg sync.WaitGroup
		nodesMu.RLock()
		for _, node := range allNodes {
			if node.ID == slaveID {
				continue
			}
			wg.Add(1)
			go func(n shared.Node) {
				defer wg.Done()
				http.Post(n.Address+"/election", "application/json", bytes.NewBuffer(data))
			}(node)
		}
		nodesMu.RUnlock()
		wg.Wait()
	} else {
		fmt.Printf("⏳ Waiting for %s to become Master...\n", winnerID)
	}
}

// بتستقبل إعلان Master جديد
func handleElection(w http.ResponseWriter, r *http.Request) {
	var msg shared.ElectionMessage
	json.NewDecoder(r.Body).Decode(&msg)

	setMasterAddress(msg.NewMasterAddress)
	setIsMaster(false)
	fmt.Printf("✅ New master is %s at %s\n", msg.NewMasterID, msg.NewMasterAddress)

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "acknowledged"})
}

// بتتحول Master لو الـ Master الأصلي طلب
func handlePromote(w http.ResponseWriter, r *http.Request) {
	setIsMaster(true)
	fmt.Printf("👑 %s promoted to Master\n", slaveID)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "promoted"})
}

// بتسجل Slave جديد (لما يبقى Master)
func handleRegister(w http.ResponseWriter, r *http.Request) {
	var node shared.Node
	json.NewDecoder(r.Body).Decode(&node)
	node.Alive = true

	nodesMu.Lock()
	defer nodesMu.Unlock()

	for _, n := range allNodes {
		if n.ID == node.ID {
			json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "already registered"})
			return
		}
	}

	allNodes = append(allNodes, node)
	fmt.Printf("✅ Node registered: %s\n", node.ID)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "registered"})
}

func registerWithMaster() {
	node := shared.Node{
		ID:      slaveID,
		Address: slaveAddress,
		Role:    "slave",
		Alive:   true,
	}

	data, _ := json.Marshal(node)
	mAddr := getMasterAddress()
	resp, err := http.Post(mAddr+"/register", "application/json", bytes.NewBuffer(data))
	if err != nil {
		fmt.Printf("⚠️ Could not register with master: %v\n", err)
		return
	}
	defer resp.Body.Close()

	// استقبل قائمة الـ slaves من الـ Master
	var result shared.Response
	json.NewDecoder(resp.Body).Decode(&result)

	if result.Data != nil {
		nodesJSON, _ := json.Marshal(result.Data)
		var nodes []shared.Node
		json.Unmarshal(nodesJSON, &nodes)

		nodesMu.Lock()
		for _, n := range nodes {
			if n.ID != slaveID {
				allNodes = append(allNodes, n)
				fmt.Printf("📋 Known node: %s (%s)\n", n.ID, n.Address)
			}
		}
		nodesMu.Unlock()
	}

	mAddr = getMasterAddress()
	fmt.Printf("✅ Registered with master at %s\n", mAddr)
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func getIsMaster() bool {
	// stateMu protects isMaster and masterAddress from concurrent access
	// by HTTP handlers and the background watchMaster goroutine
	stateMu.RLock()
	defer stateMu.RUnlock()
	return isMaster
}

func setIsMaster(val bool) {
	// stateMu protects isMaster and masterAddress from concurrent access
	// by HTTP handlers and the background watchMaster goroutine
	stateMu.Lock()
	defer stateMu.Unlock()
	isMaster = val
}

func getMasterAddress() string {
	// stateMu protects isMaster and masterAddress from concurrent access
	// by HTTP handlers and the background watchMaster goroutine
	stateMu.RLock()
	defer stateMu.RUnlock()
	return masterAddress
}

func setMasterAddress(val string) {
	// stateMu protects isMaster and masterAddress from concurrent access
	// by HTTP handlers and the background watchMaster goroutine
	stateMu.Lock()
	defer stateMu.Unlock()
	masterAddress = val
}
