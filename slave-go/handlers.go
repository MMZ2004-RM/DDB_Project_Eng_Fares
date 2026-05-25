package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"distributed-db/shared"
)

func handleHealth(w http.ResponseWriter, r *http.Request) {
	role := "slave"
	if getIsMaster() {
		role = "master"
	}
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: role + " is alive"})
}

func handleReplicate(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := applyRequest(req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "replicated"})
}

func handleSync(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()

	var newDB shared.Database
	if err := json.NewDecoder(r.Body).Decode(&newDB); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	db = &newDB
	saveDatabase()
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "synced"})
}

func handleSelect(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	rows, err := selectRows(req.Table, req.Where)
	if err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	json.NewEncoder(w).Encode(shared.Response{Success: true, Data: rows})
}

func handleGetTables(w http.ResponseWriter, r *http.Request) {
	mu.RLock()
	defer mu.RUnlock()
	json.NewEncoder(w).Encode(shared.Response{Success: true, Data: db.Tables})
}

// ===== Forward Write =====
// لما الـ Slave يستقبل write request — يبعته للـ Master
func handleForwardWrite(w http.ResponseWriter, r *http.Request) {
	// اقرأ الـ endpoint المطلوب من الـ URL
	endpoint := r.URL.Query().Get("endpoint")
	if endpoint == "" {
		endpoint = "/insert"
	}

	// لو انت المaster، نفذ مباشرة
	if getIsMaster() {
		switch endpoint {
		case "/insert":
			handleInsert(w, r)
		case "/update":
			handleUpdate(w, r)
		case "/delete":
			handleDelete(w, r)
		case "/create-table":
			handleCreateTable(w, r)
		default:
			handleInsert(w, r)
		}
		return
	}

	fmt.Printf("📨 Forwarding write request to master: %s\n", getMasterAddress()+endpoint)

	// اقرأ الـ body
	body, err := io.ReadAll(r.Body)
	if err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	// بعته للـ Master
	resp, err := http.Post(getMasterAddress()+endpoint, "application/json", bytes.NewBuffer(body))
	if err != nil {
		fmt.Printf("❌ Could not forward to master: %v\n", err)
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "master unavailable, try again later"})
		return
	}
	defer resp.Body.Close()

	// ارجع رد الـ Master للـ client
	var result shared.Response
	json.NewDecoder(resp.Body).Decode(&result)
	fmt.Printf("✅ Forward completed: %s\n", result.Message)
	json.NewEncoder(w).Encode(result)
}

// ===== Master Handlers =====

func handleCreateTable(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		// بعت للـ Master
		forwardToMaster(w, r, "/create-table")
		return
	}

	var req struct {
		Name    string          `json:"name"`
		Columns []shared.Column `json:"columns"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := createTable(req.Name, req.Columns); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToNodes(shared.Request{
		Type:  "CREATE_TABLE",
		Table: req.Name,
		Data:  map[string]string{"columns": toJSON(req.Columns)},
	})

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "table created"})
}

func handleInsert(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		forwardToMaster(w, r, "/insert")
		return
	}

	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := insertRow(req.Table, req.Data); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToNodes(req)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "row inserted"})
}

func handleUpdate(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		forwardToMaster(w, r, "/update")
		return
	}

	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := updateRows(req.Table, req.Data, req.Where); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToNodes(req)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "rows updated"})
}

func handleDelete(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		forwardToMaster(w, r, "/delete")
		return
	}

	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := deleteRows(req.Table, req.Where); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToNodes(req)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "rows deleted"})
}

func handleDropTable(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		forwardToMaster(w, r, "/drop-table")
		return
	}

	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := dropTable(req.Table); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToNodes(req)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "table dropped"})
}

func handleDropDB(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		forwardToMaster(w, r, "/drop-db")
		return
	}

	mu.Lock()
	defer mu.Unlock()

	db.Tables = make(map[string]shared.Table)
	saveDatabase()

	go replicateToNodes(shared.Request{Type: "DROP_DB"})
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "database dropped"})
}

// ===== Helper: Forward to Master =====
func forwardToMaster(w http.ResponseWriter, r *http.Request, endpoint string) {
	fmt.Printf("📨 Forwarding %s to master at %s\n", endpoint, getMasterAddress())

	body, err := io.ReadAll(r.Body)
	if err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	resp, err := http.Post(getMasterAddress()+endpoint, "application/json", bytes.NewBuffer(body))
	if err != nil {
		fmt.Printf("❌ Forward failed: %v\n", err)
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "master unavailable"})
		return
	}
	defer resp.Body.Close()

	var result shared.Response
	json.NewDecoder(resp.Body).Decode(&result)
	fmt.Printf("✅ Forward done: %s\n", result.Message)
	json.NewEncoder(w).Encode(result)
}

func handleShardInsert(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	mu.Lock()
	defer mu.Unlock()

	table, exists := db.Tables[req.Table]
	if !exists {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "table not found"})
		return
	}

	table.Rows = append(table.Rows, req.Data)
	db.Tables[req.Table] = table
	saveDatabase()

	fmt.Printf("📦 Shard insert: %v\n", req.Data)
	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "shard inserted"})
}

func toJSON(v interface{}) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func handleCreateDB(w http.ResponseWriter, r *http.Request) {
	if !getIsMaster() {
		forwardToMaster(w, r, "/create-db")
		return
	}

	var req struct {
		Name string `json:"name"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if req.Name == "" {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "database name is required"})
		return
	}

	loadDatabase(req.Name)

	go replicateToNodes(shared.Request{
		Type:  "CREATE_DB",
		Table: req.Name,
	})

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "database created/loaded: " + req.Name})
}

func handleSearch(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	tableName := r.URL.Query().Get("table")
	key := r.URL.Query().Get("key")
	value := r.URL.Query().Get("value")

	mu.RLock()
	table, exists := db.Tables[tableName]
	mu.RUnlock()

	if !exists {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "table not found"})
		return
	}

	var results []map[string]string
	for _, record := range table.Rows {
		if record[key] == value {
			results = append(results, record)
		}
	}

	json.NewEncoder(w).Encode(shared.Response{Success: true, Data: results})
}
