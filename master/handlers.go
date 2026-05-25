package main

import (
	"encoding/json"
	"net/http"

	"distributed-db/shared"
)

func handleGetTables(w http.ResponseWriter, r *http.Request) {
	mu.RLock()
	defer mu.RUnlock()

	json.NewEncoder(w).Encode(shared.Response{
		Success: true,
		Data:    db.Tables,
	})
}

func handleCreateTable(w http.ResponseWriter, r *http.Request) {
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

	go replicateToSlaves(shared.Request{
		Type:  "CREATE_TABLE",
		Table: req.Name,
		Data:  map[string]string{"columns": toJSON(req.Columns)},
	})

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "table created"})
}

func handleInsert(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := shardedInsert(req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	// بس replicate لو مش shard insert
	if req.ShardKey == "" {
		go replicateToSlaves(req)
	}

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "row inserted"})
}

func handleSelect(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	rows, err := shardedSelect(req)
	if err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	json.NewEncoder(w).Encode(shared.Response{Success: true, Data: rows})
}

func handleUpdate(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := updateRows(req.Table, req.Data, req.Where); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToSlaves(req)

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "rows updated"})
}

func handleDelete(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := deleteRows(req.Table, req.Where); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToSlaves(req)

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "rows deleted"})
}

func handleDropTable(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if err := dropTable(req.Table); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	go replicateToSlaves(req)

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "table dropped"})
}

func handleDropDB(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()

	db.Tables = make(map[string]shared.Table)
	saveDatabase()

	go replicateToSlaves(shared.Request{Type: "DROP_DB"})

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "database dropped"})
}

func toJSON(v interface{}) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func handleJoin(w http.ResponseWriter, r *http.Request) {
	var req shared.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "invalid request"})
		return
	}

	if req.Join == nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: "join config required"})
		return
	}

	rows, err := joinTables(req.Table, req.Join, req.Where)
	if err != nil {
		json.NewEncoder(w).Encode(shared.Response{Success: false, Message: err.Error()})
		return
	}

	json.NewEncoder(w).Encode(shared.Response{Success: true, Data: rows})
}

// handleCreateDB processes a request to create a new database or use an existing one.
func handleCreateDB(w http.ResponseWriter, r *http.Request) {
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

	go replicateToSlaves(shared.Request{
		Type:  "CREATE_DB",
		Table: req.Name,
	})

	json.NewEncoder(w).Encode(shared.Response{Success: true, Message: "database created/loaded: " + req.Name})
}

// handleSearch handles filtering search queries based on an attribute key and value.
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
