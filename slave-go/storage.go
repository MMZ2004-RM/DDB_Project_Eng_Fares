package main

import (
	"encoding/json"
	"os"
	"sync"

	"distributed-db/shared"
)

var (
	db *shared.Database
	mu sync.RWMutex
)

func loadDatabase(name string) {
	mu.Lock()
	defer mu.Unlock()

	file, err := os.ReadFile(name + "_slave-data.json")
	if err != nil {
		db = &shared.Database{
			Name:   name,
			Tables: make(map[string]shared.Table),
		}
		data, _ := json.MarshalIndent(db, "", "  ")
		os.WriteFile(name+"_slave-data.json", data, 0644)
		return
	}

	db = &shared.Database{}
	json.Unmarshal(file, db)
}

func saveDatabase() error {
	data, err := json.MarshalIndent(db, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(db.Name+"_slave-data.json", data, 0644)
}

func applyRequest(req shared.Request) error {
	mu.Lock()
	defer mu.Unlock()

	switch req.Type {
	case "CREATE_DB":
		db.Name = req.Table
		db.Tables = make(map[string]shared.Table)

	case "CREATE_TABLE":
		var columns []shared.Column
		json.Unmarshal([]byte(req.Data["columns"]), &columns)
		db.Tables[req.Table] = shared.Table{
			Name:    req.Table,
			Columns: columns,
			Rows:    []map[string]string{},
		}

	case "INSERT":
		table := db.Tables[req.Table]
		table.Rows = append(table.Rows, req.Data)
		db.Tables[req.Table] = table

	case "UPDATE":
		table := db.Tables[req.Table]
		for i, row := range table.Rows {
			match := true
			for k, v := range req.Where {
				if row[k] != v {
					match = false
					break
				}
			}
			if match {
				for k, v := range req.Data {
					table.Rows[i][k] = v
				}
			}
		}
		db.Tables[req.Table] = table

	case "DELETE":
		table := db.Tables[req.Table]
		var remaining []map[string]string
		for _, row := range table.Rows {
			match := true
			for k, v := range req.Where {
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
		db.Tables[req.Table] = table

	case "DROP_TABLE":
		delete(db.Tables, req.Table)

	case "DROP_DB":
		db.Tables = make(map[string]shared.Table)
	}

	return saveDatabase()
}

func selectRows(tableName string, where map[string]string) ([]map[string]string, error) {
	mu.RLock()
	defer mu.RUnlock()

	table, exists := db.Tables[tableName]
	if !exists {
		return nil, os.ErrNotExist
	}

	if len(where) == 0 {
		return table.Rows, nil
	}

	var result []map[string]string
	for _, row := range table.Rows {
		match := true
		for k, v := range where {
			if row[k] != v {
				match = false
				break
			}
		}
		if match {
			result = append(result, row)
		}
	}
	return result, nil
}
