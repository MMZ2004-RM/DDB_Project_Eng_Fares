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

	file, err := os.ReadFile(name + "_data.json")
	if err != nil {
		db = &shared.Database{
			Name:   name,
			Tables: make(map[string]shared.Table),
		}
		data, _ := json.MarshalIndent(db, "", "  ")
		os.WriteFile(name+"_data.json", data, 0644)
		return
	}

	db = &shared.Database{}
	json.Unmarshal(file, db)
}

// بدون lock هنا لأن اللي بيكلمها بيشيل الـ lock
func saveDatabase() error {
	data, err := json.MarshalIndent(db, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(db.Name+"_data.json", data, 0644)
}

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
		return os.ErrNotExist
	}

	table.Rows = append(table.Rows, row)
	db.Tables[tableName] = table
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

func updateRows(tableName string, data map[string]string, where map[string]string) error {
	mu.Lock()
	defer mu.Unlock()

	table, exists := db.Tables[tableName]
	if !exists {
		return os.ErrNotExist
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
		return os.ErrNotExist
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
