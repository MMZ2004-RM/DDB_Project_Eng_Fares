package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	"distributed-db/shared"
)

var masterAddress = "http://172.20.10.3:8080"

func main() {
	fmt.Println("🗄️  Distributed DB CLI")
	fmt.Println("======================")
	fmt.Println("Commands:")
	fmt.Println("  CREATE DB <name>")
	fmt.Println("  CREATE TABLE <name> (<col> <type>, ...)")
	fmt.Println("  INSERT INTO <table> VALUES (<val1>, <val2>, ...)")
	fmt.Println("  SELECT * FROM <table>")
	fmt.Println("  SELECT * FROM <table> WHERE <col>=<val>")
	fmt.Println("  UPDATE <table> SET <col>=<val> WHERE <col>=<val>")
	fmt.Println("  DELETE FROM <table> WHERE <col>=<val>")
	fmt.Println("  DROP TABLE <table>")
	fmt.Println("  DROP DB")
	fmt.Println("  JOIN <table1> WITH <table2> ON <col1>=<col2>")
	fmt.Println("  SHOW TABLES")
	fmt.Println("  SHOW SLAVES")
	fmt.Println("  exit")
	fmt.Println("======================")

	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("db> ")
		if !scanner.Scan() {
			break
		}

		input := strings.TrimSpace(scanner.Text())
		if input == "" {
			continue
		}
		if strings.ToLower(input) == "exit" {
			fmt.Println("Bye! 👋")
			break
		}

		result, err := processCommand(input)
		if err != nil {
			fmt.Printf("❌ Error: %v\n", err)
		} else {
			fmt.Printf("✅ %s\n", result)
		}
	}
}

func processCommand(input string) (string, error) {
	upper := strings.ToUpper(input)

	switch {
	case strings.HasPrefix(upper, "CREATE DB"):
		return handleCreateDB(input)
	case strings.HasPrefix(upper, "CREATE TABLE"):
		return handleCreateTable(input)
	case strings.HasPrefix(upper, "INSERT INTO"):
		return handleInsert(input)
	case strings.HasPrefix(upper, "SELECT"):
		return handleSelect(input)
	case strings.HasPrefix(upper, "UPDATE"):
		return handleUpdate(input)
	case strings.HasPrefix(upper, "DELETE FROM"):
		return handleDelete(input)
	case strings.HasPrefix(upper, "DROP TABLE"):
		return handleDropTable(input)
	case strings.HasPrefix(upper, "DROP DB"):
		return handleDropDB()
	case strings.HasPrefix(upper, "JOIN"):
		return handleJoin(input)
	case strings.HasPrefix(upper, "SHOW TABLES"):
		return handleShowTables()
	case strings.HasPrefix(upper, "SHOW SLAVES"):
		return handleShowSlaves()
	default:
		return "", fmt.Errorf("unknown command: %s", input)
	}
}

// CREATE DB mydb
func handleCreateDB(input string) (string, error) {
	dbName := strings.TrimSpace(strings.TrimPrefix(input, "CREATE DB "))
	dbName = strings.TrimSpace(strings.TrimPrefix(dbName, "create db "))

	body := map[string]interface{}{
		"name": dbName,
	}

	resp, err := postJSON("/create-db", body)
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// CREATE TABLE users (id int, name string, age int)
func handleCreateTable(input string) (string, error) {
	// استخرج اسم الجدول والـ columns
	input = strings.TrimPrefix(input, "CREATE TABLE ")
	input = strings.TrimPrefix(input, "create table ")

	parenStart := strings.Index(input, "(")
	parenEnd := strings.Index(input, ")")
	if parenStart == -1 || parenEnd == -1 {
		return "", fmt.Errorf("invalid syntax")
	}

	tableName := strings.TrimSpace(input[:parenStart])
	colStr := input[parenStart+1 : parenEnd]

	var columns []shared.Column
	for _, col := range strings.Split(colStr, ",") {
		parts := strings.Fields(strings.TrimSpace(col))
		if len(parts) != 2 {
			continue
		}
		columns = append(columns, shared.Column{Name: parts[0], Type: parts[1]})
	}

	body := map[string]interface{}{
		"name":    tableName,
		"columns": columns,
	}

	resp, err := postJSON("/create-table", body)
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// INSERT INTO users VALUES (1, Ahmed, 25)
func handleInsert(input string) (string, error) {
	input = strings.TrimPrefix(input, "INSERT INTO ")
	input = strings.TrimPrefix(input, "insert into ")

	parts := strings.SplitN(input, " VALUES ", 2)
	if len(parts) != 2 {
		parts = strings.SplitN(input, " values ", 2)
	}
	if len(parts) != 2 {
		return "", fmt.Errorf("invalid syntax")
	}

	tableName := strings.TrimSpace(parts[0])

	// جيب الـ columns من الـ Master
	tables, err := getTables()
	if err != nil {
		return "", err
	}

	table, exists := tables[tableName]
	if !exists {
		return "", fmt.Errorf("table %s not found", tableName)
	}

	// استخرج القيم
	valStr := strings.Trim(parts[1], "()")
	vals := strings.Split(valStr, ",")

	row := make(map[string]string)
	for i, col := range table.Columns {
		if i < len(vals) {
			row[col.Name] = strings.TrimSpace(vals[i])
		}
	}

	body := shared.Request{
		Type:  "INSERT",
		Table: tableName,
		Data:  row,
	}

	resp, err := postJSON("/insert", body)
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// SELECT * FROM users WHERE id=1
func handleSelect(input string) (string, error) {
	upper := strings.ToUpper(input)
	fromIdx := strings.Index(upper, " FROM ")
	if fromIdx == -1 {
		return "", fmt.Errorf("invalid syntax")
	}

	rest := input[fromIdx+6:]
	whereIdx := strings.Index(strings.ToUpper(rest), " WHERE ")

	tableName := ""
	where := make(map[string]string)

	if whereIdx == -1 {
		tableName = strings.TrimSpace(rest)
	} else {
		tableName = strings.TrimSpace(rest[:whereIdx])
		whereStr := rest[whereIdx+7:]
		for _, cond := range strings.Split(whereStr, " AND ") {
			kv := strings.Split(cond, "=")
			if len(kv) == 2 {
				where[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
			}
		}
	}

	body := shared.Request{
		Type:  "SELECT",
		Table: tableName,
		Where: where,
	}

	resp, err := postJSON("/select", body)
	if err != nil {
		return "", err
	}

	// عرض النتائج
	rowsJSON, _ := json.Marshal(resp.Data)
	var rows []map[string]string
	json.Unmarshal(rowsJSON, &rows)

	if len(rows) == 0 {
		return "No results found", nil
	}

	result := fmt.Sprintf("\n%d row(s) found:\n", len(rows))
	for _, row := range rows {
		result += fmt.Sprintf("  %v\n", row)
	}
	return result, nil
}

// UPDATE users SET name=Ali WHERE id=1
func handleUpdate(input string) (string, error) {
	upper := strings.ToUpper(input)

	setIdx := strings.Index(upper, " SET ")
	whereIdx := strings.Index(upper, " WHERE ")

	if setIdx == -1 || whereIdx == -1 {
		return "", fmt.Errorf("invalid syntax")
	}

	tableName := strings.TrimSpace(input[7:setIdx])
	setStr := input[setIdx+5 : whereIdx]
	whereStr := input[whereIdx+7:]

	data := make(map[string]string)
	for _, kv := range strings.Split(setStr, ",") {
		parts := strings.Split(kv, "=")
		if len(parts) == 2 {
			data[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}

	where := make(map[string]string)
	for _, kv := range strings.Split(whereStr, " AND ") {
		parts := strings.Split(kv, "=")
		if len(parts) == 2 {
			where[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}

	body := shared.Request{
		Type:  "UPDATE",
		Table: tableName,
		Data:  data,
		Where: where,
	}

	resp, err := postJSON("/update", body)
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// DELETE FROM users WHERE id=1
func handleDelete(input string) (string, error) {
	input = strings.TrimPrefix(input, "DELETE FROM ")
	input = strings.TrimPrefix(input, "delete from ")

	whereIdx := strings.Index(strings.ToUpper(input), " WHERE ")
	if whereIdx == -1 {
		return "", fmt.Errorf("invalid syntax")
	}

	tableName := strings.TrimSpace(input[:whereIdx])
	whereStr := input[whereIdx+7:]

	where := make(map[string]string)
	for _, kv := range strings.Split(whereStr, " AND ") {
		parts := strings.Split(kv, "=")
		if len(parts) == 2 {
			where[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}

	body := shared.Request{
		Type:  "DELETE",
		Table: tableName,
		Where: where,
	}

	resp, err := postJSON("/delete", body)
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// DROP TABLE users
func handleDropTable(input string) (string, error) {
	tableName := strings.TrimSpace(strings.TrimPrefix(input, "DROP TABLE "))
	tableName = strings.TrimSpace(strings.TrimPrefix(tableName, "drop table "))

	body := shared.Request{
		Type:  "DROP_TABLE",
		Table: tableName,
	}

	resp, err := postJSON("/drop-table", body)
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// DROP DB
func handleDropDB() (string, error) {
	resp, err := postJSON("/drop-db", shared.Request{Type: "DROP_DB"})
	if err != nil {
		return "", err
	}
	return resp.Message, nil
}

// JOIN orders WITH users ON user_id=id
func handleJoin(input string) (string, error) {
	input = strings.TrimPrefix(input, "JOIN ")
	input = strings.TrimPrefix(input, "join ")

	withIdx := strings.Index(strings.ToUpper(input), " WITH ")
	onIdx := strings.Index(strings.ToUpper(input), " ON ")

	if withIdx == -1 || onIdx == -1 {
		return "", fmt.Errorf("invalid syntax")
	}

	table1 := strings.TrimSpace(input[:withIdx])
	table2 := strings.TrimSpace(input[withIdx+6 : onIdx])
	on := strings.TrimSpace(input[onIdx+4:])

	body := shared.Request{
		Type:  "SELECT",
		Table: table1,
		Where: make(map[string]string),
		Join: &shared.JoinRequest{
			Table:    table2,
			On:       on,
			JoinType: "INNER",
		},
	}

	resp, err := postJSON("/join", body)
	if err != nil {
		return "", err
	}

	rowsJSON, _ := json.Marshal(resp.Data)
	var rows []map[string]string
	json.Unmarshal(rowsJSON, &rows)

	if len(rows) == 0 {
		return "No results found", nil
	}

	result := fmt.Sprintf("\n%d row(s) found:\n", len(rows))
	for _, row := range rows {
		result += fmt.Sprintf("  %v\n", row)
	}
	return result, nil
}

// SHOW TABLES
func handleShowTables() (string, error) {
	resp, err := getJSON("/tables")
	if err != nil {
		return "", err
	}

	tablesJSON, _ := json.Marshal(resp.Data)
	var tables map[string]shared.Table
	json.Unmarshal(tablesJSON, &tables)

	if len(tables) == 0 {
		return "No tables found", nil
	}

	result := "\nTables:\n"
	for name, table := range tables {
		result += fmt.Sprintf("  📋 %s (", name)
		cols := []string{}
		for _, col := range table.Columns {
			cols = append(cols, col.Name+":"+col.Type)
		}
		result += strings.Join(cols, ", ") + ")\n"
	}
	return result, nil
}

// SHOW SLAVES
func handleShowSlaves() (string, error) {
	resp, err := getJSON("/slaves")
	if err != nil {
		return "", err
	}

	slavesJSON, _ := json.Marshal(resp.Data)
	var slaves []shared.Node
	json.Unmarshal(slavesJSON, &slaves)

	if len(slaves) == 0 {
		return "No slaves connected", nil
	}

	result := "\nSlaves:\n"
	for _, s := range slaves {
		status := "🟢 alive"
		if !s.Alive {
			status = "🔴 down"
		}
		result += fmt.Sprintf("  %s | %s | %s\n", s.ID, s.Address, status)
	}
	return result, nil
}

// Helper functions
func getTables() (map[string]shared.Table, error) {
	resp, err := getJSON("/tables")
	if err != nil {
		return nil, err
	}

	tablesJSON, _ := json.Marshal(resp.Data)
	var tables map[string]shared.Table
	json.Unmarshal(tablesJSON, &tables)
	return tables, nil
}

func postJSON(endpoint string, body interface{}) (*shared.Response, error) {
	data, _ := json.Marshal(body)
	resp, err := http.Post(masterAddress+endpoint, "application/json", bytes.NewBuffer(data))
	if err != nil {
		return nil, fmt.Errorf("could not connect to master: %v", err)
	}
	defer resp.Body.Close()

	var result shared.Response
	json.NewDecoder(resp.Body).Decode(&result)
	return &result, nil
}

func getJSON(endpoint string) (*shared.Response, error) {
	resp, err := http.Get(masterAddress + endpoint)
	if err != nil {
		return nil, fmt.Errorf("could not connect to master: %v", err)
	}
	defer resp.Body.Close()

	var result shared.Response
	json.NewDecoder(resp.Body).Decode(&result)
	return &result, nil
}
