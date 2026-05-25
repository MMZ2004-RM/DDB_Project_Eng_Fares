package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"net/http"

	"distributed-db/shared"
)

// بتحسب الـ shard index لأي value
func getShardIndex(key string, totalNodes int) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32()) % totalNodes
}

// بتحدد فين الـ row دي المفروض تتحفظ
func getShardNode(row map[string]string, shardKey string) (int, *shared.Node) {
	slavesMu.RLock()
	defer slavesMu.RUnlock()

	// المجموع = Master + كل الـ Slaves
	totalNodes := 1 + len(slaves)

	value := row[shardKey]
	if value == "" {
		value = "default"
	}

	shardIndex := getShardIndex(value, totalNodes)

	// لو الـ index = 0 يبقى على الـ Master نفسه
	if shardIndex == 0 {
		return 0, nil
	}

	// غير كده ابعته للـ Slave المناسب
	slaveIndex := shardIndex - 1
	if slaveIndex < len(slaves) && slaves[slaveIndex].Alive {
		return shardIndex, &slaves[slaveIndex]
	}

	// لو الـ Slave مش alive، احفظ على الـ Master
	return 0, nil
}

// بتعمل insert مع الـ sharding
func shardedInsert(req shared.Request) error {
	shardKey := req.ShardKey
	if shardKey == "" {
		shardKey = "id"
	}

	shardIndex, targetNode := getShardNode(req.Data, shardKey)

	if targetNode == nil {
		// احفظ على الـ Master
		fmt.Printf("📦 Shard %d → Master\n", shardIndex)
		return insertRow(req.Table, req.Data)
	}

	// ابعت للـ Slave المناسب
	fmt.Printf("📦 Shard %d → %s\n", shardIndex, targetNode.ID)
	data, _ := json.Marshal(req)
	resp, err := http.Post(targetNode.Address+"/shard-insert", "application/json", bytes.NewBuffer(data))
	if err != nil {
		// لو فشل، احفظ على الـ Master
		fmt.Printf("⚠️ Shard failed, saving on master\n")
		return insertRow(req.Table, req.Data)
	}
	defer resp.Body.Close()
	return nil
}

// بتجمع الداتا من كل الـ nodes
func shardedSelect(req shared.Request) ([]map[string]string, error) {
	// جيب من الـ Master
	localRows, _ := selectRows(req.Table, req.Where)
	allRows := localRows

	// جيب من كل الـ Slaves بردو
	slavesMu.RLock()
	defer slavesMu.RUnlock()

	for _, slave := range slaves {
		if !slave.Alive {
			continue
		}

		data, _ := json.Marshal(req)
		resp, err := http.Post(slave.Address+"/select", "application/json", bytes.NewBuffer(data))
		if err != nil {
			continue
		}
		defer resp.Body.Close()

		var response shared.Response
		json.NewDecoder(resp.Body).Decode(&response)

		if response.Success && response.Data != nil {
			rowsJSON, _ := json.Marshal(response.Data)
			var rows []map[string]string
			json.Unmarshal(rowsJSON, &rows)
			allRows = append(allRows, rows...)
		}
	}

	// شيل التكرار
	seen := make(map[string]bool)
	var unique []map[string]string
	for _, row := range allRows {
		key, _ := json.Marshal(row)
		if !seen[string(key)] {
			seen[string(key)] = true
			unique = append(unique, row)
		}
	}

	return unique, nil
}
