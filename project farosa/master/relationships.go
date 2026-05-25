package main

import (
	"fmt"
	"strings"

	"distributed-db/shared"
)

// بتعمل JOIN بين جدولين
func joinTables(mainTable string, join *shared.JoinRequest, where map[string]string) ([]map[string]string, error) {
	mu.RLock()
	defer mu.RUnlock()

	// جيب الجدولين
	table1, exists := db.Tables[mainTable]
	if !exists {
		return nil, fmt.Errorf("table %s not found", mainTable)
	}

	table2, exists := db.Tables[join.Table]
	if !exists {
		return nil, fmt.Errorf("table %s not found", join.Table)
	}

	// parse الـ ON condition: مثلاً "user_id=id"
	parts := strings.Split(join.On, "=")
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid join condition: %s", join.On)
	}

	leftKey := strings.TrimSpace(parts[0])  // user_id (من الجدول الأول)
	rightKey := strings.TrimSpace(parts[1]) // id (من الجدول التاني)

	var result []map[string]string

	// INNER JOIN
	for _, row1 := range table1.Rows {
		for _, row2 := range table2.Rows {
			if row1[leftKey] == row2[rightKey] {
				// ادمج الـ rows
				merged := make(map[string]string)

				// ضيف columns من الجدول الأول
				for k, v := range row1 {
					merged[mainTable+"."+k] = v
				}

				// ضيف columns من الجدول التاني
				for k, v := range row2 {
					merged[join.Table+"."+k] = v
				}

				// فلتر بالـ where لو موجود
				if matchesWhere(merged, where) {
					result = append(result, merged)
				}
			}
		}
	}

	// LEFT JOIN - ضيف rows من الجدول الأول حتى لو مفيش match
	if join.JoinType == "LEFT" {
		for _, row1 := range table1.Rows {
			found := false
			for _, row2 := range table2.Rows {
				if row1[leftKey] == row2[rightKey] {
					found = true
					break
				}
			}

			if !found {
				merged := make(map[string]string)
				for k, v := range row1 {
					merged[mainTable+"."+k] = v
				}
				if matchesWhere(merged, where) {
					result = append(result, merged)
				}
			}
		}
	}

	return result, nil
}

// بتتحقق لو الـ row بتطابق الـ where conditions
func matchesWhere(row map[string]string, where map[string]string) bool {
	if len(where) == 0 {
		return true
	}

	for k, v := range where {
		if row[k] != v {
			return false
		}
	}
	return true
}

// بتتحقق من الـ Foreign Key قبل الـ insert
func validateForeignKey(tableName string, row map[string]string) error {
	mu.RLock()
	defer mu.RUnlock()

	table, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table not found")
	}

	for _, col := range table.Columns {
		if col.ForeignKey == "" {
			continue
		}

		// parse الـ foreign key: مثلاً "users.id"
		parts := strings.Split(col.ForeignKey, ".")
		if len(parts) != 2 {
			continue
		}

		refTable := parts[0] // users
		refCol := parts[1]   // id

		// تحقق إن القيمة موجودة في الجدول المرجعي
		refTableData, exists := db.Tables[refTable]
		if !exists {
			return fmt.Errorf("referenced table %s not found", refTable)
		}

		value := row[col.Name]
		found := false
		for _, refRow := range refTableData.Rows {
			if refRow[refCol] == value {
				found = true
				break
			}
		}

		if !found {
			return fmt.Errorf("foreign key violation: %s=%s not found in %s.%s",
				col.Name, value, refTable, refCol)
		}
	}

	return nil
}
