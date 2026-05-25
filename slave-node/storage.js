const fs = require("fs");
const path = require("path");

const DATA_FILE = "node-data.json";

let db = { name: "mydb", tables: {} };

function getDataFile(name) {
  return `${name}_node-data.json`;
}

// بتحمل الداتا من الـ disk
function loadDatabase(name = "mydb") {
  const file = getDataFile(name);
  if (fs.existsSync(file)) {
    const raw = fs.readFileSync(file, "utf8");
    db = JSON.parse(raw);
  } else {
    db = { name: name, tables: {} };
    saveDatabase();
  }
}

// بتحفظ الداتا على الـ disk
function saveDatabase() {
  const file = getDataFile(db.name);
  fs.writeFileSync(file, JSON.stringify(db, null, 2));
}

// بتطبق أي request على الداتا
function applyRequest(req) {
  const { type, table, data, where } = req;

  switch (type) {
    case "CREATE_DB":
      db.name = table;
      db.tables = {};
      break;

    case "CREATE_TABLE":
      const columns = JSON.parse(data?.columns || "[]");
      db.tables[table] = { name: table, columns, rows: [] };
      break;

    case "INSERT":
      if (!db.tables[table]) return { success: false, message: "table not found" };
      db.tables[table].rows.push(data);
      break;

    case "UPDATE":
      if (!db.tables[table]) return { success: false, message: "table not found" };
      db.tables[table].rows = db.tables[table].rows.map((row) => {
        const match = Object.entries(where || {}).every(([k, v]) => row[k] === v);
        return match ? { ...row, ...data } : row;
      });
      break;

    case "DELETE":
      if (!db.tables[table]) return { success: false, message: "table not found" };
      db.tables[table].rows = db.tables[table].rows.filter((row) => {
        return !Object.entries(where || {}).every(([k, v]) => row[k] === v);
      });
      break;

    case "DROP_TABLE":
      delete db.tables[table];
      break;

    case "DROP_DB":
      db.tables = {};
      break;
  }

  saveDatabase();
  return { success: true, message: "ok" };
}

// بتجيب الـ rows مع فلتر
function selectRows(tableName, where = {}) {
  if (!db.tables[tableName]) return { rows: null, error: "table not found" };
  const rows = db.tables[tableName].rows;
  if (Object.keys(where).length === 0) return { rows, error: null };
  const filtered = rows.filter((row) =>
    Object.entries(where).every(([k, v]) => row[k] === v)
  );
  return { rows: filtered, error: null };
}

// ===== الـ Special Feature: Full-Text Search =====
function fullTextSearch(tableName, searchTerm) {
  if (!db.tables[tableName]) return { results: null, error: "table not found" };

  const rows = db.tables[tableName].rows;
  const term = searchTerm.toLowerCase();

  const results = rows
    .map((row) => {
      // احسب الـ relevance score لكل row
      let score = 0;
      const matches = [];

      Object.entries(row).forEach(([col, val]) => {
        const valStr = String(val).toLowerCase();
        if (valStr === term) {
          score += 10; // exact match
          matches.push({ column: col, value: val, match: "exact" });
        } else if (valStr.includes(term)) {
          score += 5; // partial match
          matches.push({ column: col, value: val, match: "partial" });
        }
      });

      return { row, score, matches };
    })
    .filter((r) => r.score > 0)
    .sort((a, b) => b.score - a.score); // رتب حسب الـ relevance

  return {
    results,
    total: results.length,
    search_term: searchTerm,
  };
}

// ===== الـ Special Feature: Aggregations =====
function aggregate(tableName, operation, column) {
  if (!db.tables[tableName]) return { result: null, error: "table not found" };

  const rows = db.tables[tableName].rows;
  const values = rows
    .map((r) => parseFloat(r[column]))
    .filter((v) => !isNaN(v));

  if (values.length === 0) return { result: null, error: "no numeric values found" };

  let result;
  switch (operation.toUpperCase()) {
    case "SUM":   result = values.reduce((a, b) => a + b, 0); break;
    case "AVG":   result = values.reduce((a, b) => a + b, 0) / values.length; break;
    case "MIN":   result = Math.min(...values); break;
    case "MAX":   result = Math.max(...values); break;
    case "COUNT": result = values.length; break;
    default: return { result: null, error: "unknown operation" };
  }

  return { result, operation, column, table: tableName };
}

module.exports = {
  loadDatabase,
  saveDatabase,
  applyRequest,
  selectRows,
  fullTextSearch,
  aggregate,
  getDB: () => db,
};