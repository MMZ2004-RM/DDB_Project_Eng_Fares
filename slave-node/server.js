const express = require("express");
const axios = require("axios");
const {
  loadDatabase,
  applyRequest,
  selectRows,
  fullTextSearch,
  aggregate,
  getDB,
} = require("./storage");

const app = express();
app.use(express.json());
app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Headers", "Content-Type");
  res.header("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  if (req.method === "OPTIONS") return res.sendStatus(200);
  next();
});

const SLAVE_ID = process.env.SLAVE_ID || "slave-node";
const SLAVE_PORT = process.env.SLAVE_PORT || 8083;
const MASTER_ADDRESS = process.env.MASTER_ADDRESS || "http://localhost:8080";
const SLAVE_HOST = process.env.SLAVE_HOST || "localhost";
const SLAVE_ADDRESS = process.env.SLAVE_ADDRESS || `http://${SLAVE_HOST}:${SLAVE_PORT}`;

let isMaster = false;
let masterAddress = MASTER_ADDRESS;

// ===== Health Check =====
app.get("/health", (req, res) => {
  const role = isMaster ? "master" : "slave";
  res.json({ success: true, message: `${role} is alive` });
});

// ===== Replication =====
app.post("/replicate", (req, res) => {
  const result = applyRequest(req.body);
  res.json(result);
});

// ===== Sync كامل =====
app.post("/sync", (req, res) => {
  const db = getDB();
  Object.assign(db, req.body);
  const { saveDatabase } = require("./storage");
  saveDatabase();
  res.json({ success: true, message: "synced" });
});

// ===== Helper to forward write requests to master =====
async function forwardToMaster(req, res, endpoint) {
  try {
    const url = `${masterAddress}${endpoint}`;
    console.log(`📨 Forwarding to master: ${url}`);
    const resp = await axios.post(url, req.body);
    res.json(resp.data);
  } catch (err) {
    console.error(`❌ Forward failed: ${err.message}`);
    res.json({ success: false, message: "master unavailable" });
  }
}

// ===== Write / Schema / DB operations (Forwarded to Master) =====
app.post("/create-db", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/create-db");
  const { name } = req.body;
  loadDatabase(name);
  res.json({ success: true, message: `database created/loaded: ${name}` });
});

app.post("/create-table", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/create-table");
  res.json(applyRequest({ type: "CREATE_TABLE", table: req.body.name, data: { columns: JSON.stringify(req.body.columns) } }));
});

app.post("/insert", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/insert");
  res.json(applyRequest({ type: "INSERT", table: req.body.table, data: req.body.data }));
});

app.post("/update", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/update");
  res.json(applyRequest({ type: "UPDATE", table: req.body.table, data: req.body.data, where: req.body.where }));
});

app.post("/delete", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/delete");
  res.json(applyRequest({ type: "DELETE", table: req.body.table, where: req.body.where }));
});

app.post("/drop-table", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/drop-table");
  res.json(applyRequest({ type: "DROP_TABLE", table: req.body.table }));
});

app.post("/drop-db", (req, res) => {
  if (!isMaster) return forwardToMaster(req, res, "/drop-db");
  res.json(applyRequest({ type: "DROP_DB" }));
});

// ===== Select =====
app.post("/select", (req, res) => {
  const { table, where } = req.body;
  const { rows, error } = selectRows(table, where || {});
  if (error) return res.json({ success: false, message: error });
  res.json({ success: true, data: rows });
});

// ===== Get Tables =====
app.get("/tables", (req, res) => {
  res.json({ success: true, data: getDB().tables });
});

// ===== Shard Insert =====
app.post("/shard-insert", (req, res) => {
  const result = applyRequest({
    type: "INSERT",
    table: req.body.table,
    data: req.body.data,
  });
  res.json(result);
});

// ===== Election =====
app.post("/election", (req, res) => {
  const { new_master_id, new_master_address } = req.body;
  masterAddress = new_master_address;
  isMaster = false;
  console.log(`✅ New master: ${new_master_id} at ${new_master_address}`);
  res.json({ success: true, message: "acknowledged" });
});

// ===== Special Feature 1: Full-Text Search =====
app.post("/search", (req, res) => {
  /**
   * ده الـ special feature الأول بتاع الـ Node.js Slave
   * بيعمل Full-Text Search على أي جدول
   * بيرجع النتايج مرتبة حسب الـ relevance score
   */
  const { table, term } = req.body;
  if (!table || !term) {
    return res.json({ success: false, message: "table and term required" });
  }
  const result = fullTextSearch(table, term);
  if (result.error) return res.json({ success: false, message: result.error });
  res.json({ success: true, data: result });
});

// ===== Special Feature 2: Aggregations =====
app.post("/aggregate", (req, res) => {
  /**
   * ده الـ special feature التاني
   * بيعمل عمليات حسابية على الداتا:
   * SUM, AVG, MIN, MAX, COUNT
   */
  const { table, operation, column } = req.body;
  if (!table || !operation || !column) {
    return res.json({ success: false, message: "table, operation, column required" });
  }
  const result = aggregate(table, operation, column);
  if (result.error) return res.json({ success: false, message: result.error });
  res.json({ success: true, data: result });
});

// ===== Watch Master =====
function watchMaster() {
  setInterval(async () => {
    if (isMaster) return;
    try {
      const resp = await axios.get(`${masterAddress}/health`, { timeout: 2000 });
      if (resp.status !== 200) throw new Error("not ok");
    } catch {
      console.log("⚠️ Master is down! Node.js waiting for Go election...");
      // Node.js مش بيعمل election — بس بيستنى إعلان من الـ Go slave
      // لو جه /election request هيتحدث أوتوماتيك
    }
  }, 3000);
}

// ===== Register مع الـ Master =====
async function registerWithMaster() {
  try {
    await axios.post(`${MASTER_ADDRESS}/register`, {
      id: SLAVE_ID,
      address: SLAVE_ADDRESS,
      role: "slave",
      alive: true,
    });
    console.log(`✅ Registered with master at ${MASTER_ADDRESS}`);
  } catch (e) {
    console.log(`⚠️ Could not register with master: ${e.message}`);
  }
}

// ===== Start =====
loadDatabase();
console.log(`✅ Database loaded for ${SLAVE_ID}`);

registerWithMaster();
watchMaster();

app.listen(SLAVE_PORT, () => {
  console.log(`🚀 Node.js Slave (${SLAVE_ID}) running on port ${SLAVE_PORT}`);
  console.log("================================");
  console.log("Endpoints:");
  console.log("  POST /replicate");
  console.log("  POST /sync");
  console.log("  POST /select");
  console.log("  POST /search     ← Special Feature 1!");
  console.log("  POST /aggregate  ← Special Feature 2!");
  console.log("  GET  /tables");
  console.log("  GET  /health");
});