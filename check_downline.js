import Database from "better-sqlite3";
import { fileURLToPath } from "url";
import { dirname, resolve } from "path";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

const DB_FILE = "migration.db";
const TARGET_ADDRESS = "0x5B7E21FEB9C32c2b4C11E8A124C07c357B005052";

try {
  const dbPath = resolve(__dirname, DB_FILE);
  const db = new Database(dbPath, { readonly: true });

  // 1. Cari nama tabel
  const table = db
    .prepare("SELECT name FROM sqlite_master WHERE type='table' LIMIT 1")
    .get();

  if (!table) {
    console.error("Tabel tidak ditemukan.");
    process.exit(1);
  }

  // 2. Ambil data
  const rows = db.prepare(`SELECT * FROM ${table.name}`).all();

  // 3. Bangun Network
  const network = {};
  rows.forEach((row) => {
    const values = Object.values(row);
    const user = String(values[0]).toLowerCase().trim();
    const referrer = String(values[1]).toLowerCase().trim();

    if (!network[referrer]) network[referrer] = [];
    network[referrer].push(user);
  });

  // 4. Hitung Downline
  const target = TARGET_ADDRESS.toLowerCase().trim();
  if (!network[target]) {
    console.log(`\nAddress ${TARGET_ADDRESS} tidak memiliki downline.`);
  } else {
    let queue = [...network[target]];
    let directCount = queue.length;
    let allDownlines = new Set();
    let directList = [...queue];

    while (queue.length > 0) {
      const currentUser = queue.shift();
      if (!allDownlines.has(currentUser)) {
        allDownlines.add(currentUser);
        if (network[currentUser]) {
          queue.push(...network[currentUser]);
        }
      }
    }

    console.log("\n================ HASIL ANALISIS ================");
    console.log(`Target Address : ${TARGET_ADDRESS}`);
    console.log(`Total Downline : ${allDownlines.size}`);
    console.log(`Direct (Lvl 1) : ${directCount}`);
    console.log(`Indirect (Lvl 2+): ${allDownlines.size - directCount}`);
    console.log("================================================");
  }

  db.close();
} catch (err) {
  console.error("Terjadi kesalahan:", err.message);
}
