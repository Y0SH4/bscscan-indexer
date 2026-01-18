import { ethers } from "ethers";
import Database from "better-sqlite3";

const RPC_URL = "https://bsc-mainnet.public.blastapi.io";
const OLD_CONTRACT = "0xf4A5603A0B0d4a7BbDC943CcFcDC2a6E75741A0e";

const START_BLOCK = 58038338;
const END_BLOCK = 73261345;

const STEP = 1500;

const MAX_RETRIES = 3;
const RETRY_DELAY = 2000; // ms

const ABI = ["event Registration(address referee, address referrer)"];

const db = new Database("migration.db");

db.prepare(
  `
  CREATE TABLE IF NOT EXISTS registrations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user TEXT NOT NULL,
    referral TEXT NOT NULL,
    tx_hash TEXT UNIQUE,
    block_number INTEGER,
    block_timestamp INTEGER
  )
`,
).run();

db.prepare(`CREATE INDEX IF NOT EXISTS idx_user ON registrations(user)`).run();
db.prepare(
  `CREATE INDEX IF NOT EXISTS idx_referral ON registrations(referral)`,
).run();
db.prepare(
  `CREATE INDEX IF NOT EXISTS idx_block ON registrations(block_number)`,
).run();

db.prepare(
  `
  CREATE TABLE IF NOT EXISTS sync_progress (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_synced_block INTEGER NOT NULL
  )
`,
).run();

const provider = new ethers.JsonRpcProvider(RPC_URL);
const contract = new ethers.Contract(OLD_CONTRACT, ABI, provider);

const insertStmt = db.prepare(`
  INSERT OR IGNORE INTO registrations
  (user, referral, tx_hash, block_number, block_timestamp)
  VALUES (?, ?, ?, ?, ?)
`);

const updateProgressStmt = db.prepare(`
  INSERT OR REPLACE INTO sync_progress (id, last_synced_block)
  VALUES (1, ?)
`);

const getProgressStmt = db.prepare(`
  SELECT last_synced_block FROM sync_progress WHERE id = 1
`);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchEventsWithRetry(fromBlock, toBlock, retries = 0) {
  try {
    const events = await contract.queryFilter(
      contract.filters.Registration(),
      fromBlock,
      toBlock,
    );
    return events;
  } catch (error) {
    if (retries < MAX_RETRIES) {
      console.warn(
        `⚠️  Retry ${retries + 1}/${MAX_RETRIES} for blocks ${fromBlock}-${toBlock}`,
      );
      await sleep(RETRY_DELAY * (retries + 1));
      return fetchEventsWithRetry(fromBlock, toBlock, retries + 1);
    }
    throw error;
  }
}

function getLastSyncedBlock() {
  const row = getProgressStmt.get();
  return row ? row.last_synced_block : START_BLOCK - 1;
}

async function run() {
  console.log("🚀 Starting migration...");
  console.log(`📦 Contract: ${OLD_CONTRACT}`);
  console.log(`📊 Range: ${START_BLOCK} → ${END_BLOCK}`);
  console.log(`⚡ Step: ${STEP} blocks\n`);

  // Cek koneksi RPC
  try {
    const network = await provider.getNetwork();
    console.log(
      `🌐 Connected to network: ${network.name} (chainId: ${network.chainId})\n`,
    );
  } catch (error) {
    console.error("❌ Failed to connect to RPC:", error.message);
    return;
  }

  let fromBlock = Math.max(getLastSyncedBlock() + 1, START_BLOCK);

  if (fromBlock > START_BLOCK) {
    console.log(`📌 Resuming from block ${fromBlock}\n`);
  }

  let totalEvents = 0;
  const startTime = Date.now();

  try {
    while (fromBlock <= END_BLOCK) {
      const toBlock = Math.min(fromBlock + STEP - 1, END_BLOCK);
      const progress = (
        ((toBlock - START_BLOCK) / (END_BLOCK - START_BLOCK)) *
        100
      ).toFixed(2);

      console.log(`[${progress}%] Fetching blocks ${fromBlock} → ${toBlock}`);

      try {
        const events = await fetchEventsWithRetry(fromBlock, toBlock);

        if (events.length > 0) {
          const insertTx = db.transaction(() => {
            for (const e of events) {
              const result = insertStmt.run(
                e.args.referee.toLowerCase(),
                e.args.referrer.toLowerCase(),
                e.transactionHash,
                e.blockNumber,
                0,
              );

              if (result.changes > 0) {
                totalEvents++;
              }
            }
          });

          insertTx();
          console.log(
            `  ✓ Found ${events.length} events (${totalEvents} total)`,
          );
        }

        updateProgressStmt.run(toBlock);
      } catch (error) {
        console.error(
          `❌ Error at blocks ${fromBlock}-${toBlock}:`,
          error.message,
        );
        console.log("💾 Progress saved. You can resume later.");
        throw error;
      }

      fromBlock = toBlock + 1;

      await sleep(100);
    }

    const duration = ((Date.now() - startTime) / 1000).toFixed(2);
    console.log(`\n✅ Migration complete!`);
    console.log(`📈 Total events: ${totalEvents}`);
    console.log(`⏱️  Duration: ${duration}s`);

    const stats = db
      .prepare(
        `
      SELECT 
        COUNT(*) as total,
        MIN(block_number) as first_block,
        MAX(block_number) as last_block,
        COUNT(DISTINCT user) as unique_users,
        COUNT(DISTINCT referral) as unique_referrals
      FROM registrations
    `,
      )
      .get();

    console.log(`\n📊 Database Stats:`);
    console.log(`   Total registrations: ${stats.total}`);
    console.log(`   Unique users: ${stats.unique_users}`);
    console.log(`   Unique referrals: ${stats.unique_referrals}`);
    console.log(`   Block range: ${stats.first_block} - ${stats.last_block}`);

    console.log(`\n👥 Top 10 Referrals:`);
    const topReferrals = db
      .prepare(
        `
      SELECT referral, COUNT(*) as count
      FROM registrations
      GROUP BY referral
      ORDER BY count DESC
      LIMIT 10
    `,
      )
      .all();

    topReferrals.forEach((r, i) => {
      console.log(`   ${i + 1}. ${r.referral} → ${r.count} referrals`);
    });
  } catch (error) {
    console.error("\n❌ Migration failed:", error);
    process.exit(1);
  } finally {
    db.close();
  }
}

process.on("SIGINT", () => {
  console.log("\n⚠️  Interrupted. Progress saved.");
  db.close();
  process.exit(0);
});

run().catch(console.error);
