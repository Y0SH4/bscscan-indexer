import { ethers } from "ethers";
import Database from "better-sqlite3";

const RPC_URL = "https://bsc-mainnet.public.blastapi.io";
const OLD_CONTRACT = "0xf4A5603A0B0d4a7BbDC943CcFcDC2a6E75741A0e";

const START_BLOCK = 58038338;
const END_BLOCK = 73261345;

const STEP = 1500;

const MAX_RETRIES = 3;
const RETRY_DELAY = 2000; // ms
const BATCH_DELAY = 500; // delay antar batch untuk avoid rate limit

const ABI = ["event Registration(address referee, address referrer)"];

const db = new Database("migration.db");

// ✅ MULTI-LAYER DUPLICATE PROTECTION
db.prepare(
  `
  CREATE TABLE IF NOT EXISTS registrations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user TEXT NOT NULL,
    referral TEXT NOT NULL,
    tx_hash TEXT NOT NULL,
    block_number INTEGER,
    block_timestamp INTEGER,
    log_index INTEGER,
    UNIQUE(tx_hash),                    -- Prevent same transaction
    UNIQUE(user, block_number, log_index) -- Prevent same user event in same block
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
  `CREATE INDEX IF NOT EXISTS idx_tx_hash ON registrations(tx_hash)`,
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
  (user, referral, tx_hash, block_number, block_timestamp, log_index)
  VALUES (?, ?, ?, ?, ?, ?)
`);

const updateProgressStmt = db.prepare(`
  INSERT OR REPLACE INTO sync_progress (id, last_synced_block)
  VALUES (1, ?)
`);

const getProgressStmt = db.prepare(`
  SELECT last_synced_block FROM sync_progress WHERE id = 1
`);

// ✅ Check if tx_hash already exists (extra safety check)
const checkTxExistsStmt = db.prepare(`
  SELECT 1 FROM registrations WHERE tx_hash = ? LIMIT 1
`);

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchEventsWithRetry(fromBlock, toBlock, retries = 0) {
  try {
    const events = await contract.queryFilter(
      "Registration",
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

// Cache untuk block timestamp agar tidak fetch berulang
const blockCache = new Map();

async function getBlockTimestamp(blockNumber, retries = 0) {
  if (blockCache.has(blockNumber)) {
    return blockCache.get(blockNumber);
  }

  try {
    const block = await provider.getBlock(blockNumber);
    if (block && block.timestamp) {
      blockCache.set(blockNumber, block.timestamp);
      return block.timestamp;
    }
    throw new Error("Block timestamp not found");
  } catch (error) {
    if (retries < MAX_RETRIES) {
      await sleep(RETRY_DELAY);
      return getBlockTimestamp(blockNumber, retries + 1);
    }
    console.warn(
      `⚠️  Could not fetch timestamp for block ${blockNumber}, using 0`,
    );
    return 0;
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
  let skippedDuplicates = 0;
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
          console.log(`  📥 Processing ${events.length} events...`);

          // Fetch semua unique block timestamps yang dibutuhkan
          const uniqueBlocks = [...new Set(events.map((e) => e.blockNumber))];
          for (const blockNum of uniqueBlocks) {
            await getBlockTimestamp(blockNum);
          }

          // ✅ Filter duplicates BEFORE inserting
          const newEvents = events.filter((e) => {
            const exists = checkTxExistsStmt.get(e.transactionHash);
            if (exists) {
              skippedDuplicates++;
              return false;
            }
            return true;
          });

          if (newEvents.length > 0) {
            const insertTx = db.transaction(() => {
              for (const e of newEvents) {
                const timestamp = blockCache.get(e.blockNumber) || 0;

                const result = insertStmt.run(
                  e.args.referee.toLowerCase(),
                  e.args.referrer.toLowerCase(),
                  e.transactionHash,
                  e.blockNumber,
                  timestamp,
                  e.index || 0, // log index untuk additional uniqueness
                );

                if (result.changes > 0) {
                  totalEvents++;
                }
              }
            });

            insertTx();
          }

          const skipMsg =
            skippedDuplicates > 0
              ? ` (skipped ${skippedDuplicates} duplicates)`
              : "";
          console.log(
            `  ✅ Saved ${newEvents.length}/${events.length} events (${totalEvents} total)${skipMsg}`,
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

      // Delay untuk menghindari rate limit
      await sleep(BATCH_DELAY);
    }

    const duration = ((Date.now() - startTime) / 1000).toFixed(2);
    console.log(`\n✅ Migration complete!`);
    console.log(`📈 Total events inserted: ${totalEvents}`);
    console.log(`🚫 Total duplicates skipped: ${skippedDuplicates}`);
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

    // ✅ DUPLICATE CHECK - Verify data integrity
    console.log(`\n🔍 Data Integrity Check:`);

    const duplicateTxHashes = db
      .prepare(
        `
      SELECT tx_hash, COUNT(*) as count 
      FROM registrations 
      GROUP BY tx_hash 
      HAVING count > 1
    `,
      )
      .all();

    if (duplicateTxHashes.length > 0) {
      console.log(
        `   ⚠️  WARNING: Found ${duplicateTxHashes.length} duplicate tx_hashes!`,
      );
    } else {
      console.log(`   ✅ No duplicate tx_hashes found`);
    }

    const duplicateUsers = db
      .prepare(
        `
      SELECT user, block_number, COUNT(*) as count 
      FROM registrations 
      GROUP BY user, block_number 
      HAVING count > 1
    `,
      )
      .all();

    if (duplicateUsers.length > 0) {
      console.log(
        `   ⚠️  WARNING: Found ${duplicateUsers.length} users with multiple registrations in same block!`,
      );
    } else {
      console.log(`   ✅ No duplicate user registrations in same blocks`);
    }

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
