/*
 * Watches the replication Postgres state table and submits a transitionRoot
 * transaction to the RegistrationSMTReplicator contract whenever a newer
 * state is detected.
 */
const fs = require('fs');
const path = require('path');
const { Client } = require('pg');
const { ethers } = require('ethers');

const REPLICATION_CONTRACT_ADDRESS = process.env.REPLICATION_CONTRACT_ADDRESS || 'blockdagTestnetkey';
const FALLBACK_POLL_INTERVAL_MS = Number.parseInt(process.env.REPLICATION_POLL_INTERVAL_MS || '60000', 10);
const DB_PORT = Number.parseInt(process.env.REPLICATION_DB_PORT || '5432', 10);

const STATE_TABLE = process.env.REPLICATION_DB_STATE_TABLE || 'state'
const DB_CHANNEL = process.env.REPLICATION_DB_CHANNEL || 'state_changed'
const TRIGGER_FUNCTION = (process.env.REPLICATION_DB_TRIGGER_FUNCTION
  || `${STATE_TABLE}_notify_state`).toLowerCase();
const TRIGGER_NAME = (process.env.REPLICATION_DB_TRIGGER_NAME
  || `${STATE_TABLE}_notify_state_trigger`).toLowerCase();

const AUTO_CREATE_TRIGGER = process.env.REPLICATION_DB_AUTO_CREATE_TRIGGER === 'true';
const ENABLE_DB_LISTENER = process.env.REPLICATION_DB_DISABLE_LISTENER !== 'true';
const ENABLE_POLL_FALLBACK = process.env.REPLICATION_DB_ENABLE_POLL_FALLBACK !== 'false';

const projectRoot = path.resolve(__dirname, '..', '..');

const abiPath = process.env.REPLICATION_ABI_PATH
  || path.resolve(projectRoot, './contracts/RegistrationSMTReplicator.json');

let lastProcessedId = null;
let lastProcessedTimestamp = null;
let lastProcessedRoot = null;
let lastProcessedBlock = null;
let processingQueue = Promise.resolve();

function requireEnv(name) {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} environment variable is required`);
  }
  return value;
}

function getDbConnectionOptions() {
  if (process.env.REPLICATION_DB_URL) {
    return { connectionString: process.env.REPLICATION_DB_URL };
  }

  const host = requireEnv('REPLICATION_DB_HOST');
  const user = requireEnv('REPLICATION_DB_USER');
  const password = requireEnv('REPLICATION_DB_PASSWORD');
  const database = requireEnv('REPLICATION_DB_NAME');

  return {
    host,
    port: DB_PORT,
    user,
    password,
    database,
  };
}

async function createDbClient() {
  const client = new Client(getDbConnectionOptions());
  await client.connect();
  console.log('[Replication] Connected to replication database');
  return client;
}

function normalizeRoot(rawRoot) {
  if (typeof rawRoot !== 'string') {
    throw new Error('State root must be a string');
  }

  let root = rawRoot.trim();
  if (!root) {
    throw new Error('State root is empty');
  }

  if (!root.startsWith('0x')) {
    root = `0x${root}`;
  }

  try {
    return ethers.zeroPadValue(root, 32);
  } catch (error) {
    throw new Error(`Failed to normalise state root ${root}: ${error?.message || error}`);
  }
}

async function fetchLatestState(dbClient) {
  const query = `
    SELECT id, root, timestamp, block
    FROM ${STATE_TABLE}
    ORDER BY block DESC, timestamp DESC
    LIMIT 1
  `;

  const { rows } = await dbClient.query(query);
  return rows[0] || null;
}

function normaliseStateRecord(state) {
  if (!state) {
    return null;
  }

  if (!state.id) {
    throw new Error('State row missing id');
  }

  if (state.timestamp === null || state.timestamp === undefined) {
    throw new Error('State row missing timestamp');
  }

  const timestampBigInt = BigInt(state.timestamp);
  const blockBigInt = state.block === null || state.block === undefined ? null : BigInt(state.block);
  const root = normalizeRoot(state.root);

  if (lastProcessedId === state.id) {
    console.log('[Replication] Latest state already processed; skipping');
    return null;
  }

  if (lastProcessedBlock !== null && blockBigInt !== null && blockBigInt < lastProcessedBlock) {
    console.log('[Replication] Latest state block is older than the processed one; skipping');
    return null;
  }

  if (lastProcessedTimestamp !== null && timestampBigInt < lastProcessedTimestamp) {
    console.log('[Replication] Latest state timestamp is older than processed one; skipping');
    return null;
  }

  if (lastProcessedTimestamp !== null && timestampBigInt === lastProcessedTimestamp && lastProcessedRoot === root) {
    console.log('[Replication] Root and timestamp already replicated; skipping');
    return null;
  }

  return {
    id: state.id,
    root,
    timestamp: timestampBigInt,
    block: blockBigInt,
  };
}

async function submitTransition(contract, state) {
  if (typeof state.timestamp !== 'bigint') {
    throw new Error('State timestamp must be a bigint');
  }

  const blockForLog = state.block !== null ? state.block.toString() : 'unknown';
  const tx = await contract.transitionRoot(state.root, state.timestamp);
  console.log(`[Replication] Submitted transitionRoot tx ${tx.hash} for state ${state.id} (block ${blockForLog})`);

  const receipt = await tx.wait();
  console.log(
    `[Replication] Transition confirmed in block ${receipt?.blockNumber ?? 'unknown'} with ${receipt?.confirmations ?? 0} confirmation(s)`,
  );

  lastProcessedId = state.id;
  lastProcessedTimestamp = state.timestamp;
  lastProcessedRoot = state.root;
  lastProcessedBlock = state.block;
}

async function runOnce(contract, dbClient) {
  try {
    const rawState = await fetchLatestState(dbClient);

    if (!rawState) {
      console.log(`[Replication] No rows found in ${STATE_TABLE}; waiting for first state`);
      return;
    }

    const state = normaliseStateRecord(rawState);
    if (!state) {
      return;
    }

    await submitTransition(contract, state);
  } catch (error) {
    const message = error?.message || error;
    console.error('[Replication] Failed to process update:', message);

    if (error?.data) {
      console.error('[Replication] Error data:', error.data);
    }
  }
}

function scheduleStateProcessing(contract, dbClient) {
  processingQueue = processingQueue
    .catch((error) => {
      console.error('[Replication] Error in processing queue:', error?.message || error);
    })
    .then(() => runOnce(contract, dbClient));

  return processingQueue;
}

async function ensureDbTrigger(dbClient) {
  if (!AUTO_CREATE_TRIGGER) {
    console.log('[Replication] Database trigger auto-creation disabled');
    return;
  }

  try {
    await dbClient.query(`
      CREATE OR REPLACE FUNCTION ${TRIGGER_FUNCTION}() RETURNS trigger AS $$
      BEGIN
        PERFORM pg_notify('${DB_CHANNEL}', NEW.id::text);
        RETURN NEW;
      END;
      $$ LANGUAGE plpgsql;
    `);

    await dbClient.query(`
      DO $$
      BEGIN
        IF NOT EXISTS (
          SELECT 1 FROM pg_trigger WHERE tgname = '${TRIGGER_NAME}'
        ) THEN
          CREATE TRIGGER ${TRIGGER_NAME}
          AFTER INSERT ON ${STATE_TABLE}
          FOR EACH ROW EXECUTE FUNCTION ${TRIGGER_FUNCTION}();
        END IF;
      END;
      $$;
    `);

    console.log(`[Replication] Ensured trigger ${TRIGGER_NAME} on ${STATE_TABLE}`);
  } catch (error) {
    console.error('[Replication] Failed to ensure database trigger:', error?.message || error);
  }
}

async function startDbListener(contract, dbClient) {
  console.log(`[Replication] Listening for state notifications on channel ${DB_CHANNEL}`);

  dbClient.on('notification', (message) => {
    if (message.channel !== DB_CHANNEL) {
      return;
    }

    if (message.payload) {
      console.log(`[Replication] Received notification payload ${message.payload}`);
    }

    void scheduleStateProcessing(contract, dbClient);
  });

  dbClient.on('error', (error) => {
    console.error('[Replication] Database connection error:', error?.message || error);
  });

  dbClient.on('end', () => {
    console.warn('[Replication] Database connection ended; notifications will no longer be received');
  });

  await dbClient.query(`LISTEN ${DB_CHANNEL}`);
  console.log(`[Replication] Subscribed to channel ${DB_CHANNEL}`);
}

function loadContractMetadata() {
  const contractAddress = REPLICATION_CONTRACT_ADDRESS;

  const artifact = JSON.parse(fs.readFileSync(abiPath, 'utf8'));

  if (!Array.isArray(artifact?.abi)) {
    throw new Error(`Invalid ABI file at ${abiPath}`);
  }

  return {
    address: contractAddress,
    abi: artifact.abi,
  };
}

async function main() {
  const rpcUrl = requireEnv('REPLICATION_RPC_URL');
  const privateKey = requireEnv('REPLICATION_PRIVATE_KEY');

  const { address, abi } = loadContractMetadata();

  console.log(`[Replication] Using contract ${address}`);

  const provider = new ethers.JsonRpcProvider(rpcUrl);
  const wallet = new ethers.Wallet(privateKey, provider);
  const contract = new ethers.Contract(address, abi, wallet);

  const dbClient = await createDbClient();

  await ensureDbTrigger(dbClient);

  await scheduleStateProcessing(contract, dbClient);

  if (ENABLE_DB_LISTENER) {
    try {
      await startDbListener(contract, dbClient);
    } catch (error) {
      console.error('[Replication] Failed to start database listener:', error?.message || error);
    }
  } else {
    console.log('[Replication] Database listener disabled by configuration');
  }

  let interval = null;
  if (ENABLE_POLL_FALLBACK && Number.isFinite(FALLBACK_POLL_INTERVAL_MS) && FALLBACK_POLL_INTERVAL_MS > 0) {
    console.log(`[Replication] Polling fallback enabled every ${FALLBACK_POLL_INTERVAL_MS}ms`);
    interval = setInterval(() => {
      void scheduleStateProcessing(contract, dbClient);
    }, FALLBACK_POLL_INTERVAL_MS);
  } else {
    console.log('[Replication] Polling fallback disabled');
  }

  if (!ENABLE_DB_LISTENER && (!ENABLE_POLL_FALLBACK || !Number.isFinite(FALLBACK_POLL_INTERVAL_MS) || FALLBACK_POLL_INTERVAL_MS <= 0)) {
    console.warn('[Replication] Neither database listener nor polling fallback is active; new states will not be processed');
  }

  const shutdown = async (signal) => {
    console.log(`[Replication] Received ${signal}; shutting down`);
    if (interval) {
      clearInterval(interval);
    }

    try {
      await processingQueue.catch(() => undefined);
    } catch (error) {
      console.error('[Replication] Failed to flush processing queue:', error?.message || error);
    }

    try {
      await dbClient.end();
    } catch (error) {
      console.error('[Replication] Failed to close database connection:', error?.message || error);
    }

    process.exit(0);
  };

  process.once('SIGINT', () => void shutdown('SIGINT'));
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((error) => {
  console.error('[Replication] Fatal error starting service:', error?.message || error);
  process.exit(1);
});
