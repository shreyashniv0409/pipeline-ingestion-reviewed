/**
 * SmartBeam MQTT Subscriber Framework
 * =====================================
 * Reads a declarative YAML config and runs an MQTT subscriber that:
 *   1. Saves raw messages to S3 data lake (buffered JSONL)
 *   2. Publishes to Kinesis for downstream processing
 *
 * No business logic. No parsing. No database.
 * Just: receive → archive → relay.
 *
 * Usage:
 *   node mqtt_subscriber.js ./subscribers/raw-ingest.yaml
 *
 * Or via systemd:
 *   sudo systemctl start subscriber@raw-ingest
 *
 * Environment variables (credentials — not in YAML for security):
 *   MQTT_BROKER, MQTT_PORT, MQTT_USERNAME, MQTT_PASSWORD, MQTT_USE_TLS
 *   AWS_REGION
 */

import { readFileSync } from "fs";
import { randomUUID } from "crypto";
import { createSocket } from "dgram";
import YAML from "yaml";
import mqtt from "mqtt";
import { KinesisClient, PutRecordsCommand } from "@aws-sdk/client-kinesis";
import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3";

// ─── Load config ────────────────────────────────────────

const configPath = process.argv[2];
if (!configPath) {
  console.error("Usage: node mqtt_subscriber.js <config.yaml>");
  process.exit(1);
}

const config = YAML.parse(readFileSync(configPath, "utf-8"));
const NAME = config.name || "unnamed";
const log = (level, msg, ...args) =>
  console.log(
    `${new Date().toISOString()} [${level}] ${NAME} — ${msg}`,
    ...args,
  );

log("INFO", "Loading config from %s", configPath);

// ─── MQTT connection settings (from env) ────────────────

const mqttBroker = process.env.MQTT_BROKER || "localhost";
const mqttPort = parseInt(process.env.MQTT_PORT || "1883", 10);
const mqttUsername = process.env.MQTT_USERNAME || "";
const mqttPassword = process.env.MQTT_PASSWORD || "";
const mqttUseTls = ["true", "1"].includes(
  (process.env.MQTT_USE_TLS || "false").toLowerCase(),
);
const mqttTopic = config.mqtt?.topic || "smartbeam/+/+/raw/#";
const mqttQos = config.mqtt?.qos ?? 1;

// ─── Topic parser ───────────────────────────────────────

function parseTopic(topic) {
  const parts = topic.split("/");
  // smartbeam / {client_id} / {pump_id} / {stage} / {adapter_name} / ...
  if (parts.length >= 4 && parts[0] === "smartbeam") {
    return {
      clientId: parts[1],
      pumpId: parts[2],
      stage: parts[3],
      adapterName: parts.slice(4).join("/") || "", // FIX: preserve full sub-path from # wildcard
      valid: true,
    };
  }
  return { clientId: "", pumpId: "", stage: "", adapterName: "", valid: false };
}

// ═════════════════════════════════════════════════════════
// S3 BUFFERED WRITER
// ═════════════════════════════════════════════════════════

const s3Enabled = config.s3?.enabled !== false;
const s3Bucket = config.s3?.bucket || "smartbeam-datalake-prod";
const s3Prefix = config.s3?.prefix || "raw";
const s3FlushInterval = (config.s3?.flush_interval_seconds || 900) * 1000;
const s3FlushMaxRecords = config.s3?.flush_max_records || 50;
const S3_MAX_BUFFER = config.s3?.max_buffer_records || 10000; // FIX: cap buffer size to prevent OOM
const awsRegion = process.env.AWS_REGION || "us-east-1";

// ─── Config validation ──────────────────────────────────

if (!Number.isFinite(s3FlushMaxRecords) || s3FlushMaxRecords < 1) {
  log("ERROR", "Invalid s3.flush_max_records in config: %s", config.s3?.flush_max_records);
  process.exit(1);
}

if (!Number.isFinite(S3_MAX_BUFFER) || S3_MAX_BUFFER < 1) {
  log("ERROR", "Invalid s3.max_buffer_records in config: %s", config.s3?.max_buffer_records);
  process.exit(1);
}

let s3Client = null;
let s3Buffer = [];
let s3LastFlush = Date.now();
let s3Flushing = false; // FIX: flush lock to prevent race condition

if (s3Enabled) {
  s3Client = new S3Client({ region: awsRegion });
  log("INFO", "S3 enabled → s3://%s/%s/", s3Bucket, s3Prefix);
} else {
  log("INFO", "S3 disabled");
}

function s3Append(record) {
  if (!s3Enabled) return;
  s3Buffer.push(record);
  if (s3Buffer.length >= s3FlushMaxRecords) {
    s3Flush().catch((err) =>
      log("ERROR", "Flush error: %s", err.message),
    ); // FIX: catch unhandled promise
  }
}

function s3FlushIfDue() {
  if (!s3Enabled) return;
  if (Date.now() - s3LastFlush >= s3FlushInterval) {
    s3Flush().catch((err) =>
      log("ERROR", "Flush error: %s", err.message),
    ); // FIX: catch unhandled promise
  }
}

async function s3Flush() {
  if (s3Flushing || s3Buffer.length === 0) return; // FIX: skip if already flushing
  s3Flushing = true; // FIX: acquire lock

  try {
    const records = [...s3Buffer];
    s3Buffer = [];
    s3LastFlush = Date.now();

    const now = new Date();
    const y = now.getUTCFullYear();
    const m = String(now.getUTCMonth() + 1).padStart(2, "0");
    const d = String(now.getUTCDate()).padStart(2, "0");
    const t = now.toISOString().replace(/[-:]/g, "").slice(9, 15);
    const uid = randomUUID().slice(0, 8); // FIX: unique suffix to prevent key collisions
    const key = `${s3Prefix}/year=${y}/month=${m}/day=${d}/${t}_${uid}_${records.length}records.jsonl`;

    const body = records.map((r) => JSON.stringify(r)).join("\n") + "\n";

    try {
      await s3Client.send(
        new PutObjectCommand({
          Bucket: s3Bucket,
          Key: key,
          Body: body,
          ContentType: "application/x-ndjson",
          Metadata: {
            record_count: String(records.length),
            first_ingested: records[0].ingested_at,
            last_ingested: records[records.length - 1].ingested_at,
          },
        }),
      );
      log("INFO", "S3: flushed %d records → %s", records.length, key);
    } catch (err) {
      // FIX: Re-queue on failure, but respect max buffer to prevent OOM
      if (records.length + s3Buffer.length <= S3_MAX_BUFFER) {
        s3Buffer = records.concat(s3Buffer);
        log(
          "ERROR",
          "S3 flush failed — %d records re-queued: %s",
          records.length,
          err.message,
        );
      } else {
        log(
          "ERROR",
          "S3 flush failed and buffer full (%d limit) — dropping %d records: %s",
          S3_MAX_BUFFER,
          records.length,
          err.message,
        );
      }
    }
  } finally {
    s3Flushing = false; // FIX: always release lock
  }
}

// ═════════════════════════════════════════════════════════
// KINESIS BATCHED WRITER
// ═════════════════════════════════════════════════════════

const kinesisEnabled = config.kinesis?.enabled !== false;
const kinesisStream = config.kinesis?.stream || "";
const kinesisPartitionKey = config.kinesis?.partition_key || "pump_id";
const kinesisFlushMaxRecords = config.kinesis?.flush_max_records || 100; // FIX: batch up to 100 (Kinesis max 500)
const kinesisFlushIntervalMs = (config.kinesis?.flush_interval_seconds || 1) * 1000;

let kinesisClient = null;
let kinesisBuffer = []; // FIX: buffer for batching
let kinesisLastFlush = Date.now();
let kinesisFlushing = false;

if (kinesisEnabled && kinesisStream) {
  kinesisClient = new KinesisClient({ region: awsRegion });
  log(
    "INFO",
    "Kinesis enabled → %s (partition: %s, batch: %d)",
    kinesisStream,
    kinesisPartitionKey,
    kinesisFlushMaxRecords,
  );
} else {
  log("INFO", "Kinesis disabled");
}

function resolvePartitionKey(topicInfo) {
  return kinesisPartitionKey === "client_id"
    ? topicInfo.clientId
    : topicInfo.pumpId;
}

function kinesisAppend(envelope, topicInfo) {
  if (!kinesisClient) return;

  kinesisBuffer.push({
    Data: Buffer.from(JSON.stringify(envelope)),
    PartitionKey: resolvePartitionKey(topicInfo),
  });

  if (kinesisBuffer.length >= kinesisFlushMaxRecords) {
    kinesisFlush().catch((err) =>
      log("ERROR", "Kinesis flush error: %s", err.message),
    );
  }
}

function kinesisFlushIfDue() {
  if (!kinesisClient || kinesisBuffer.length === 0) return;
  if (Date.now() - kinesisLastFlush >= kinesisFlushIntervalMs) {
    kinesisFlush().catch((err) =>
      log("ERROR", "Kinesis flush error: %s", err.message),
    );
  }
}

async function kinesisFlush() {
  if (kinesisFlushing || kinesisBuffer.length === 0) return;
  kinesisFlushing = true;

  try {
    const records = [...kinesisBuffer];
    kinesisBuffer = [];
    kinesisLastFlush = Date.now();

    // FIX: Use PutRecords (batch) instead of PutRecord (single)
    // Kinesis allows max 500 records per batch
    const KINESIS_BATCH_LIMIT = 500;
    for (let i = 0; i < records.length; i += KINESIS_BATCH_LIMIT) {
      const batch = records.slice(i, i + KINESIS_BATCH_LIMIT);
      try {
        const result = await kinesisClient.send(
          new PutRecordsCommand({
            StreamName: kinesisStream,
            Records: batch,
          }),
        );

        if (result.FailedRecordCount > 0) {
          log(
            "WARN",
            "Kinesis: %d/%d records failed in batch",
            result.FailedRecordCount,
            batch.length,
          );
        }
      } catch (err) {
        log(
          "ERROR",
          "Kinesis batch put failed (%d records): %s",
          batch.length,
          err.message,
        );
      }
    }
  } finally {
    kinesisFlushing = false;
  }
}

// ═════════════════════════════════════════════════════════
// LIVENESS MONITOR
// ═════════════════════════════════════════════════════════

const staleTimeout = (config.stale_timeout_seconds || 300) * 1000;
let lastMessageTime = Date.now();
let messageCount = 0;

function checkLiveness() {
  const elapsed = Date.now() - lastMessageTime;
  if (elapsed > staleTimeout) {
    log(
      "WARN",
      "No messages in %ds (threshold: %ds)",
      Math.round(elapsed / 1000),
      Math.round(staleTimeout / 1000),
    );
  }
}

// ═════════════════════════════════════════════════════════
// SYSTEMD WATCHDOG
// ═════════════════════════════════════════════════════════

function sdNotify(msg) {
  const addr = process.env.NOTIFY_SOCKET;
  if (!addr) return;
  const sock = createSocket("unixgram");
  sock.send(msg, addr, () => sock.close());
}

// ═════════════════════════════════════════════════════════
// MESSAGE HANDLER
// ═════════════════════════════════════════════════════════

function onMessage(topic, payload) {
  lastMessageTime = Date.now();
  messageCount++;

  const info = parseTopic(topic);
  if (!info.valid) {
    log("WARN", "Unrecognised topic: %s", topic);
    return;
  }

  let rawPayload;
  try {
    rawPayload = JSON.parse(payload.toString());
  } catch (err) {
    log("WARN", "Bad JSON on %s: %s", topic, err.message);
    return;
  }

  const envelope = {
    event_id: randomUUID(),
    client_id: info.clientId,
    pump_id: info.pumpId,
    adapter_name: info.adapterName,
    topic,
    ingested_at: new Date().toISOString(),
    raw_payload: rawPayload,
  };

  // S3: buffer for batched write
  s3Append(envelope);

  // Kinesis: buffer for batched write (FIX: batched instead of fire-and-forget)
  kinesisAppend(envelope, info);
}

// ═════════════════════════════════════════════════════════
// MQTT CONNECTION
// ═════════════════════════════════════════════════════════

const protocol = mqttUseTls ? "mqtts" : "mqtt";
const brokerUrl = `${protocol}://${mqttBroker}:${mqttPort}`;

log("INFO", "Connecting to %s …", brokerUrl);

const client = mqtt.connect(brokerUrl, {
  clientId: `${NAME}-${randomUUID().slice(0, 8)}`,
  username: mqttUsername || undefined,
  password: mqttPassword || undefined,
  clean: true,
  keepalive: 60,
  reconnectPeriod: 1000,
  connectTimeout: 10000,
  rejectUnauthorized: mqttUseTls,
});

client.on("connect", () => {
  log("INFO", "Connected — subscribing to %s (QoS %d)", mqttTopic, mqttQos);
  client.subscribe(mqttTopic, { qos: mqttQos }, (err) => {
    if (err) log("ERROR", "Subscribe failed: %s", err.message);
    else log("INFO", "Subscribed successfully");
  });
});

client.on("reconnect", () => {
  log("WARN", "Reconnecting…");
});

client.on("error", (err) => {
  log("ERROR", "MQTT error: %s", err.message);
});

client.on("message", onMessage);

// ═════════════════════════════════════════════════════════
// MAIN LOOP — S3 + Kinesis flushing + liveness + watchdog
// ═════════════════════════════════════════════════════════

sdNotify("READY=1");

const tick = setInterval(() => {
  s3FlushIfDue();
  kinesisFlushIfDue(); // FIX: periodic kinesis batch flush
  checkLiveness();
  sdNotify("WATCHDOG=1");
}, 1000);

// ═════════════════════════════════════════════════════════
// GRACEFUL SHUTDOWN
// ═════════════════════════════════════════════════════════

async function shutdown(signal) {
  log("INFO", "Received %s — shutting down…", signal);
  clearInterval(tick);

  // FIX: graceful MQTT disconnect — wait for in-flight messages
  await new Promise((resolve) => client.end(false, resolve));
  log("INFO", "MQTT disconnected");

  await s3Flush();
  log("INFO", "S3 buffer flushed");

  await kinesisFlush();
  log("INFO", "Kinesis buffer flushed");

  log("INFO", "Processed %d messages total. Done.", messageCount);
  process.exit(0);
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));