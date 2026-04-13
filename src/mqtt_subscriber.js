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
import YAML from "yaml";
import mqtt from "mqtt";
import { KinesisClient, PutRecordCommand } from "@aws-sdk/client-kinesis";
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
  // smartbeam / {client_id} / {pump_id} / {stage} / {adapter_name}
  if (parts.length >= 4 && parts[0] === "smartbeam") {
    return {
      clientId: parts[1],
      pumpId: parts[2],
      stage: parts[3],
      adapterName: parts[4] || "",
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
const awsRegion = process.env.AWS_REGION || "us-east-1";

let s3Client = null;
let s3Buffer = [];
let s3LastFlush = Date.now();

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
    s3Flush();
  }
}

function s3FlushIfDue() {
  if (!s3Enabled) return;
  if (Date.now() - s3LastFlush >= s3FlushInterval) {
    s3Flush();
  }
}

async function s3Flush() {
  if (s3Buffer.length === 0) return;

  const records = [...s3Buffer];
  s3Buffer = [];
  s3LastFlush = Date.now();

  const now = new Date();
  const y = now.getUTCFullYear();
  const m = String(now.getUTCMonth() + 1).padStart(2, "0");
  const d = String(now.getUTCDate()).padStart(2, "0");
  const t = now.toISOString().replace(/[-:]/g, "").slice(9, 15);
  const key = `${s3Prefix}/year=${y}/month=${m}/day=${d}/${t}_${records.length}records.jsonl`;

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
    // Re-queue on failure
    s3Buffer = records.concat(s3Buffer);
    log(
      "ERROR",
      "S3 flush failed — %d records re-queued: %s",
      records.length,
      err.message,
    );
  }
}

// ═════════════════════════════════════════════════════════
// KINESIS WRITER
// ═════════════════════════════════════════════════════════

const kinesisEnabled = config.kinesis?.enabled !== false;
const kinesisStream = config.kinesis?.stream || "";
const kinesisPartitionKey = config.kinesis?.partition_key || "pump_id";

let kinesisClient = null;

if (kinesisEnabled && kinesisStream) {
  kinesisClient = new KinesisClient({ region: awsRegion });
  log(
    "INFO",
    "Kinesis enabled → %s (partition: %s)",
    kinesisStream,
    kinesisPartitionKey,
  );
} else {
  log("INFO", "Kinesis disabled");
}

async function kinesisPut(envelope, topicInfo) {
  if (!kinesisClient) return;

  const partitionKey =
    kinesisPartitionKey === "pump_id"
      ? topicInfo.pumpId
      : kinesisPartitionKey === "client_id"
        ? topicInfo.clientId
        : topicInfo.pumpId;

  try {
    await kinesisClient.send(
      new PutRecordCommand({
        StreamName: kinesisStream,
        Data: Buffer.from(JSON.stringify(envelope)),
        PartitionKey: partitionKey,
      }),
    );
  } catch (err) {
    log(
      "ERROR",
      "Kinesis put failed for %s: %s",
      topicInfo.pumpId,
      err.message,
    );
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

import { createSocket } from "dgram";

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

  // Kinesis: write immediately (low latency)
  kinesisPut(envelope, info);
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
// MAIN LOOP — S3 flushing + liveness + watchdog
// ═════════════════════════════════════════════════════════

sdNotify("READY=1");

const tick = setInterval(() => {
  s3FlushIfDue();
  checkLiveness();
  sdNotify("WATCHDOG=1");
}, 1000);

// ═════════════════════════════════════════════════════════
// GRACEFUL SHUTDOWN
// ═════════════════════════════════════════════════════════

async function shutdown(signal) {
  log("INFO", "Received %s — shutting down…", signal);
  clearInterval(tick);

  client.end(true);
  log("INFO", "MQTT disconnected");

  await s3Flush();
  log("INFO", "S3 buffer flushed");

  log("INFO", "Processed %d messages total. Done.", messageCount);
  process.exit(0);
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
