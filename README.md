# Jaf Visto

**Jaf Visto** is an open-source message broker that helps programs and services exchange data asynchronously.

Version 1.0.0 · Node.js >= 18 · Zero runtime dependencies · Apache-2.0

Visto is a compact event-streaming broker written entirely in plain JavaScript on top of
Node.js core modules. It takes the proven concepts of modern commit-log brokers — topics,
partitioned logs, replication, consumer groups, and exactly-once transactions — and packs
them into a small, self-contained codebase that is easy to run, embed, and read.

The broker, the command-line tool, and the client library (`Producer`, `Consumer`, `Admin`)
all live in a single dependency-free package. Visto uses its own compact binary TCP
protocol; it is not wire-compatible with Apache Kafka, but its concepts (and its
murmur2-based key partitioning) map closely, so the mental model transfers.

## Contents

- [Features](#features)
- [Requirements](#requirements)
- [Quick start](#quick-start)
- [Command-line reference](#command-line-reference)
- [Configuration](#configuration)
- [Client library](#client-library)
- [HTTP API](#http-api)
- [Security](#security)
- [Clustering and replication](#clustering-and-replication)
- [Storage and data layout](#storage-and-data-layout)
- [Delivery guarantees and transactions](#delivery-guarantees-and-transactions)
- [Metrics](#metrics)
- [Wire protocol and design notes](#wire-protocol-and-design-notes)
- [Project layout](#project-layout)
- [License](#license)

## Features

- **Topics and partitioned logs** — append-only commit logs split into partitions, with
  key-based (murmur2, same as Kafka's default partitioner) or round-robin routing.
- **Replication** — leader/follower replication per partition, in-sync replica (ISR)
  tracking, `min.insync.replicas` enforcement, and automatic leader failover.
- **Raft-based controller** — cluster metadata (brokers, topics, partition assignments,
  ISR changes) is replicated through a Raft log; a single elected controller owns it.
- **Consumer groups** — join/sync/heartbeat/leave protocol, session timeouts,
  generations, `range` and `roundrobin` assignment strategies, automatic and manual
  offset commits, `seek`, `pause`/`resume`.
- **Idempotent producer** — per-producer sequence numbers with duplicate detection.
- **Transactions** — atomic multi-partition writes, producer fencing by epoch,
  transactional offset commits, and `read_committed` isolation for consumers.
- **Retention and compaction** — delete old data by time (`retentionMs`) or size
  (`retentionBytes`), or keep the latest record per key with `cleanupPolicy=compact`.
- **Security** — username/password authentication (PBKDF2 hashes), roles, per-topic
  ACLs, TLS on client/cluster/HTTP listeners, and a shared cluster secret.
- **HTTP API and metrics** — health/readiness probes, a JSON admin API, and
  Prometheus-format metrics.
- **Built-in CLI and clients** — everything from creating topics to producing and
  consuming works out of the box with `node src/main.js`.
- **Zero dependencies** — the entire stack is implemented on Node.js core modules
  (`net`, `tls`, `crypto`, `fs`, `http`); no `npm install` required.

## Requirements

- Node.js 18 or newer.
- No npm packages are needed at runtime or build time.

## Quick start

From the repository root:

```bash
# 1. Start a single broker (client :9092, cluster :9093, HTTP :9094)
node src/main.js start

# 2. Create a topic
node src/main.js topic create --name demo

# 3. Produce a message
node src/main.js produce --topic demo --value "hello world"

# 4. Consume it back
node src/main.js consume --topic demo --from beginning --count 1

# 5. Stop the broker
node src/main.js stop
```

The consumer prints each record as a JSON line:

```json
{"topic":"demo","partition":0,"offset":0,"timestamp":1767000000000,"key":null,"value":"hello world","headers":[]}
```

If you prefer npm scripts (the `package.json` lives in `src/`):

```bash
cd src
npm start                      # node main.js start
npm run doctor                 # validate configuration and environment
npm run produce -- --topic demo --value "hi"   # extra args after --
```

Useful first checks:

```bash
node src/main.js               # print CLI help
node src/main.js version       # Jaf Visto 1.0.0
node src/main.js doctor        # node version, config, ports, disk, TLS files
node src/main.js broker info   # broker stats from the HTTP API (port 9094)
```

## Command-line reference

Usage: `node src/main.js <command> [options]`

| Command | Description |
| --- | --- |
| `start` | Start the broker (uses `--config`). |
| `stop` | Stop the broker via pidfile, or remotely via the HTTP API (`--host`/`--http-port`). |
| `version` | Print the version. |
| `init` | Initialize the storage directory. |
| `doctor` | Validate configuration and environment (node version, writable data dir, free ports, TLS files, disk space). |
| `topic create --name n [--partitions p] [--replication-factor r] [--topic-config k=v,...]` | Create a topic. |
| `topic list` | List topics. |
| `topic describe --name n` | Show topic details (partitions, replicas, ISR, configs). |
| `topic delete --name n` | Delete a topic. |
| `topic partitions --name n --count c` | Increase the partition count. |
| `produce --topic t --value v [--key k] [--repeat n] [--file f]` | Produce messages. |
| `consume --topic t [--group g] [--from beginning\|end] [--offset n] [--count n]` | Consume messages. |
| `groups list` | List consumer groups. |
| `groups describe --group g` | Show group state, members and committed offsets. |
| `offsets --topic t [--group g]` | Show earliest/latest and committed offsets per partition. |
| `cluster status` | Show cluster id, controller, brokers, topics and groups. |
| `broker info` | Show broker stats via the HTTP API. |
| `user add --name u --password p [--roles admin,producer] [--acl topic:read,write] --config file` | Add a user (PBKDF2 hash) to a config file. |

Common options:

| Option | Description |
| --- | --- |
| `--config file` | Broker configuration file (JSON). |
| `--brokers h:p,h:p` | Target brokers for client commands (default `127.0.0.1:9092`). |
| `--user` / `--password` | Credentials when security is enabled (also `JAF_USER` / `JAF_PASSWORD`). |
| `--http-port port` | HTTP API port for `broker info` / remote `stop` (default 9094). |

`produce` also accepts `--key`, `--partition`, `--linger` (ms, default 5), `--acks`
(`all` by default), `--repeat`/`--count`, `--interval` (ms between repeats), and `--file`
(produce one message per non-empty line of a file).

`consume` also accepts `--group` (enables group mode with offset commits), `--offset`,
`--partition` (manual assignment without a group), `--isolation read_committed`,
`--max-records` (default 500), and `--timeout-ms` (exit after idle, default 10000).

Examples:

```bash
# Compact topic with 30-day retention and 2 partitions
node src/main.js topic create --name audit --partitions 2 \
  --topic-config cleanupPolicy=compact,retentionMs=2592000000

# Produce 1000 keyed messages, measuring throughput
node src/main.js produce --topic demo --key user-42 --value "ping" --repeat 1000

# Consume as a consumer group from the end of the log
node src/main.js consume --topic demo --group workers --from end

# Add a user with producer permissions to broker.json
node src/main.js user add --name alice --password secret \
  --roles producer --acl "orders:write,read" --config broker.json
```

## Configuration

Settings come from four sources, later ones overriding earlier ones:

1. Built-in defaults.
2. A JSON config file (`--config file` for broker commands).
3. Environment variables.
4. Command-line arguments (`--key=value`) for broker commands.

Example `broker.json`:

```json
{
  "broker": {
    "id": 1,
    "host": "127.0.0.1",
    "port": 9092,
    "clusterPort": 9093,
    "clusterBindHost": "0.0.0.0",
    "httpHost": "127.0.0.1",
    "httpPort": 9094
  },
  "cluster": {
    "clusterId": "jaf-visto-cluster",
    "peers": [],
    "uncleanLeaderElection": false
  },
  "storage": {
    "dataDir": "./data",
    "segmentBytes": 67108864,
    "fsyncPolicy": "interval",
    "fsyncIntervalMs": 200
  },
  "topicDefaults": {
    "numPartitions": 1,
    "replicationFactor": 1,
    "retentionMs": 604800000,
    "cleanupPolicy": "delete"
  },
  "network": {
    "maxConnections": 1000,
    "requestTimeoutMs": 30000
  },
  "groups": {
    "sessionTimeoutMs": 10000,
    "rebalanceTimeoutMs": 20000
  },
  "transactions": {
    "timeoutMs": 60000
  },
  "security": {
    "enabled": false
  },
  "metrics": {
    "enabled": true,
    "authRequired": true
  },
  "logging": {
    "level": "info",
    "json": false
  }
}
```

Environment variables: `JAF_BROKER_ID`, `JAF_HOST`, `JAF_PORT`, `JAF_CLUSTER_PORT`,
`JAF_HTTP_PORT`, `JAF_DATADIR` (or `JAF_DATA_DIR`), `JAF_LOG_LEVEL`, `JAF_LOG_FILE`.
Any other setting can be set through the generic form `JAF_SECTION__KEY` (double
underscore for each dot), e.g.:

```bash
JAF_STORAGE__FSYNCPOLICY=always JAF_TOPICDEFAULTS__NUMPARTITIONS=3 node src/main.js start
```

CLI overrides for broker commands use the `--key=value` form: `--broker-id=2`,
`--port=9192`, `--http-port=9194`, `--data-dir=./data-2`, `--log-level=debug`, plus any
kebab-case setting name, e.g. `--storage-fsync-policy=always`,
`--topic-defaults-num-partitions=3`. (Space-separated values work for command flags such
as `--name`, but config overrides must use `=`.)

Important settings (defaults in parentheses):

| Setting | Default | Description |
| --- | --- | --- |
| `broker.id` | `1` | Unique broker id in the cluster. A data directory is bound to it. |
| `broker.host` / `broker.port` | `127.0.0.1` / `9092` | Client listener. |
| `broker.advertisedHost` | = `broker.host` | Address handed out to clients in metadata. |
| `broker.clusterPort` | `9093` | Inter-broker (cluster bus) listener. |
| `broker.httpPort` | `9094` | HTTP API port (`0` disables). |
| `cluster.clusterId` | `jaf-visto-cluster` | Cluster identity; peers must match. |
| `cluster.peers` | `[]` | Other brokers: `[{ "id": 2, "host": "10.0.0.2", "clusterPort": 9093 }]`. |
| `cluster.raft.electionTimeoutMs` | `800` | Raft election timeout. |
| `cluster.raft.heartbeatMs` | `150` | Raft heartbeat interval. |
| `cluster.replica.lagMaxMs` | `10000` | How far a follower may lag before leaving the ISR. |
| `cluster.brokerSessionTimeoutMs` | `8000` | Controller considers a broker dead after this. |
| `cluster.uncleanLeaderElection` | `false` | Allow electing an out-of-ISR replica as leader. |
| `storage.dataDir` | `./data` | Data directory. |
| `storage.segmentBytes` | `67108864` | Log segment size (64 MiB). |
| `storage.fsyncPolicy` | `interval` | `always`, `interval`, `everyN`, or `none`. |
| `storage.fsyncIntervalMs` | `200` | Flush interval for `fsyncPolicy=interval`. |
| `storage.maxMessageBytes` | `1048576` | Max record value (1 MiB). |
| `storage.maxBatchBytes` | `4194304` | Max produce batch (4 MiB). |
| `topicDefaults.numPartitions` | `1` | Partitions for new topics. |
| `topicDefaults.replicationFactor` | `1` | Replication factor for new topics. |
| `topicDefaults.retentionMs` | `604800000` | Time retention (7 days). |
| `topicDefaults.retentionBytes` | `-1` | Size retention (`-1` = unlimited). |
| `topicDefaults.cleanupPolicy` | `delete` | `delete` or `compact`. |
| `topicDefaults.minIsr` | `1` | Minimum in-sync replicas for `acks=all`. |
| `topicDefaults.autoCreate` | `false` | Auto-create topics on produce/metadata requests. |
| `network.maxConnections` | `1000` | Max client connections. |
| `network.requestTimeoutMs` | `30000` | Default request timeout. |
| `groups.sessionTimeoutMs` | `10000` | Consumer session timeout (6000–300000). |
| `groups.rebalanceTimeoutMs` | `20000` | Rebalance window. |
| `groups.offsetsRetentionMs` | `604800000` | Retention of committed offsets for empty groups. |
| `transactions.timeoutMs` | `60000` | Transaction timeout (max 900000). |
| `security.enabled` | `false` | Require authentication on all listeners. |
| `security.aclEnabled` | `true` | Enforce per-topic ACLs. |
| `metrics.enabled` / `metrics.authRequired` | `true` / `true` | Metrics endpoint behavior. |
| `logging.level` / `logging.json` | `info` / `false` | Text or JSON logging. |

Topic-level settings (set with `--topic-config` on create, or via the API):
`retentionMs`, `retentionBytes`, `cleanupPolicy`, `minIsr`, `segmentBytes`,
`maxMessageBytes`.

## Client library

The same module that powers the CLI exports everything you need to build clients:

```js
// From the repository root; or require('jaf-visto') when installed as a package.
const { Producer, Consumer, Admin } = require('./src/main.js');
```

### Producer

```js
const producer = new Producer({
  brokers: [{ host: '127.0.0.1', port: 9092 }],
  acks: 'all',          // wait for all in-sync replicas
  lingerMs: 5,          // batch window
  idempotence: true,    // sequence numbers, duplicate detection
});

await producer.connect();

await producer.send('orders', [
  { key: 'user-1', value: JSON.stringify({ sku: 'A-1', qty: 2 }) },
  { key: 'user-2', value: JSON.stringify({ sku: 'B-7', qty: 1 }),
    headers: [{ key: 'trace-id', value: 'abc123' }] },
]); // -> [{ topic, partition, offset }, ...]

await producer.flush(10000);
await producer.close(10000);
```

Messages are routed by murmur2 hash of the key, or round-robin when keyless. Options
include `retries` (10), `retryBackoffMs` (200), `maxMessageBytes` (1 MiB),
`transactionalId`, `transactionTimeoutMs`, `auth` (`{ username, password }`) and `tls`
(`{ enabled, ca }`).

### Consumer

```js
const consumer = new Consumer({
  brokers: [{ host: '127.0.0.1', port: 9092 }],
  groupId: 'order-processors',      // omit for manual assignment
  autoOffsetReset: 'earliest',      // or 'latest'
  autoCommit: true,                 // commits every 5 s
  isolationLevel: 'read_committed', // skip aborted transactional records
  strategy: 'range',                // or 'roundrobin'
  sessionTimeoutMs: 10000,
  onPartitionsAssigned: tps => console.log('assigned', tps),
  onPartitionsRevoked: tps => console.log('revoked', tps),
});

await consumer.connect();
await consumer.subscribe(['orders']);

while (running) {
  const records = await consumer.poll(500);
  for (const r of records) {
    console.log(r.topic, r.partition, r.offset,
                r.key && r.key.toString('utf8'),
                r.value.toString('utf8'));
  }
}
await consumer.close();   // commits offsets and leaves the group
```

Without a `groupId`, assign partitions manually:

```js
await consumer.assign([{ topic: 'orders', partition: 0, offset: 42 }]);
consumer.seek('orders', 0, 100);
consumer.pause('orders', 0);
consumer.resume('orders', 0);
await consumer.commit([{ topic: 'orders', partition: 0, offset: 120 }]);
```

### Transactions (exactly-once pipelines)

```js
const producer = new Producer({
  brokers: [{ host: '127.0.0.1', port: 9092 }],
  transactionalId: 'orders-pipeline',
});

await producer.connect();
await producer.begin();
await producer.send('orders', [{ key: 'k1', value: 'processed' }]);
await producer.sendOffsets(consumer);  // commit the consumer's positions atomically
await producer.commit();               // or await producer.abort();
```

A restarted transactional producer fences the previous instance by bumping its epoch.
Partnered with `read_committed` consumers this gives end-to-end exactly-once processing.

### Admin

```js
const admin = new Admin({ brokers: [{ host: '127.0.0.1', port: 9092 }] });
await admin.connect();

await admin.createTopic({
  topic: 'orders',
  numPartitions: 3,
  replicationFactor: 1,
  configs: { retentionMs: 86400000 },
});

await admin.listTopics();
await admin.describeTopic('orders');
await admin.alterTopicConfigs('orders', { retentionMs: 3600000 });
await admin.createPartitions('orders', 6);
await admin.listOffsets('orders', { timestamp: 'latest' });
await admin.listGroups();
await admin.describeGroup('order-processors');
await admin.clusterInfo();
await admin.deleteTopic('orders');

await admin.close();
```

## HTTP API

The broker exposes an HTTP API on `broker.httpPort` (default 9094). When security is
enabled it uses HTTP Basic authentication and the `admin` role for everything under
`/v1`. `/health`, `/ready` (and `/metrics` when `metrics.authRequired=false`) are always
open.

| Method | Path | Description |
| --- | --- | --- |
| GET | `/health` | Liveness probe. |
| GET | `/ready` | Readiness probe (broker registered with a controller). |
| GET | `/metrics` | Prometheus metrics. |
| GET | `/v1/broker` | Local broker stats (partitions, memory, disk). |
| GET | `/v1/cluster` | Cluster and Raft state. |
| GET / POST | `/v1/topics` | List / create topics. |
| GET / DELETE | `/v1/topics/:name` | Describe / delete a topic. |
| POST | `/v1/topics/:name/configs` | Alter topic configs. |
| POST | `/v1/topics/:name/partitions` | Increase partition count. |
| GET | `/v1/groups` | List consumer groups across the cluster. |
| GET | `/v1/groups/:groupId` | Describe a group. |
| GET | `/v1/offsets?group=g&topic=t` | Committed offsets. |
| GET | `/v1/transactions` | List transactions across the cluster. |
| GET | `/v1/replication` | Per-partition leader, ISR and health. |
| GET | `/v1/storage` | Data directory usage and per-partition sizes. |
| GET | `/v1/stats` | Local stats plus stats from every peer. |
| POST | `/v1/admin/shutdown` | Shut the broker down (`{"delayMs": 100}`). |

Examples:

```bash
curl http://127.0.0.1:9094/health
curl http://127.0.0.1:9094/metrics

curl -X POST http://127.0.0.1:9094/v1/topics \
  -H 'content-type: application/json' \
  -d '{"name":"orders","numPartitions":3,"replicationFactor":1}'

curl -u admin:secret http://127.0.0.1:9094/v1/replication
```

## Security

With `security.enabled=false` (the default) the broker must only bind to loopback
addresses; binding `broker.host` or `broker.httpHost` to a non-loopback interface
without authentication requires an explicit opt-in
(`security.allowUnauthenticatedNonLoopback=true`).

To enable security:

1. Add users to the config file with the CLI (passwords are stored as PBKDF2-SHA256
   hashes with per-user salts; plaintext `password` fields are rejected):

   ```bash
   node src/main.js user add --name admin --password 's3cret' \
     --roles admin --config broker.json
   node src/main.js user add --name app --password 'app-pass' \
     --roles producer --acl "orders:write,read;payments:read" --config broker.json
   ```

2. Enable it in the config:

   ```json
   {
     "security": {
       "enabled": true,
       "clusterSecret": "shared-secret-between-brokers",
       "aclEnabled": true
     }
   }
   ```

Roles: `admin` bypasses ACL checks. Other users need ACL entries — a list of
`{ "topic": "name-or-*", "ops": ["read", "write", "alter", "describe"] }`.

TLS is shared by the client, cluster, and HTTP listeners:

```json
{
  "security": {
    "tls": {
      "enabled": true,
      "certFile": "./certs/server.crt",
      "keyFile": "./certs/server.key",
      "caFile": "./certs/ca.crt",
      "clientAuth": false
    }
  }
}
```

Clients then pass `auth` and `tls` options:

```js
new Producer({
  brokers: [{ host: 'broker.example.com', port: 9092 }],
  auth: { username: 'app', password: 'app-pass' },
  tls: { enabled: true, ca: fs.readFileSync('./certs/ca.crt') },
});
```

## Clustering and replication

Visto clusters are a set of broker processes, each with a unique `broker.id` and data
directory, that discover each other through `cluster.peers`. One broker is elected
controller via Raft and owns the metadata log; every broker registers with it and sends
heartbeats. Partition data is replicated by followers fetching record batches from the
partition leader; the leader tracks the ISR and advances the high watermark. When a
broker dies, the controller re-elects partition leaders from the remaining ISR.

A three-node setup on one machine:

```jsonc
// node1.json
{
  "broker": { "id": 1, "port": 9092, "clusterPort": 9093, "httpPort": 9094 },
  "cluster": { "peers": [
    { "id": 2, "host": "127.0.0.1", "clusterPort": 9193 },
    { "id": 3, "host": "127.0.0.1", "clusterPort": 9293 }
  ]},
  "storage": { "dataDir": "./data-1" }
}
```

```jsonc
// node2.json
{
  "broker": { "id": 2, "port": 9192, "clusterPort": 9193, "httpPort": 9194 },
  "cluster": { "peers": [
    { "id": 1, "host": "127.0.0.1", "clusterPort": 9093 },
    { "id": 3, "host": "127.0.0.1", "clusterPort": 9293 }
  ]},
  "storage": { "dataDir": "./data-2" }
}
```

```jsonc
// node3.json
{
  "broker": { "id": 3, "port": 9292, "clusterPort": 9293, "httpPort": 9294 },
  "cluster": { "peers": [
    { "id": 1, "host": "127.0.0.1", "clusterPort": 9093 },
    { "id": 2, "host": "127.0.0.1", "clusterPort": 9193 }
  ]},
  "storage": { "dataDir": "./data-3" }
}
```

```bash
node src/main.js start --config node1.json &
node src/main.js start --config node2.json &
node src/main.js start --config node3.json &

# A topic replicated on all three brokers
node src/main.js topic create --name events --partitions 3 --replication-factor 3
node src/main.js cluster status
```

Notes:

- `replicationFactor` cannot exceed the number of registered brokers.
- Clients only need one bootstrap broker; they discover the rest from metadata.
- With `acks=all`, writes are acknowledged once replicated on the ISR, and rejected
  with `NOT_ENOUGH_REPLICAS` while the ISR is below `min.insync.replicas`.
- Keep `cluster.uncleanLeaderElection=false` (default) to avoid data loss; enable it
  only if availability matters more than durability.

## Storage and data layout

```
data/
├── broker-meta.json             # broker id, pid allocator state
├── broker.pid                   # pidfile while running
├── raft/
│   ├── log.jsonl                # replicated metadata log
│   └── state.json               # current term + voted for
├── topics/<topic>/<partition>/
│   ├── 00000000000000000000.log    # record batches
│   ├── 00000000000000000000.index  # sparse offset -> position index
│   ├── partition-state.json        # high watermark, epochs, segment stats
│   ├── leader-epoch-checkpoint     # leader epoch history
│   ├── producer-state.jsonl        # idempotent producer sequences
│   └── txn-state.json              # open/aborted transactions
├── groups/<groupId>.json        # committed offsets
└── transactions/<txnId>.json    # transaction states
```

- Logs are split into segments (default 64 MiB) with sparse indexes; the broker
  recovers the log end offset by scanning, verifies batch CRC32C checksums, and
  truncates torn tails after a crash.
- Durability is controlled by `storage.fsyncPolicy`: `always` (fsync per batch),
  `interval` (every `fsyncIntervalMs`, default), `everyN`, or `none`.
- Retention deletes whole old segments by `retentionMs`/`retentionBytes`; with
  `cleanupPolicy=compact`, closed segments are rewritten keeping only the latest
  record per key.

## Delivery guarantees and transactions

- **At-least-once**: producer retries plus consumer offset commits after processing.
- **Idempotence**: enable `idempotence` (default) so retries don't duplicate records —
  the broker tracks `(pid, epoch, sequence)` per partition and returns the original
  offset for duplicates.
- **Exactly-once**: use a `transactionalId` producer, write outputs and
  `sendOffsets(consumer)` inside one transaction, and run consumers with
  `isolationLevel: 'read_committed'`. Aborted transactions are filtered via control
  markers and per-partition aborted-transaction indexes.

## Metrics

`GET /metrics` exposes Prometheus text format with the `jaf_visto_` prefix, including:

`jaf_visto_messages_in_total`, `jaf_visto_messages_out_total`,
`jaf_visto_errors_total{type}`, `jaf_visto_connections_active`,
`jaf_visto_connections_total`, `jaf_visto_fetch_waiters_active`,
`jaf_visto_request_latency_seconds{api}` (histogram), `jaf_visto_partitions_total`,
`jaf_visto_partitions_leader_total`, `jaf_visto_duplicate_batches_total`,
`jaf_visto_memory_heap_bytes`, `jaf_visto_memory_rss_bytes`,
`jaf_visto_disk_used_bytes`, `jaf_visto_disk_free_bytes`, `jaf_visto_uptime_seconds`,
`jaf_visto_is_controller`.

## Wire protocol and design notes

- **Frames**: a 12-byte big-endian header — total length, API key, API version,
  correlation id — followed by the body. Strings and byte arrays are length-prefixed.
- **Record batches**: batches carry a CRC32C checksum, magic byte, attributes
  (control/transactional flags), producer id, epoch, base sequence, base timestamp, and
  per-record offsets-deltas, timestamps, keys, values and headers.
- **Partitioning**: `murmur2(key) & 0x7fffffff % numPartitions` — identical to Kafka's
  default partitioner; keyless messages round-robin.
- **Controller**: metadata commands (`registerBroker`, `createTopic`, `updateIsr`,
  `leaderAndIsr`, ...) are proposed through the Raft log and applied deterministically
  on every broker; non-controllers forward proposals to the leader.
- **Group coordination**: group and transaction coordinators are placed on brokers by
  hashing the group/transactional id over the broker list.

## Project layout

```
├── LICENSE                # Apache License 2.0
├── README.md
└── src/
    ├── package.json       # package manifest (this project is dependency-free)
    ├── main.js            # CLI entry point; also the library export surface
    ├── api.js             # protocol, primitives, and the bundled clients
    ├── metadata.js        # configuration, metadata state, cluster bus
    ├── raft.js            # Raft consensus (log store + node)
    ├── broker.js          # storage engine, broker engine, HTTP API
    └── transactions.js    # consumer-group and transaction coordinators
```

## License

Released under the [Apache License 2.0](LICENSE).

Copyright 2026 JafStudio. Licensed under the Apache License, Version 2.0 (the
"License"); you may not use this project except in compliance with the License. You may
obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>. Unless
required by applicable law or agreed to in writing, software distributed under the
License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied. See the License for the specific language governing
permissions and limitations under the License.
