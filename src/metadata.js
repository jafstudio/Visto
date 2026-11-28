const fs = require('fs');
const net = require('net');
const tls = require('tls');

const {
  PROTOCOL_VERSION, API, API_NAMES, E, VistoError,
  err, nowMs, sleep, isLoopbackHost, ByteWriter,
  ByteReader, encodeFrame, FrameDecoder,
} = require('./api.js');

const CONFIG_DEFS = [
  { path: 'broker.id', type: 'int', def: 1, min: 0, max: 1000000 },
  { path: 'broker.host', type: 'string', def: '127.0.0.1' },
  { path: 'broker.advertisedHost', type: 'string', def: null },
  { path: 'broker.port', type: 'int', def: 9092, min: 1, max: 65535 },
  { path: 'broker.clusterPort', type: 'int', def: 9093, min: 1, max: 65535 },
  { path: 'broker.clusterBindHost', type: 'string', def: '0.0.0.0' },
  { path: 'broker.httpHost', type: 'string', def: '127.0.0.1' },
  { path: 'broker.httpPort', type: 'int', def: 9094, min: 0, max: 65535 },
  { path: 'cluster.clusterId', type: 'string', def: 'jaf-visto-cluster' },
  { path: 'cluster.peers', type: 'json', def: [] },
  { path: 'cluster.raft.electionTimeoutMs', type: 'int', def: 800, min: 150, max: 60000 },
  { path: 'cluster.raft.heartbeatMs', type: 'int', def: 150, min: 20, max: 5000 },
  { path: 'cluster.replica.lagMaxMs', type: 'int', def: 10000, min: 100, max: 600000 },
  { path: 'cluster.replica.isrCheckIntervalMs', type: 'int', def: 2000, min: 200, max: 60000 },
  { path: 'cluster.replica.fetchBackoffMs', type: 'int', def: 200, min: 10, max: 30000 },
  { path: 'cluster.brokerHeartbeatIntervalMs', type: 'int', def: 2000, min: 200, max: 30000 },
  { path: 'cluster.brokerSessionTimeoutMs', type: 'int', def: 8000, min: 1000, max: 120000 },
  { path: 'cluster.uncleanLeaderElection', type: 'bool', def: false },
  { path: 'storage.dataDir', type: 'string', def: './data' },
  { path: 'storage.segmentBytes', type: 'int', def: 67108864, min: 1024, max: 1073741824 },
  { path: 'storage.indexIntervalBytes', type: 'int', def: 4096, min: 256, max: 1048576 },
  { path: 'storage.fsyncPolicy', type: 'string', def: 'interval', enum: ['always', 'interval', 'everyN', 'none'] },
  { path: 'storage.fsyncIntervalMs', type: 'int', def: 200, min: 10, max: 600000 },
  { path: 'storage.fsyncEveryN', type: 'int', def: 50, min: 1, max: 1000000 },
  { path: 'storage.retentionCheckIntervalMs', type: 'int', def: 30000, min: 500, max: 3600000 },
  { path: 'storage.maxBatchBytes', type: 'int', def: 4194304, min: 1024, max: 134217728 },
  { path: 'storage.maxMessageBytes', type: 'int', def: 1048576, min: 64, max: 134217728 },
  { path: 'storage.maxRecordsPerBatch', type: 'int', def: 20000, min: 1, max: 200000 },
  { path: 'topicDefaults.numPartitions', type: 'int', def: 1, min: 1, max: 10000 },
  { path: 'topicDefaults.replicationFactor', type: 'int', def: 1, min: 1, max: 100 },
  { path: 'topicDefaults.retentionMs', type: 'int', def: 604800000, min: 1000, max: 315360000000 },
  { path: 'topicDefaults.retentionBytes', type: 'int', def: -1, min: -1, max: Number.MAX_SAFE_INTEGER },
  { path: 'topicDefaults.cleanupPolicy', type: 'string', def: 'delete', enum: ['delete', 'compact'] },
  { path: 'topicDefaults.minIsr', type: 'int', def: 1, min: 1, max: 100 },
  { path: 'topicDefaults.segmentBytes', type: 'int', def: 0, min: 0, max: 1073741824 },
  { path: 'topicDefaults.autoCreate', type: 'bool', def: false },
  { path: 'network.maxFrameBytes', type: 'int', def: 33554432, min: 65536, max: 1073741824 },
  { path: 'network.maxConnections', type: 'int', def: 1000, min: 1, max: 1000000 },
  { path: 'network.requestTimeoutMs', type: 'int', def: 30000, min: 100, max: 600000 },
  { path: 'network.idleTimeoutMs', type: 'int', def: 600000, min: 1000, max: 86400000 },
  { path: 'network.maxWaitersPerConnection', type: 'int', def: 500, min: 1, max: 100000 },
  { path: 'network.rateLimitPerConnectionPerSecond', type: 'int', def: 5000, min: 10, max: 10000000 },
  { path: 'network.rateLimitBurst', type: 'int', def: 10000, min: 1, max: 10000000 },
  { path: 'network.globalInflightLimit', type: 'int', def: 20000, min: 10, max: 1000000 },
  { path: 'groups.sessionTimeoutMs', type: 'int', def: 10000, min: 3000, max: 300000 },
  { path: 'groups.minSessionTimeoutMs', type: 'int', def: 6000, min: 1000, max: 300000 },
  { path: 'groups.maxSessionTimeoutMs', type: 'int', def: 300000, min: 1000, max: 3600000 },
  { path: 'groups.heartbeatIntervalMs', type: 'int', def: 2000, min: 200, max: 60000 },
  { path: 'groups.rebalanceTimeoutMs', type: 'int', def: 20000, min: 2000, max: 300000 },
  { path: 'groups.offsetsRetentionMs', type: 'int', def: 604800000, min: 60000, max: 315360000000 },
  { path: 'transactions.timeoutMs', type: 'int', def: 60000, min: 1000, max: 900000 },
  { path: 'transactions.maxTimeoutMs', type: 'int', def: 900000, min: 1000, max: 3600000 },
  { path: 'security.enabled', type: 'bool', def: false },
  { path: 'security.allowUnauthenticatedNonLoopback', type: 'bool', def: false },
  { path: 'security.clusterSecret', type: 'string', def: '' },
  { path: 'security.users', type: 'json', def: [] },
  { path: 'security.aclEnabled', type: 'bool', def: true },
  { path: 'security.tls.enabled', type: 'bool', def: false },
  { path: 'security.tls.certFile', type: 'string', def: '' },
  { path: 'security.tls.keyFile', type: 'string', def: '' },
  { path: 'security.tls.caFile', type: 'string', def: '' },
  { path: 'security.tls.clientAuth', type: 'bool', def: false },
  { path: 'metrics.enabled', type: 'bool', def: true },
  { path: 'metrics.authRequired', type: 'bool', def: true },
  { path: 'logging.level', type: 'string', def: 'info', enum: ['debug', 'info', 'warn', 'error'] },
  { path: 'logging.file', type: 'string', def: '' },
  { path: 'logging.json', type: 'bool', def: false }
];

const ENV_ALIASES = {
  JAF_BROKER_ID: 'broker.id',
  JAF_PORT: 'broker.port',
  JAF_HOST: 'broker.host',
  JAF_CLUSTER_PORT: 'broker.clusterPort',
  JAF_HTTP_PORT: 'broker.httpPort',
  JAF_DATADIR: 'storage.dataDir',
  JAF_DATA_DIR: 'storage.dataDir',
  JAF_LOG_LEVEL: 'logging.level',
  JAF_LOG_FILE: 'logging.file'
};

let ENV_PATH_LOOKUP = null;

const CLI_ALIASES = {
  'port': 'broker.port',
  'host': 'broker.host',
  'cluster-port': 'broker.clusterPort',
  'http-port': 'broker.httpPort',
  'broker-id': 'broker.id',
  'data-dir': 'storage.dataDir',
  'datadir': 'storage.dataDir',
  'log-level': 'logging.level',
  'log-file': 'logging.file'
};

let CLI_PATH_LOOKUP = null;
let CLI_FLAT_LOOKUP = null;

function resolveCliKey(key) {
  if (!CLI_PATH_LOOKUP) {
    CLI_PATH_LOOKUP = new Map();
    CLI_FLAT_LOOKUP = new Map();
    for (const def of CONFIG_DEFS) {
      const kebab = def.path.replace(/([a-z0-9])([A-Z])/g, '$1-$2').toLowerCase();
      if (!CLI_PATH_LOOKUP.has(kebab)) CLI_PATH_LOOKUP.set(kebab, def.path);
      const flat = kebab.replace(/\./g, '-');
      if (!CLI_FLAT_LOOKUP.has(flat)) CLI_FLAT_LOOKUP.set(flat, def.path);
    }
  }
  return CLI_ALIASES[key] || CLI_PATH_LOOKUP.get(key) || CLI_FLAT_LOOKUP.get(key) || key;
}

function parseScalar(raw) {
  const s = String(raw);
  if (s === 'true') return true;
  if (s === 'false') return false;
  if (/^-?\d+$/.test(s)) return parseInt(s, 10);
  try { return JSON.parse(s); } catch (e) { return s; }
}

function setPath(obj, parts, value) {
  let cur = obj;
  for (let i = 0; i < parts.length - 1; i++) {
    if (typeof cur[parts[i]] !== 'object' || cur[parts[i]] === null) cur[parts[i]] = {};
    cur = cur[parts[i]];
  }
  cur[parts[parts.length - 1]] = value;
}

function getPath(obj, dotted) {
  let cur = obj;
  for (const p of dotted.split('.')) {
    if (cur === null || cur === undefined) return undefined;
    cur = cur[p];
  }
  return cur;
}

function deepMergeInto(target, src) {
  for (const key of Object.keys(src)) {
    const v = src[key];
    if (v && typeof v === 'object' && !Array.isArray(v) && target[key] && typeof target[key] === 'object' && !Array.isArray(target[key])) {
      deepMergeInto(target[key], v);
    } else {
      target[key] = v;
    }
  }
}

function coerceValue(def, value, errors, ctx) {
  if (value === null || value === undefined) return value;
  switch (def.type) {
    case 'int':
      if (typeof value !== 'number' || !Number.isInteger(value)) {
        if (typeof value === 'string' && /^-?\d+$/.test(value)) value = parseInt(value, 10);
        else { errors.push(ctx + ': expected integer'); return def.def; }
      }
      if (def.min !== undefined && value < def.min) { errors.push(ctx + ': must be >= ' + def.min); return def.def; }
      if (def.max !== undefined && value > def.max) { errors.push(ctx + ': must be <= ' + def.max); return def.def; }
      return value;
    case 'bool':
      if (typeof value === 'boolean') return value;
      if (value === 'true' || value === 1) return true;
      if (value === 'false' || value === 0) return false;
      errors.push(ctx + ': expected boolean');
      return def.def;
    case 'string':
      if (typeof value === 'string') return value;
      errors.push(ctx + ': expected string');
      return def.def;
    case 'json':
      return value;
    default:
      return value;
  }
}

class Config {
  constructor(values) {
    this.values = values;
    for (const def of CONFIG_DEFS) {
      const parts = def.path.split('.');
      if (getPath(this.values, def.path) === undefined) setPath(this.values, parts, def.def);
    }
  }
  get(dotted) {
    return getPath(this.values, dotted);
  }
  set(dotted, value) {
    setPath(this.values, dotted.split('.'), value);
  }
  topicDefaults() {
    return {
      numPartitions: this.get('topicDefaults.numPartitions'),
      replicationFactor: this.get('topicDefaults.replicationFactor'),
      retentionMs: this.get('topicDefaults.retentionMs'),
      retentionBytes: this.get('topicDefaults.retentionBytes'),
      cleanupPolicy: this.get('topicDefaults.cleanupPolicy'),
      minIsr: this.get('topicDefaults.minIsr'),
      segmentBytes: this.get('topicDefaults.segmentBytes') || this.get('storage.segmentBytes'),
      maxMessageBytes: this.get('storage.maxMessageBytes')
    };
  }
  advertisedHost() {
    return this.get('broker.advertisedHost') || this.get('broker.host');
  }
}

function validateSecurityConstraints(config, errors, options) {
  const skipBindCheck = options && options.skipBindCheck;
  const securityEnabled = config.get('security.enabled');
  const host = config.get('broker.host');
  const httpHost = config.get('broker.httpHost');
  if (!securityEnabled) {
    const hostsLoopback = isLoopbackHost(host) && isLoopbackHost(httpHost);
    if (!hostsLoopback && !config.get('security.allowUnauthenticatedNonLoopback')) {
      errors.push('security.enabled is false while broker.host (' + host + ') or broker.httpHost (' + httpHost + ') is not loopback; enable security or set security.allowUnauthenticatedNonLoopback=true');
    }
  }
  const users = config.get('security.users') || [];
  for (const user of users) {
    if (!user || typeof user.username !== 'string' || !user.username) {
      errors.push('security.users: every entry requires username');
      continue;
    }
    if (typeof user.password === 'string') {
      errors.push('security.users[' + user.username + ']: plaintext "password" field is forbidden; store passwordHash from "user add" command');
    }
    if (!user.passwordHash || typeof user.passwordHash !== 'string' || !user.passwordHash.startsWith('pbkdf2$')) {
      errors.push('security.users[' + user.username + ']: passwordHash must be a pbkdf2 hash');
    }
    if (!Array.isArray(user.roles)) {
      errors.push('security.users[' + user.username + ']: roles array is required');
    }
  }
  if (securityEnabled && !config.get('security.clusterSecret')) {
    errors.push('security.clusterSecret is required when security.enabled=true');
  }
  if (securityEnabled && users.length === 0) {
    errors.push('security.users must contain at least one user when security.enabled=true');
  }
  if (config.get('security.tls.enabled')) {
    for (const p of ['security.tls.certFile', 'security.tls.keyFile']) {
      const f = config.get(p);
      if (!f) errors.push(p + ' is required when security.tls.enabled=true');
      else {
        try { fs.accessSync(f, fs.constants.R_OK); } catch (e) { errors.push(p + ' is not readable: ' + f); }
      }
    }
  }
}

function validatePeers(config, errors) {
  const peers = config.get('cluster.peers') || [];
  const selfId = config.get('broker.id');
  if (!Array.isArray(peers)) { errors.push('cluster.peers must be an array'); return; }
  const seen = new Set();
  for (const p of peers) {
    if (!p || typeof p.id !== 'number' || typeof p.host !== 'string' || typeof p.clusterPort !== 'number') {
      errors.push('cluster.peers entries require numeric id, host, clusterPort');
      continue;
    }
    if (p.id === selfId) errors.push('cluster.peers must not include own broker id ' + selfId);
    if (seen.has(p.id)) errors.push('cluster.peers contains duplicate id ' + p.id);
    seen.add(p.id);
  }
}

function validatePorts(config, errors) {
  const ports = [
    ['broker.port', config.get('broker.port')],
    ['broker.clusterPort', config.get('broker.clusterPort')],
    ['broker.httpPort', config.get('broker.httpPort')]
  ];
  const used = new Map();
  for (const [name, port] of ports) {
    if (port !== 0 && used.has(port)) errors.push(name + ' collides with ' + used.get(port));
    used.set(port, name);
  }
}

function loadConfigFile(filePath) {
  const raw = fs.readFileSync(filePath, 'utf8');
  const parsed = JSON.parse(raw);
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw err(E.INVALID_CONFIG, 'config file must contain a JSON object');
  }
  return parsed;
}

function loadConfig(options) {
  const opts = options || {};
  const fileJson = opts.configFile ? loadConfigFile(opts.configFile) : {};
  const merged = {};
  deepMergeInto(merged, fileJson);
  const envJson = {};
  for (const [envName, dotted] of Object.entries(ENV_ALIASES)) {
    if (process.env[envName] !== undefined) setPath(envJson, dotted.split('.'), parseScalar(process.env[envName]));
  }
  if (!ENV_PATH_LOOKUP) {
    ENV_PATH_LOOKUP = new Map();
    for (const def of CONFIG_DEFS) ENV_PATH_LOOKUP.set(def.path.toLowerCase(), def.path);
  }
  for (const envName of Object.keys(process.env)) {
    if (!envName.startsWith('JAF_') || envName === 'JAF_CONFIG') continue;
    if (ENV_ALIASES[envName]) continue;
    const rest = envName.slice(4);
    if (rest.includes('__')) {
      const raw = rest.replace(/__/g, '.');
      const dotted = ENV_PATH_LOOKUP.get(raw.toLowerCase()) || raw;
      setPath(envJson, dotted.split('.'), parseScalar(process.env[envName]));
    }
  }
  deepMergeInto(merged, envJson);
  if (opts.argv) {
    const cliJson = {};
    for (const arg of opts.argv) {
      if (!arg.startsWith('--')) continue;
      const body = arg.slice(2);
      const eq = body.indexOf('=');
      if (eq < 0) continue;
      const key = body.slice(0, eq);
      const value = parseScalar(body.slice(eq + 1));
      const dotted = resolveCliKey(key);
      setPath(cliJson, dotted.split('.'), value);
    }
    deepMergeInto(merged, cliJson);
  }
  const errors = [];
  for (const def of CONFIG_DEFS) {
    const raw = getPath(merged, def.path);
    if (raw === undefined) continue;
    const coerced = coerceValue(def, raw, errors, def.path);
    setPath(merged, def.path.split('.'), coerced);
    if (def.enum && !def.enum.includes(coerced)) {
      errors.push(def.path + ': must be one of ' + def.enum.join(', '));
    }
  }
  const config = new Config(merged);
  validatePorts(config, errors);
  validatePeers(config, errors);
  if (!opts.skipSecurityValidation) validateSecurityConstraints(config, errors, opts);
  if (errors.length) {
    throw err(E.INVALID_CONFIG, 'invalid configuration:\n  - ' + errors.join('\n  - '));
  }
  return config;
}

const TOPIC_CONFIG_KEYS = new Set(['retentionMs', 'retentionBytes', 'cleanupPolicy', 'minIsr', 'segmentBytes', 'maxMessageBytes']);

function sanitizeTopicConfigs(input, defaults, errors) {
  const out = {};
  for (const key of TOPIC_CONFIG_KEYS) out[key] = defaults[key];
  if (!input) return out;
  for (const key of Object.keys(input)) {
    if (!TOPIC_CONFIG_KEYS.has(key)) {
      errors.push('unknown topic config: ' + key);
      continue;
    }
    out[key] = input[key];
  }
  if (!Number.isInteger(out.retentionMs) || out.retentionMs < 1000) errors.push('retentionMs must be an integer >= 1000');
  if (!Number.isInteger(out.retentionBytes) || (out.retentionBytes !== -1 && out.retentionBytes < 1024)) errors.push('retentionBytes must be -1 or >= 1024');
  if (!['delete', 'compact'].includes(out.cleanupPolicy)) errors.push('cleanupPolicy must be delete or compact');
  if (!Number.isInteger(out.minIsr) || out.minIsr < 1) errors.push('minIsr must be >= 1');
  if (!Number.isInteger(out.segmentBytes) || out.segmentBytes < 1024) errors.push('segmentBytes must be >= 1024');
  if (!Number.isInteger(out.maxMessageBytes) || out.maxMessageBytes < 64) errors.push('maxMessageBytes must be >= 64');
  return out;
}

function validateTopicName(name) {
  return typeof name === 'string' && /^[a-zA-Z0-9._-]{1,200}$/.test(name) && !name.startsWith('.');
}

class MetadataState {
  constructor(clusterId, topicDefaults) {
    this.clusterId = clusterId;
    this.topicDefaults = topicDefaults || defaultsForValidation();
    this.brokers = new Map();
    this.topics = new Map();
    this.applyVersion = 0;
  }

  sortedBrokerIds() {
    return [...this.brokers.keys()].sort((a, b) => a - b);
  }

  _assignReplicas(numPartitions, replicationFactor, startPartition) {
    const brokerIds = this.sortedBrokerIds();
    if (brokerIds.length < replicationFactor) return null;
    const partitions = [];
    for (let p = 0; p < numPartitions; p++) {
      const replicas = [];
      const startIndex = (p + startPartition) % brokerIds.length;
      for (let r = 0; r < replicationFactor; r++) {
        replicas.push(brokerIds[(startIndex + r) % brokerIds.length]);
      }
      partitions.push({ replicas, leader: replicas[0], leaderEpoch: 0, isr: replicas.slice(), unavailable: false });
    }
    return partitions;
  }

  validateCommand(cmd) {
    if (!cmd || typeof cmd.op !== 'string') return { ok: false, code: E.INVALID_REQUEST, message: 'malformed metadata command' };
    switch (cmd.op) {
      case 'noop':
        return { ok: true };
      case 'registerBroker': {
        const b = cmd.broker;
        if (!b || !Number.isInteger(b.id) || b.id < 0 || typeof b.host !== 'string' || !Number.isInteger(b.clientPort) || !Number.isInteger(b.clusterPort)) {
          return { ok: false, code: E.INVALID_REQUEST, message: 'invalid broker registration payload' };
        }
        return { ok: true };
      }
      case 'createTopic': {
        if (!validateTopicName(cmd.name)) return { ok: false, code: E.INVALID_TOPIC, message: 'invalid topic name' };
        if (this.topics.has(cmd.name)) return { ok: false, code: E.TOPIC_ALREADY_EXISTS, message: 'topic already exists' };
        if (!Number.isInteger(cmd.numPartitions) || cmd.numPartitions < 1 || cmd.numPartitions > 10000) return { ok: false, code: E.INVALID_CONFIG, message: 'numPartitions must be 1..10000' };
        if (!Number.isInteger(cmd.replicationFactor) || cmd.replicationFactor < 1 || cmd.replicationFactor > 100) return { ok: false, code: E.INVALID_CONFIG, message: 'replicationFactor must be 1..100' };
        if (this.brokers.size < cmd.replicationFactor) return { ok: false, code: E.INVALID_CONFIG, message: 'replicationFactor ' + cmd.replicationFactor + ' exceeds registered brokers ' + this.brokers.size };
        const errors = [];
        const configs = sanitizeTopicConfigs(cmd.configs || {}, this.topicDefaults, errors);
        if (errors.length) return { ok: false, code: E.INVALID_CONFIG, message: errors.join('; ') };
        if (configs.minIsr > cmd.replicationFactor) return { ok: false, code: E.INVALID_CONFIG, message: 'minIsr cannot exceed replicationFactor' };
        return { ok: true };
      }
      case 'deleteTopic': {
        if (!this.topics.has(cmd.name)) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown topic' };
        return { ok: true };
      }
      case 'alterTopicConfig': {
        const topic = this.topics.get(cmd.name);
        if (!topic) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown topic' };
        const errors = [];
        sanitizeTopicConfigs({ ...topic.configs, ...(cmd.configs || {}) }, this.topicDefaults, errors);
        if (errors.length) return { ok: false, code: E.INVALID_CONFIG, message: errors.join('; ') };
        return { ok: true };
      }
      case 'createPartitions': {
        const topic = this.topics.get(cmd.name);
        if (!topic) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown topic' };
        if (!Number.isInteger(cmd.count) || cmd.count <= topic.partitions.length || cmd.count > 10000) {
          return { ok: false, code: E.INVALID_CONFIG, message: 'partition count must grow and stay under 10000' };
        }
        return { ok: true };
      }
      case 'updateIsr': {
        const topic = this.topics.get(cmd.topic);
        if (!topic) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown topic' };
        const part = topic.partitions[cmd.partition];
        if (!part) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown partition' };
        if (cmd.leader !== part.leader) return { ok: false, code: E.NOT_LEADER, message: 'only the partition leader may update isr' };
        if (cmd.leaderEpoch !== part.leaderEpoch) return { ok: false, code: E.NOT_LEADER, message: 'leader epoch mismatch' };
        if (!Array.isArray(cmd.isr) || cmd.isr.length === 0) return { ok: false, code: E.INVALID_REQUEST, message: 'isr must be non-empty' };
        for (const id of cmd.isr) {
          if (!part.replicas.includes(id)) return { ok: false, code: E.INVALID_REQUEST, message: 'isr member ' + id + ' is not a replica' };
        }
        return { ok: true };
      }
      case 'leaderAndIsr': {
        const topic = this.topics.get(cmd.topic);
        if (!topic) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown topic' };
        const part = topic.partitions[cmd.partition];
        if (!part) return { ok: false, code: E.UNKNOWN_TOPIC_OR_PARTITION, message: 'unknown partition' };
        if (cmd.leaderEpoch <= part.leaderEpoch) return { ok: false, code: E.INVALID_REQUEST, message: 'leader epoch must increase' };
        if (cmd.leader !== -1 && !part.replicas.includes(cmd.leader)) return { ok: false, code: E.INVALID_REQUEST, message: 'leader is not a replica' };
        if (Array.isArray(cmd.isr)) {
          for (const id of cmd.isr) {
            if (!part.replicas.includes(id)) return { ok: false, code: E.INVALID_REQUEST, message: 'isr member ' + id + ' is not a replica' };
          }
        }
        return { ok: true };
      }
      default:
        return { ok: false, code: E.INVALID_REQUEST, message: 'unknown metadata op ' + cmd.op };
    }
  }

  apply(cmd) {
    const check = this.validateCommand(cmd);
    if (!check.ok) return check;
    this.applyVersion += 1;
    switch (cmd.op) {
      case 'noop':
        return { ok: true };
      case 'registerBroker': {
        const b = cmd.broker;
        this.brokers.set(b.id, {
          id: b.id,
          host: b.host,
          clientPort: b.clientPort,
          clusterPort: b.clusterPort,
          httpPort: b.httpPort || 0,
          registeredAtMs: nowMs()
        });
        return { ok: true };
      }
      case 'createTopic': {
        const partitions = this._assignReplicas(cmd.numPartitions, cmd.replicationFactor, 0);
        if (!partitions) return { ok: false, code: E.INVALID_CONFIG, message: 'not enough brokers' };
        const errors = [];
        const configs = sanitizeTopicConfigs(cmd.configs || {}, this.topicDefaults, errors);
        this.topics.set(cmd.name, {
          name: cmd.name,
          partitions,
          configs,
          creationMs: nowMs()
        });
        return { ok: true };
      }
      case 'deleteTopic': {
        this.topics.delete(cmd.name);
        return { ok: true };
      }
      case 'alterTopicConfig': {
        const topic = this.topics.get(cmd.name);
        topic.configs = { ...topic.configs, ...(cmd.configs || {}) };
        return { ok: true };
      }
      case 'createPartitions': {
        const topic = this.topics.get(cmd.name);
        const replicationFactor = topic.partitions[0].replicas.length;
        const addition = this._assignReplicas(cmd.count - topic.partitions.length, replicationFactor, topic.partitions.length);
        if (!addition) return { ok: false, code: E.INVALID_CONFIG, message: 'not enough brokers' };
        for (const part of addition) topic.partitions.push(part);
        return { ok: true };
      }
      case 'updateIsr': {
        const part = this.topics.get(cmd.topic).partitions[cmd.partition];
        const changed = JSON.stringify(part.isr) !== JSON.stringify(cmd.isr);
        part.isr = cmd.isr.slice();
        return { ok: true, changed };
      }
      case 'leaderAndIsr': {
        const part = this.topics.get(cmd.topic).partitions[cmd.partition];
        part.leader = cmd.leader;
        part.leaderEpoch = cmd.leaderEpoch;
        if (Array.isArray(cmd.isr)) part.isr = cmd.isr.slice();
        part.unavailable = cmd.leader === -1;
        return { ok: true };
      }
      default:
        return { ok: false, code: E.INVALID_REQUEST, message: 'unreachable' };
    }
  }

  topicPartitionsForBroker(brokerId) {
    const out = [];
    for (const topic of this.topics.values()) {
      for (let p = 0; p < topic.partitions.length; p++) {
        if (topic.partitions[p].replicas.includes(brokerId)) out.push({ topic: topic.name, partition: p, meta: topic.partitions[p], configs: topic.configs });
      }
    }
    return out;
  }

  partitionRef(topicName, partition) {
    const topic = this.topics.get(topicName);
    if (!topic) return null;
    if (partition < 0 || partition >= topic.partitions.length) return null;
    return { topic: topic, part: topic.partitions[partition] };
  }

  describeTopic(name) {
    const topic = this.topics.get(name);
    if (!topic) return null;
    return {
      name: topic.name,
      configs: topic.configs,
      creationMs: topic.creationMs,
      partitions: topic.partitions.map(p => ({
        replicas: p.replicas,
        leader: p.leader,
        leaderEpoch: p.leaderEpoch,
        isr: p.isr,
        unavailable: !!p.unavailable
      }))
    };
  }
}

function defaultsForValidation() {
  return {
    retentionMs: 604800000,
    retentionBytes: -1,
    cleanupPolicy: 'delete',
    minIsr: 1,
    segmentBytes: 67108864,
    maxMessageBytes: 1048576
  };
}

class ClusterBus {
  constructor(options) {
    this.selfId = options.selfId;
    this.clusterId = options.clusterId;
    this.secret = options.secret || '';
    this.bindHost = options.bindHost;
    this.port = options.port;
    this.tlsOpts = options.tlsOpts || null;
    this.log = options.logger;
    this.onFrame = options.onFrame;
    this.onPeerUp = options.onPeerUp || null;
    this.onPeerDown = options.onPeerDown || null;
    this.endpointResolver = options.endpointResolver;
    this.maxFrameBytes = options.maxFrameBytes;
    this.server = null;
    this.connections = new Map();
    this.pendingDials = new Map();
    this.nextCorrelation = 1 + Math.floor(Math.random() * 1073741823);
    this.closed = false;
  }

  async start() {
    const handler = socket => this._onSocket(socket, false);
    if (this.tlsOpts) {
      this.server = tls.createServer({ ...this.tlsOpts, rejectUnauthorized: false }, handler);
    } else {
      this.server = net.createServer(handler);
    }
    this.server.on('error', e => {
      this.log.error('cluster server error', { error: e.message });
    });
    await new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(this.port, this.bindHost, () => {
        this.server.off('error', reject);
        this.port = this.server.address().port;
        resolve();
      });
    });
  }

  async stop() {
    this.closed = true;
    for (const conn of this.connections.values()) this._dropConnection(conn, 'shutdown');
    if (this.server) {
      await new Promise(resolve => this.server.close(() => resolve()));
      this.server = null;
    }
  }

  _dropConnection(conn, reason) {
    if (conn.dropped) return;
    conn.dropped = true;
    try { conn.socket.destroy(); } catch (e) { }
    for (const pending of conn.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(err(E.NETWORK_ERROR, 'cluster connection closed: ' + reason));
    }
    conn.pending.clear();
    if (conn.peerId !== null && this.connections.get(conn.peerId) === conn) {
      this.connections.delete(conn.peerId);
      if (this.onPeerDown) this.onPeerDown(conn.peerId);
    }
  }

  _onSocket(socket, outgoing) {
    const conn = {
      socket,
      outgoing,
      peerId: null,
      helloDone: false,
      pending: new Map(),
      decoder: new FrameDecoder(this.maxFrameBytes,
        frame => this._onFrame(conn, frame),
        e => this._dropConnection(conn, e.message))
    };
    socket.on('data', chunk => conn.decoder.feed(chunk));
    socket.on('error', () => this._dropConnection(conn, 'socket error'));
    socket.on('close', () => this._dropConnection(conn, 'socket closed'));
    socket.setNoDelay(true);
    if (outgoing) {
      const corr = this.nextCorrelation++;
      const body = new ByteWriter();
      body.i16(PROTOCOL_VERSION).i32(this.selfId).string(this.clusterId).string(this.secret);
      conn.pending.set(corr, {
        apiKey: API.CLUSTER_HELLO,
        resolve: reader => {
          const code = reader.i16();
          const message = reader.string();
          const remoteId = reader.i32();
          if (code !== E.NONE) {
            this._dropConnection(conn, 'hello rejected: ' + message);
            return;
          }
          conn.peerId = remoteId;
          if (remoteId < this.selfId) {
            const existing = this.connections.get(remoteId);
            if (existing && existing !== conn) {
              this._dropConnection(conn, 'outgoing connection loses to canonical peer connection');
              return;
            }
          } else {
            const existing = this.connections.get(remoteId);
            if (existing && existing !== conn) this._dropConnection(existing, 'duplicate connection');
          }
          if (!conn.dropped) {
            this.connections.set(remoteId, conn);
            conn.helloDone = true;
            if (this.onPeerUp) this.onPeerUp(remoteId);
          }
        },
        reject: e => this._dropConnection(conn, 'hello failed: ' + e.message),
        timer: setTimeout(() => this._dropConnection(conn, 'hello timeout'), 5000)
      });
      socket.write(encodeFrame(API.CLUSTER_HELLO, PROTOCOL_VERSION, corr, body.toBuffer()));
    }
  }

  _onFrame(conn, frame) {
    const pending = conn.pending.get(frame.correlationId);
    if (pending && pending.apiKey === frame.apiKey) {
      conn.pending.delete(frame.correlationId);
      clearTimeout(pending.timer);
      pending.resolve(new ByteReader(frame.body));
      return;
    }
    if (frame.apiKey === API.CLUSTER_HELLO) {
      const reader = new ByteReader(frame.body);
      const protocolVersion = reader.i16();
      const brokerId = reader.i32();
      const clusterId = reader.string();
      const secret = reader.string();
      let code = E.NONE;
      let message = '';
      if (protocolVersion !== PROTOCOL_VERSION) { code = E.UNSUPPORTED_VERSION; message = 'unsupported cluster protocol version'; }
      else if (clusterId !== this.clusterId) { code = E.INVALID_REQUEST; message = 'cluster id mismatch'; }
      else if (this.secret && secret !== this.secret) { code = E.AUTHENTICATION_FAILED; message = 'cluster secret mismatch'; }
      if (code !== E.NONE) {
        const body = new ByteWriter().i16(code).string(message).i32(-1);
        conn.socket.write(encodeFrame(API.CLUSTER_HELLO, PROTOCOL_VERSION, frame.correlationId, body.toBuffer()));
        setTimeout(() => this._dropConnection(conn, 'hello rejected'), 50);
        return;
      }
      if (brokerId === this.selfId) {
        const body = new ByteWriter().i16(E.INVALID_REQUEST).string('cannot cluster with self').i32(-1);
        conn.socket.write(encodeFrame(API.CLUSTER_HELLO, PROTOCOL_VERSION, frame.correlationId, body.toBuffer()));
        setTimeout(() => this._dropConnection(conn, 'self connection'), 50);
        return;
      }
      conn.peerId = brokerId;
      if (brokerId > this.selfId && this.pendingDials.has(brokerId)) {
        const body = new ByteWriter().i16(E.NONE).string('').i32(this.selfId);
        conn.socket.write(encodeFrame(API.CLUSTER_HELLO, PROTOCOL_VERSION, frame.correlationId, body.toBuffer()));
        setTimeout(() => this._dropConnection(conn, 'incoming connection loses to pending canonical dial'), 50);
        return;
      }
      const existing = this.connections.get(brokerId);
      if (existing && existing !== conn) this._dropConnection(existing, 'duplicate connection');
      conn.peerId = brokerId;
      this.connections.set(brokerId, conn);
      conn.helloDone = true;
      const body = new ByteWriter().i16(E.NONE).string('').i32(this.selfId);
      conn.socket.write(encodeFrame(API.CLUSTER_HELLO, PROTOCOL_VERSION, frame.correlationId, body.toBuffer()));
      if (this.onPeerUp) this.onPeerUp(brokerId);
      return;
    }
    if (!conn.helloDone || conn.peerId === null) {
      this._dropConnection(conn, 'frame before hello');
      return;
    }
    this._dispatch(conn, frame);
  }

  async _dispatch(conn, frame) {
    let response;
    try {
      const result = await this.onFrame(conn.peerId, frame.apiKey, new ByteReader(frame.body));
      const body = new ByteWriter();
      body.i16(E.NONE);
      if (result && result.write) await result.write(body);
      response = encodeFrame(frame.apiKey, PROTOCOL_VERSION, frame.correlationId, body.toBuffer());
    } catch (e) {
      const code = e instanceof VistoError ? e.code : E.UNKNOWN_SERVER_ERROR;
      const body = new ByteWriter().i16(code).string(String(e.message || 'internal error'));
      response = encodeFrame(frame.apiKey, PROTOCOL_VERSION, frame.correlationId, body.toBuffer());
      this.log.warn('cluster request failed', { api: API_NAMES[frame.apiKey] || frame.apiKey, peer: conn.peerId, error: e.message });
    }
    try {
      conn.socket.write(response);
    } catch (e) {
      this._dropConnection(conn, 'write failed');
    }
  }

  hasConnection(peerId) {
    return this.connections.has(peerId);
  }

  connectedPeers() {
    return [...this.connections.keys()];
  }

  async ensureConnected(peerId, timeoutMs) {
    const deadline = nowMs() + (timeoutMs || 10000);
    while (nowMs() < deadline && !this.closed) {
      if (this.connections.has(peerId)) return this.connections.get(peerId);
      const endpoint = this.endpointResolver(peerId);
      if (endpoint && !this.pendingDials.has(peerId)) {
        this._dial(peerId, endpoint);
      }
      await sleep(150);
    }
    throw err(E.NETWORK_ERROR, 'no cluster connection to broker ' + peerId);
  }

  _dial(peerId, endpoint) {
    const dialPromise = (async () => {
      const socket = this.tlsOpts
        ? tls.connect({ ...this.tlsOpts, host: endpoint.host, port: endpoint.port, rejectUnauthorized: false })
        : net.connect({ host: endpoint.host, port: endpoint.port });
      await new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(err(E.NETWORK_ERROR, 'dial timeout')), 4000);
        socket.once('connect', () => { clearTimeout(t); resolve(); });
        socket.once('error', e => { clearTimeout(t); reject(e); });
      });
      const conn = this.connections.get(peerId);
      if (conn) { try { socket.destroy(); } catch (e) { } return; }
      this._onSocket(socket, true);
      return;
    })().catch(e => {
      this.log.debug('cluster dial failed', { peer: peerId, error: e.message });
    }).finally(() => {
      this.pendingDials.delete(peerId);
    });
    this.pendingDials.set(peerId, dialPromise);
    return dialPromise;
  }

  send(peerId, apiKey, writeBody, readResponse, timeoutMs) {
    const timeout = timeoutMs || 10000;
    return new Promise((resolve, reject) => {
      this.ensureConnected(peerId, Math.min(timeout, 5000)).then(conn => {
        const corr = this.nextCorrelation++;
        const body = new ByteWriter();
        writeBody(body);
        const entry = {
          apiKey,
          resolve: reader => {
            const code = reader.i16();
            if (code !== E.NONE) {
              const message = reader.string();
              reject(err(code, message || 'cluster rpc failed'));
              return;
            }
            try {
              resolve(readResponse ? readResponse(reader) : { ok: true });
            } catch (e) {
              reject(e);
            }
          },
          reject,
          timer: setTimeout(() => {
            conn.pending.delete(corr);
            reject(err(E.REQUEST_TIMEOUT, 'cluster rpc timeout'));
          }, timeout)
        };
        conn.pending.set(corr, entry);
        try {
          conn.socket.write(encodeFrame(apiKey, PROTOCOL_VERSION, corr, body.toBuffer()));
        } catch (e) {
          conn.pending.delete(corr);
          clearTimeout(entry.timer);
          reject(err(E.NETWORK_ERROR, 'cluster socket write failed'));
        }
      }).catch(reject);
    });
  }
}

module.exports = {
  CONFIG_DEFS, ENV_ALIASES, CLI_ALIASES, resolveCliKey, parseScalar,
  setPath, getPath, deepMergeInto, coerceValue, Config,
  validateSecurityConstraints, validatePeers, validatePorts, loadConfigFile, loadConfig,
  TOPIC_CONFIG_KEYS, sanitizeTopicConfigs, validateTopicName, defaultsForValidation, MetadataState,
  ClusterBus,
};
