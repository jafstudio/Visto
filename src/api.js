const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const net = require('net');
const tls = require('tls');
const crypto = require('crypto');

const VERSION = '1.0.0';
const PRODUCT_NAME = 'Jaf Visto';
const PROTOCOL_VERSION = 1;
const MIN_API_VERSION = 1;
const MAX_API_VERSION = 1;
const RECORD_BATCH_MAGIC = 1;
const ATTR_CONTROL = 0x01;
const ATTR_TRANSACTIONAL = 0x02;
const TIMESTAMP_EARLIEST = -2;
const TIMESTAMP_LATEST = -1;
const MAX_I53 = Number.MAX_SAFE_INTEGER;
const MAX_U16 = 65535;
const HTTP_PREFIX = String.fromCharCode(47, 47);

const API = {
  HANDSHAKE: 1,
  METADATA: 2,
  PRODUCE: 3,
  FETCH: 4,
  LIST_OFFSETS: 5,
  OFFSET_COMMIT: 6,
  OFFSET_FETCH: 7,
  FIND_COORDINATOR: 8,
  JOIN_GROUP: 9,
  SYNC_GROUP: 10,
  HEARTBEAT: 11,
  LEAVE_GROUP: 12,
  CREATE_TOPICS: 13,
  DELETE_TOPICS: 14,
  ALTER_TOPIC_CONFIG: 15,
  CREATE_PARTITIONS: 16,
  LIST_GROUPS: 17,
  DESCRIBE_GROUP: 18,
  INIT_PRODUCER_ID: 19,
  ADD_PARTITIONS_TO_TXN: 20,
  TXN_OFFSET_COMMIT: 21,
  END_TXN: 22,
  DESCRIBE_TOPICS: 23,
  SHUTDOWN: 24,
  CLUSTER_HELLO: 99,
  RAFT_VOTE: 100,
  RAFT_APPEND: 101,
  RAFT_FORWARD: 102,
  REPLICA_FETCH: 103,
  TXN_MARKER: 104,
  BROKER_REGISTER: 105,
  BROKER_HEARTBEAT: 106,
  CLUSTER_QUERY: 110
};

const API_NAMES = {};
for (const [name, key] of Object.entries(API)) API_NAMES[key] = name;

const E = {
  UNKNOWN: -1,
  NONE: 0,
  OFFSET_OUT_OF_RANGE: 1,
  CORRUPT_MESSAGE: 2,
  UNKNOWN_TOPIC_OR_PARTITION: 3,
  NOT_LEADER: 4,
  MESSAGE_TOO_LARGE: 5,
  NOT_ENOUGH_REPLICAS: 6,
  REQUEST_TIMEOUT: 7,
  NOT_COORDINATOR: 8,
  NOT_CONTROLLER: 9,
  ILLEGAL_GENERATION: 10,
  UNKNOWN_MEMBER_ID: 11,
  REBALANCE_IN_PROGRESS: 12,
  INVALID_TOPIC: 13,
  TOPIC_ALREADY_EXISTS: 14,
  INVALID_CONFIG: 15,
  AUTHENTICATION_FAILED: 16,
  ACL_DENIED: 17,
  RATE_LIMITED: 18,
  DUPLICATE_SEQUENCE: 19,
  OUT_OF_ORDER_SEQUENCE: 20,
  INVALID_PRODUCER_EPOCH: 21,
  TRANSACTIONAL_ID_NOT_FOUND: 22,
  INVALID_TRANSACTION_STATE: 23,
  IO_ERROR: 24,
  DISK_FULL: 25,
  PROTOCOL_ERROR: 26,
  UNSUPPORTED_VERSION: 27,
  INVALID_REQUEST: 28,
  LEADER_NOT_AVAILABLE: 29,
  SERVER_SHUTTING_DOWN: 30,
  NETWORK_ERROR: 31,
  UNKNOWN_SERVER_ERROR: 32,
  OPERATION_NOT_ATTEMPTED: 33
};

const RETRYABLE_ERRORS = new Set([
  E.NOT_LEADER, E.NOT_COORDINATOR, E.NOT_CONTROLLER, E.REQUEST_TIMEOUT,
  E.NETWORK_ERROR, E.RATE_LIMITED, E.NOT_ENOUGH_REPLICAS, E.LEADER_NOT_AVAILABLE,
  E.UNKNOWN_TOPIC_OR_PARTITION
]);

class VistoError extends Error {
  constructor(code, message, extra) {
    super(message);
    this.name = 'VistoError';
    this.code = code;
    this.retryable = RETRYABLE_ERRORS.has(code);
    if (extra) Object.assign(this, extra);
  }
}

function err(code, message, extra) {
  return new VistoError(code, message || 'error', extra);
}

function nowMs() {
  return Date.now();
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function randomBetween(min, max) {
  return min + Math.floor(Math.random() * (max - min));
}

function randomToken(bytes) {
  return crypto.randomBytes(bytes || 12).toString('hex');
}

const CRC32C_POLY = 0x82F63B78;
const CRC32C_TABLE = new Int32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) c = (c & 1) ? ((c >>> 1) ^ CRC32C_POLY) : (c >>> 1);
  CRC32C_TABLE[i] = c;
}

function crc32c(buf, start, end, seed) {
  const last = end === undefined ? buf.length : end;
  let c = (seed === undefined ? 0 : seed) ^ 0xFFFFFFFF;
  for (let i = start === undefined ? 0 : start; i < last; i++) {
    c = CRC32C_TABLE[(c ^ buf[i]) & 0xFF] ^ (c >>> 8);
  }
  return (c ^ 0xFFFFFFFF) >>> 0;
}

function murmur2(data) {
  const length = data.length;
  const seed = 0x9747b28c;
  const m = 0x5bd1e995;
  const r = 24;
  let h = (seed ^ length) >>> 0;
  let i = 0;
  let rem = length;
  while (rem >= 4) {
    let k = (data[i] | (data[i + 1] << 8) | (data[i + 2] << 16) | (data[i + 3] << 24)) >>> 0;
    k = Math.imul(k, m) >>> 0;
    k = (k ^ (k >>> r)) >>> 0;
    k = Math.imul(k, m) >>> 0;
    h = Math.imul(h, m) >>> 0;
    h = (h ^ k) >>> 0;
    i += 4;
    rem -= 4;
  }
  if (rem === 3) { h = (h ^ (data[i + 2] << 16)) >>> 0; }
  if (rem >= 2) { h = (h ^ (data[i + 1] << 8)) >>> 0; }
  if (rem >= 1) {
    h = (h ^ data[i]) >>> 0;
    h = Math.imul(h, m) >>> 0;
  }
  h = (h ^ (h >>> 13)) >>> 0;
  h = Math.imul(h, m) >>> 0;
  h = (h ^ (h >>> 15)) >>> 0;
  return h >>> 0;
}

function toKeyBuffer(key) {
  if (key === null || key === undefined) return null;
  if (Buffer.isBuffer(key)) return key;
  if (key instanceof Uint8Array) return Buffer.from(key);
  return Buffer.from(String(key), 'utf8');
}

function toValueBuffer(value) {
  if (value === null || value === undefined) return null;
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof Uint8Array) return Buffer.from(value);
  if (typeof value === 'string') return Buffer.from(value, 'utf8');
  return Buffer.from(JSON.stringify(value), 'utf8');
}

function partitionForKey(keyBuf, numPartitions) {
  if (!keyBuf || keyBuf.length === 0) return -1;
  return (murmur2(keyBuf) & 0x7fffffff) % numPartitions;
}

function coordinatorIndexFor(keyStr, sortedBrokerIds) {
  const h = murmur2(Buffer.from(String(keyStr), 'utf8'));
  return sortedBrokerIds[h % sortedBrokerIds.length];
}

function isLoopbackHost(host) {
  if (!host) return true;
  const h = String(host);
  return h === 'localhost' || h === '::1' || h === '0:0:0:0:0:0:0:1' || h.startsWith('127.');
}

function pbkdf2Hash(password, iterations, salt) {
  const iters = iterations || 120000;
  const saltBuf = salt ? Buffer.from(salt, 'hex') : crypto.randomBytes(16);
  const dk = crypto.pbkdf2Sync(String(password), saltBuf, iters, 32, 'sha256');
  return 'pbkdf2$' + iters + '$' + saltBuf.toString('hex') + '$' + dk.toString('hex');
}

function verifyPasswordHash(password, stored) {
  try {
    const parts = String(stored).split('$');
    if (parts.length !== 4 || parts[0] !== 'pbkdf2') return false;
    const iters = parseInt(parts[1], 10);
    const salt = parts[2];
    const expected = Buffer.from(parts[3], 'hex');
    const actual = crypto.pbkdf2Sync(String(password), Buffer.from(salt, 'hex'), iters, expected.length, 'sha256');
    return expected.length === actual.length && crypto.timingSafeEqual(expected, actual);
  } catch (e) {
    return false;
  }
}

async function ensureDir(dir) {
  await fsp.mkdir(dir, { recursive: true });
}

async function fsyncDirSafe(dir) {
  try {
    const handle = await fsp.open(dir, 'r');
    try { await handle.sync(); } finally { await handle.close(); }
  } catch (e) {
    if (e.code !== 'EINVAL' && e.code !== 'EPERM' && e.code !== 'EACCES') throw e;
  }
}

async function atomicWriteJson(file, obj) {
  const tmp = file + '.tmp-' + process.pid + '-' + randomToken(4);
  const data = Buffer.from(JSON.stringify(obj), 'utf8');
  const handle = await fsp.open(tmp, 'w');
  try {
    await handle.writeFile(data);
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fsp.rename(tmp, file);
  await fsyncDirSafe(path.dirname(file));
}

async function atomicWriteBuffer(file, data) {
  const tmp = file + '.tmp-' + process.pid + '-' + randomToken(4);
  const handle = await fsp.open(tmp, 'w');
  try {
    await handle.writeFile(data);
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fsp.rename(tmp, file);
  await fsyncDirSafe(path.dirname(file));
}

async function readJsonFile(file) {
  try {
    const raw = await fsp.readFile(file, 'utf8');
    return JSON.parse(raw);
  } catch (e) {
    if (e.code === 'ENOENT') return null;
    throw e;
  }
}

class TimerRegistry {
  constructor() {
    this.timeouts = new Set();
    this.intervals = new Set();
  }
  setTimeout(fn, ms) {
    const t = setTimeout(() => { this.timeouts.delete(t); fn(); }, ms);
    this.timeouts.add(t);
    return t;
  }
  setInterval(fn, ms) {
    const t = setInterval(fn, ms);
    this.intervals.add(t);
    return t;
  }
  clearTimeout(t) {
    clearTimeout(t);
    this.timeouts.delete(t);
  }
  clearInterval(t) {
    clearInterval(t);
    this.intervals.delete(t);
  }
  clearAll() {
    for (const t of this.timeouts) clearTimeout(t);
    for (const t of this.intervals) clearInterval(t);
    this.timeouts.clear();
    this.intervals.clear();
  }
}

class Logger {
  constructor(options) {
    const opts = options || {};
    this.level = Logger.LEVELS[opts.level] === undefined ? 2 : Logger.LEVELS[opts.level];
    this.json = !!opts.json;
    this.fileStream = null;
    this.name = opts.name || 'jaf-visto';
    if (opts.file) {
      try {
        this.fileStream = fs.createWriteStream(opts.file, { flags: 'a' });
      } catch (e) {
        this.fileStream = null;
      }
    }
  }
  static get LEVELS() { return { debug: 0, info: 1, warn: 2, error: 3 }; }
  static levelName(level) { return ['debug', 'info', 'warn', 'error'][level]; }
  write(level, msg, extra) {
    if (level < this.level) return;
    const ts = new Date().toISOString();
    const line = this.json
      ? JSON.stringify({ ts, level: Logger.levelName(level), component: this.name, msg, ...(extra || {}) })
      : ts + ' ' + Logger.levelName(level).toUpperCase().padEnd(5) + ' [' + this.name + '] ' + msg + (extra && Object.keys(extra).length ? ' ' + JSON.stringify(extra) : '');
    try { process.stdout.write(line + '\n'); } catch (e) { }
    if (this.fileStream) { try { this.fileStream.write(line + '\n'); } catch (e) { } }
  }
  debug(msg, extra) { this.write(0, msg, extra); }
  info(msg, extra) { this.write(1, msg, extra); }
  warn(msg, extra) { this.write(2, msg, extra); }
  error(msg, extra) { this.write(3, msg, extra); }
  close() {
    if (this.fileStream) {
      try { this.fileStream.end(); } catch (e) { }
      this.fileStream = null;
    }
  }
}

class ByteWriter {
  constructor() {
    this.chunks = [];
    this.length = 0;
  }
  _push(buf) {
    this.chunks.push(buf);
    this.length += buf.length;
    return this;
  }
  i8(v) {
    const b = Buffer.allocUnsafe(1);
    b.writeInt8(v);
    return this._push(b);
  }
  u8(v) {
    const b = Buffer.allocUnsafe(1);
    b.writeUInt8(v);
    return this._push(b);
  }
  i16(v) {
    const b = Buffer.allocUnsafe(2);
    b.writeInt16BE(v);
    return this._push(b);
  }
  u16(v) {
    const b = Buffer.allocUnsafe(2);
    b.writeUInt16BE(v);
    return this._push(b);
  }
  i32(v) {
    const b = Buffer.allocUnsafe(4);
    b.writeInt32BE(v);
    return this._push(b);
  }
  u32(v) {
    const b = Buffer.allocUnsafe(4);
    b.writeUInt32BE(v);
    return this._push(b);
  }
  i64(v) {
    const b = Buffer.allocUnsafe(8);
    let n;
    if (typeof v === 'bigint') n = v;
    else if (typeof v === 'number' && Number.isInteger(v)) n = BigInt(v);
    else { n = 0n; }
    b.writeBigInt64BE(n);
    return this._push(b);
  }
  f64(v) {
    const b = Buffer.allocUnsafe(8);
    b.writeDoubleBE(v);
    return this._push(b);
  }
  boolean(v) { return this.u8(v ? 1 : 0); }
  string(v) {
    if (v === null || v === undefined) return this.i16(-1);
    const s = String(v);
    if (s.length > MAX_U16) throw err(E.INVALID_REQUEST, 'string too long');
    const b = Buffer.from(s, 'utf8');
    if (b.length > MAX_U16) throw err(E.INVALID_REQUEST, 'string too long');
    this.u16(b.length);
    return this._push(b);
  }
  bytes(v, maxAllowed) {
    if (v === null || v === undefined) return this.i32(-1);
    if (!Buffer.isBuffer(v)) throw err(E.INVALID_REQUEST, 'bytes field requires Buffer');
    if (maxAllowed !== undefined && v.length > maxAllowed) throw err(E.MESSAGE_TOO_LARGE, 'bytes field exceeds ' + maxAllowed);
    this.i32(v.length);
    return this._push(v);
  }
  raw(buf) {
    if (buf && buf.length) this._push(buf);
    return this;
  }
  toBuffer() {
    return this.chunks.length === 1 ? this.chunks[0] : Buffer.concat(this.chunks, this.length);
  }
}

class ByteReader {
  constructor(buf) {
    this.buf = buf;
    this.pos = 0;
  }
  remaining() { return this.buf.length - this.pos; }
  _need(n) {
    if (this.pos + n > this.buf.length) throw err(E.PROTOCOL_ERROR, 'truncated request payload');
  }
  i8() { this._need(1); return this.buf.readInt8(this.pos++); }
  u8() { this._need(1); return this.buf.readUInt8(this.pos++); }
  i16() { this._need(2); const v = this.buf.readInt16BE(this.pos); this.pos += 2; return v; }
  u16() { this._need(2); const v = this.buf.readUInt16BE(this.pos); this.pos += 2; return v; }
  i32() { this._need(4); const v = this.buf.readInt32BE(this.pos); this.pos += 4; return v; }
  u32() { this._need(4); const v = this.buf.readUInt32BE(this.pos); this.pos += 4; return v; }
  i64() {
    this._need(8);
    const v = this.buf.readBigInt64BE(this.pos);
    this.pos += 8;
    const n = Number(v);
    if (!Number.isSafeInteger(n)) throw err(E.PROTOCOL_ERROR, 'int64 out of range');
    return n;
  }
  f64() { this._need(8); const v = this.buf.readDoubleBE(this.pos); this.pos += 8; return v; }
  boolean() { return this.u8() !== 0; }
  string() {
    const len = this.i16();
    if (len < 0) return null;
    this._need(len);
    const s = this.buf.toString('utf8', this.pos, this.pos + len);
    this.pos += len;
    return s;
  }
  bytes(maxAllowed) {
    const len = this.i32();
    if (len < 0) return null;
    if (len > this.remaining()) throw err(E.PROTOCOL_ERROR, 'declared bytes length exceeds frame');
    if (maxAllowed !== undefined && len > maxAllowed) throw err(E.MESSAGE_TOO_LARGE, 'bytes field exceeds ' + maxAllowed);
    const b = this.buf.subarray(this.pos, this.pos + len);
    this.pos += len;
    return b;
  }
  rest() {
    const b = this.buf.subarray(this.pos);
    this.pos = this.buf.length;
    return b;
  }
}

function encodeFrame(apiKey, apiVersion, correlationId, bodyBuffer) {
  const header = Buffer.alloc(12);
  header.writeUInt32BE(4 + 2 + 2 + 4 + bodyBuffer.length, 0);
  header.writeUInt16BE(apiKey, 4);
  header.writeInt16BE(apiVersion, 6);
  header.writeInt32BE(correlationId, 8);
  return Buffer.concat([header, bodyBuffer], header.length + bodyBuffer.length);
}

class FrameDecoder {
  constructor(maxFrameBytes, onFrame, onError) {
    this.maxFrameBytes = maxFrameBytes;
    this.onFrame = onFrame;
    this.onError = onError;
    this.buf = Buffer.alloc(0);
    this.closed = false;
  }
  feed(chunk) {
    if (this.closed) return;
    this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
    while (true) {
      if (this.buf.length < 12) return;
      const size = this.buf.readUInt32BE(0);
      if (size < 12 || size > this.maxFrameBytes) {
        this.closed = true;
        this.onError(err(E.PROTOCOL_ERROR, 'frame size ' + size + ' out of bounds'));
        return;
      }
      if (this.buf.length < size) return;
      const apiKey = this.buf.readUInt16BE(4);
      const apiVersion = this.buf.readInt16BE(6);
      const correlationId = this.buf.readInt32BE(8);
      const body = this.buf.subarray(12, size);
      this.buf = this.buf.subarray(size);
      try {
        this.onFrame({ apiKey, apiVersion, correlationId, body });
      } catch (e) {
        this.closed = true;
        this.onError(e);
        return;
      }
    }
  }
}

class RateLimiter {
  constructor(ratePerSecond, burst) {
    this.rate = Math.max(1, ratePerSecond || 1);
    this.capacity = Math.max(1, burst || ratePerSecond || 1);
    this.tokens = this.capacity;
    this.lastRefill = nowMs();
  }
  tryRemove(n) {
    const now = nowMs();
    const elapsed = (now - this.lastRefill) / 1000;
    if (elapsed > 0) {
      this.tokens = Math.min(this.capacity, this.tokens + elapsed * this.rate);
      this.lastRefill = now;
    }
    if (this.tokens >= n) {
      this.tokens -= n;
      return true;
    }
    return false;
  }
  retryAfterMs(n) {
    const deficit = (n || 1) - this.tokens;
    return Math.max(10, Math.ceil(deficit / this.rate * 1000));
  }
}

const DEFAULT_LATENCY_BUCKETS = [0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

class MetricsRegistry {
  constructor(prefix) {
    this.prefix = prefix || 'jaf_visto';
    this.collectors = new Map();
  }
  _key(name, labels) {
    return labels && labels.length ? name + '#' + labels.join(',') : name;
  }
  _get(name, labels) {
    const key = this._key(name, labels);
    let c = this.collectors.get(key);
    if (!c) {
      c = { name, labels: labels || [], kind: null, help: '', values: new Map(), buckets: null, sum: 0, count: 0, fn: null };
      this.collectors.set(key, c);
    }
    return c;
  }
  counter(name, help, labels) {
    const c = this._get(name, labels);
    c.kind = 'counter';
    c.help = help;
    return (labelValues, inc) => {
      let k = '';
      let delta = inc === undefined ? 1 : inc;
      if (c.labels.length > 0) {
        const lv = Array.isArray(labelValues) ? labelValues : (labelValues === undefined || labelValues === null ? [] : [labelValues]);
        k = lv.join(',');
      } else if (typeof labelValues === 'number' && inc === undefined) {
        delta = labelValues;
      }
      const cur = c.values.get(k) || 0;
      c.values.set(k, cur + delta);
    };
  }
  gauge(name, help, labels, collectFn) {
    const c = this._get(name, labels);
    c.kind = 'gauge';
    c.help = help;
    if (typeof collectFn === 'function') c.fn = collectFn;
    return (labelValues, value) => {
      if (typeof labelValues === 'function') {
        c.fn = labelValues;
        return;
      }
      const lv = Array.isArray(labelValues) ? labelValues : (labelValues === undefined || labelValues === null ? [] : [labelValues]);
      c.values.set(lv.join(','), value);
    };
  }
  histogram(name, help, buckets, labels) {
    const c = this._get(name, labels);
    c.kind = 'histogram';
    c.help = help;
    c.buckets = buckets || DEFAULT_LATENCY_BUCKETS;
    return (labelValues, value) => {
      const lv = Array.isArray(labelValues) ? labelValues : (labelValues === undefined || labelValues === null ? [] : [labelValues]);
      const k = lv.join(',');
      let cell = c.values.get(k);
      if (!cell) {
        cell = { counts: new Array(c.buckets.length + 1).fill(0), sum: 0, count: 0 };
        c.values.set(k, cell);
      }
      let placed = false;
      for (let i = 0; i < c.buckets.length; i++) {
        if (value <= c.buckets[i]) { cell.counts[i]++; placed = true; break; }
      }
      if (!placed) cell.counts[c.buckets.length]++;
      cell.sum += value;
      cell.count++;
    };
  }
  render() {
    const lines = [];
    const sortedNames = [...this.collectors.values()].sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : (a.labels.join(',') < b.labels.join(',') ? -1 : 1));
    for (const c of sortedNames) {
      const metricName = this.prefix + '_' + c.name;
      if (c.kind === 'gauge' && c.fn) {
        const v = c.fn();
        if (v !== null && v !== undefined && !Number.isNaN(v)) {
          lines.push('# TYPE ' + metricName + ' gauge');
          lines.push('# HELP ' + metricName + ' ' + c.help);
          lines.push(metricName + ' ' + v);
        }
        continue;
      }
      if (c.values.size === 0 && (c.kind === 'counter' || c.kind === 'gauge')) {
        lines.push('# TYPE ' + metricName + ' ' + c.kind);
        lines.push('# HELP ' + metricName + ' ' + c.help);
        lines.push(metricName + ' 0');
        continue;
      }
      for (const [k, v] of c.values) {
        const labelValues = k === '' ? [] : k.split(',');
        const labelStr = c.labels.map((l, i) => l + '="' + String(labelValues[i] === undefined ? '' : labelValues[i]).replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"').join(',');
        const withLabels = labelStr ? '{' + labelStr + '}' : '';
        if (c.kind === 'counter') {
          lines.push('# TYPE ' + metricName + ' counter');
          lines.push('# HELP ' + metricName + ' ' + c.help);
          lines.push(metricName + withLabels + ' ' + v);
        } else if (c.kind === 'gauge') {
          lines.push('# TYPE ' + metricName + ' gauge');
          lines.push('# HELP ' + metricName + ' ' + c.help);
          lines.push(metricName + withLabels + ' ' + v);
        } else if (c.kind === 'histogram') {
          lines.push('# TYPE ' + metricName + ' histogram');
          lines.push('# HELP ' + metricName + ' ' + c.help);
          let cumulative = 0;
          for (let i = 0; i < c.buckets.length; i++) {
            cumulative += v.counts[i];
            const le = c.buckets[i];
            lines.push(metricName + '_bucket' + (labelStr ? '{' + labelStr + ',' : '{') + 'le="' + le + '"} ' + cumulative);
          }
          cumulative += v.counts[c.buckets.length];
          lines.push(metricName + '_bucket' + (labelStr ? '{' + labelStr + ',' : '{') + 'le="+Inf"} ' + cumulative);
          lines.push(metricName + '_sum' + withLabels + ' ' + v.sum);
          lines.push(metricName + '_count' + withLabels + ' ' + v.count);
        }
      }
    }
    return lines.join('\n') + '\n';
  }
}

const BATCH_HEADER_SIZE = 4 + 4 + 1 + 1 + 8 + 8 + 4 + 4 + 4;

function parseBatchHeader(buf, pos) {
  if (pos + BATCH_HEADER_SIZE > buf.length) return null;
  const totalLen = buf.readInt32BE(pos);
  if (totalLen < BATCH_HEADER_SIZE - 4) return null;
  const end = pos + 4 + totalLen;
  const crc = buf.readUInt32BE(pos + 4);
  const magic = buf.readUInt8(pos + 8);
  const attrs = buf.readUInt8(pos + 9);
  const baseTimestamp = Number(buf.readBigInt64BE(pos + 10));
  const pid = Number(buf.readBigInt64BE(pos + 18));
  const epoch = buf.readInt32BE(pos + 26);
  const baseSeq = buf.readInt32BE(pos + 30);
  const recordCount = buf.readInt32BE(pos + 34);
  return { totalLen, crc, magic, attrs, baseTimestamp, pid, epoch, baseSeq, recordCount, recordsPos: pos + 38, endPos: end };
}

function verifyBatchCrc(buf, pos, header) {
  const actual = crc32c(buf, pos + 8, pos + 4 + header.totalLen);
  return actual === header.crc;
}

function parseBatchRecords(buf, header, options) {
  const opts = options || {};
  let pos = header.recordsPos;
  const records = [];
  let lastTimestamp = header.baseTimestamp;
  let minTimestamp = header.baseTimestamp;
  for (let i = 0; i < header.recordCount; i++) {
    if (pos + 12 > header.endPos) throw err(E.CORRUPT_MESSAGE, 'record batch truncated');
    const offsetDelta = buf.readInt32BE(pos);
    const timestampDelta = buf.readInt32BE(pos + 4);
    const keyLen = buf.readInt32BE(pos + 8);
    pos += 12;
    if (keyLen < -1 || keyLen > header.endPos - pos) throw err(E.CORRUPT_MESSAGE, 'bad key length');
    let key = null;
    if (keyLen >= 0) {
      key = { start: pos, length: keyLen };
      pos += keyLen;
    }
    if (pos + 4 > header.endPos) throw err(E.CORRUPT_MESSAGE, 'record batch truncated');
    const valueLen = buf.readInt32BE(pos);
    pos += 4;
    if (valueLen < -1 || valueLen > header.endPos - pos) throw err(E.CORRUPT_MESSAGE, 'bad value length');
    let value = null;
    if (valueLen >= 0) {
      value = { start: pos, length: valueLen };
      pos += valueLen;
    }
    if (opts.maxMessageBytes !== undefined && valueLen > opts.maxMessageBytes) {
      throw err(E.MESSAGE_TOO_LARGE, 'record value of ' + valueLen + ' bytes exceeds limit');
    }
    if (pos + 4 > header.endPos) throw err(E.CORRUPT_MESSAGE, 'record batch truncated');
    const headerCount = buf.readInt32BE(pos);
    pos += 4;
    if (headerCount < 0 || headerCount > 1000) throw err(E.CORRUPT_MESSAGE, 'bad header count');
    const headers = [];
    for (let h = 0; h < headerCount; h++) {
      if (pos + 4 > header.endPos) throw err(E.CORRUPT_MESSAGE, 'record batch truncated');
      const hKeyLen = buf.readInt32BE(pos);
      pos += 4;
      if (hKeyLen < 0 || hKeyLen > header.endPos - pos) throw err(E.CORRUPT_MESSAGE, 'bad header key length');
      const hKey = buf.toString('utf8', pos, pos + hKeyLen);
      pos += hKeyLen;
      if (pos + 4 > header.endPos) throw err(E.CORRUPT_MESSAGE, 'record batch truncated');
      const hValLen = buf.readInt32BE(pos);
      pos += 4;
      if (hValLen < -1 || hValLen > header.endPos - pos) throw err(E.CORRUPT_MESSAGE, 'bad header value length');
      let hVal = null;
      if (hValLen >= 0) {
        hVal = buf.subarray(pos, pos + hValLen);
        pos += hValLen;
      }
      headers.push({ key: hKey, value: hVal });
    }
    const ts = header.baseTimestamp + timestampDelta;
    if (ts > lastTimestamp) lastTimestamp = ts;
    if (ts < minTimestamp) minTimestamp = ts;
    records.push({ offsetDelta, timestamp: ts, key, value, headers });
  }
  if (pos !== header.endPos) throw err(E.CORRUPT_MESSAGE, 'record batch has trailing bytes');
  return { records, lastTimestamp, minTimestamp };
}

function decodeControlRecord(header, buf) {
  if (header.recordCount !== 1) return null;
  const parsed = parseBatchRecords(buf, header, {});
  const rec = parsed.records[0];
  if (!rec.value || rec.value.length < 10) return null;
  const vStart = rec.value.start;
  const version = buf.readUInt8(vStart);
  const type = buf.readUInt8(vStart + 1);
  const pid = Number(buf.readBigInt64BE(vStart + 2));
  return { version, type, pid, end: type === 1 ? 'commit' : 'abort' };
}

function buildRecordBatch(spec) {
  const baseTimestamp = spec.baseTimestamp === undefined ? nowMs() : spec.baseTimestamp;
  const records = spec.records || [];
  const body = new ByteWriter();
  body.u8(RECORD_BATCH_MAGIC);
  body.u8(spec.attrs || 0);
  body.i64(baseTimestamp);
  body.i64(spec.pid === undefined || spec.pid === null ? -1 : spec.pid);
  body.i32(spec.epoch === undefined || spec.epoch === null ? -1 : spec.epoch);
  body.i32(spec.baseSeq === undefined || spec.baseSeq === null ? -1 : spec.baseSeq);
  body.i32(records.length);
  for (let i = 0; i < records.length; i++) {
    const r = records[i];
    const ts = r.timestamp === undefined ? baseTimestamp : r.timestamp;
    body.i32(r.offsetDelta === undefined ? i : r.offsetDelta);
    body.i32(ts - baseTimestamp);
    const key = toKeyBuffer(r.key);
    if (key === null) body.i32(-1);
    else { body.i32(key.length); body.raw(key); }
    const value = toValueBuffer(r.value);
    if (value === null) body.i32(-1);
    else { body.i32(value.length); body.raw(value); }
    const headers = r.headers || [];
    body.i32(headers.length);
    for (const h of headers) {
      const hk = Buffer.from(String(h.key), 'utf8');
      body.i32(hk.length);
      body.raw(hk);
      if (h.value === null || h.value === undefined) body.i32(-1);
      else {
        const hv = toValueBuffer(h.value);
        body.i32(hv.length);
        body.raw(hv);
      }
    }
  }
  const bodyBuf = body.toBuffer();
  const out = Buffer.alloc(4 + 4 + bodyBuf.length);
  out.writeInt32BE(4 + bodyBuf.length, 0);
  out.writeUInt32BE(crc32c(bodyBuf, 0, bodyBuf.length), 4);
  bodyBuf.copy(out, 8);
  return out;
}

class VistoConnection {
  constructor(options) {
    this.host = options.host;
    this.port = options.port;
    this.clientId = options.clientId || 'jaf-client-' + randomToken(4);
    this.auth = options.auth || null;
    this.tls = options.tls || null;
    this.timeoutMs = options.timeoutMs || 30000;
    this.socket = null;
    this.decoder = null;
    this.pending = new Map();
    this.nextCorrelation = 1;
    this.closed = false;
    this.brokerId = null;
    this.clusterId = null;
    this.serverVersion = null;
    this.onClose = null;
  }

  connect() {
    return new Promise((resolve, reject) => {
      if (this.closed) {
        reject(err(E.NETWORK_ERROR, 'connection closed'));
        return;
      }
      const socket = this.tls && this.tls.enabled
        ? tls.connect({ host: this.host, port: this.port, rejectUnauthorized: false, ca: this.tls.ca ? [this.tls.ca] : undefined })
        : net.connect({ host: this.host, port: this.port });
      const failTimer = setTimeout(() => {
        socket.destroy();
        reject(err(E.NETWORK_ERROR, 'connect timeout to ' + this.host + ':' + this.port));
      }, 10000);
      socket.once('error', e => {
        clearTimeout(failTimer);
        reject(err(E.NETWORK_ERROR, 'connect failed: ' + e.message));
      });
      socket.once('connect', () => {
        clearTimeout(failTimer);
        this.socket = socket;
        socket.setNoDelay(true);
        this.decoder = new FrameDecoder(512 * 1024 * 1024,
          frame => this._onFrame(frame),
          e => this._fail(e));
        socket.on('data', chunk => this.decoder.feed(chunk));
        socket.on('error', () => this._fail(err(E.NETWORK_ERROR, 'socket error')));
        socket.on('close', () => this._fail(err(E.NETWORK_ERROR, 'connection closed')));
        this._handshake().then(resolve).catch(e => {
          this.close();
          reject(e);
        });
      });
    });
  }

  async _handshake() {
    const response = await this.request(API.HANDSHAKE, w => {
      w.i16(PROTOCOL_VERSION);
      w.string(this.clientId);
      if (this.auth) {
        w.i8(1).string(this.auth.username).string(this.auth.password);
      } else {
        w.i8(0);
      }
    }, r => {
      return { brokerId: r.i32(), clusterId: r.string(), version: r.string() };
    }, this.timeoutMs);
    this.brokerId = response.brokerId;
    this.clusterId = response.clusterId;
    this.serverVersion = response.version;
    return response;
  }

  _fail(e) {
    if (this.closed) return;
    this.closed = true;
    for (const entry of this.pending.values()) {
      clearTimeout(entry.timer);
      entry.reject(e);
    }
    this.pending.clear();
    if (this.socket) { try { this.socket.destroy(); } catch (e2) { } }
    if (this.onClose) this.onClose();
  }

  close() {
    this._fail(err(E.NETWORK_ERROR, 'client closed connection'));
  }

  _onFrame(frame) {
    const entry = this.pending.get(frame.correlationId);
    if (!entry) return;
    this.pending.delete(frame.correlationId);
    clearTimeout(entry.timer);
    if (frame.body.length < 2) {
      entry.reject(err(E.PROTOCOL_ERROR, 'empty response body for api ' + (API_NAMES[frame.apiKey] || frame.apiKey)));
      return;
    }
    const reader = new ByteReader(frame.body);
    const code = reader.i16();
    if (code !== E.NONE) {
      const message = reader.string();
      entry.reject(err(code, message || 'request failed'));
      return;
    }
    try {
      entry.resolve(entry.parse ? entry.parse(reader) : { ok: true });
    } catch (e) {
      entry.reject(err(e.code === undefined ? E.PROTOCOL_ERROR : e.code, 'decode failed for api ' + (API_NAMES[frame.apiKey] || frame.apiKey) + ': ' + e.message));
    }
  }

  request(apiKey, buildBody, parse, timeoutMs) {
    if (this.closed) {
      return Promise.reject(err(E.NETWORK_ERROR, 'connection is closed'));
    }
    const timeout = timeoutMs || this.timeoutMs;
    return new Promise((resolve, reject) => {
      const corr = this.nextCorrelation++;
      const body = new ByteWriter();
      buildBody(body);
      const effectiveTimeout = apiKey === API.HANDSHAKE ? Math.min(timeout, 6000) : timeout;
      const entry = {
        parse,
        resolve,
        reject,
        timer: setTimeout(() => {
          this.pending.delete(corr);
          const error = err(E.REQUEST_TIMEOUT, 'request timeout for api ' + (API_NAMES[apiKey] || apiKey));
          this._fail(error);
          reject(error);
        }, effectiveTimeout)
      };
      this.pending.set(corr, entry);
      try {
        this.socket.write(encodeFrame(apiKey, PROTOCOL_VERSION, corr, body.toBuffer()));
      } catch (e) {
        this.pending.delete(corr);
        clearTimeout(entry.timer);
        reject(err(E.NETWORK_ERROR, 'socket write failed'));
      }
    });
  }
}

function decodeMetadataResponse(r) {
  const brokers = [];
  const brokerCount = r.i32();
  for (let i = 0; i < brokerCount; i++) {
    brokers.push({ id: r.i32(), host: r.string(), port: r.i32() });
  }
  const controllerId = r.i32();
  const topics = [];
  const topicCount = r.i32();
  for (let i = 0; i < topicCount; i++) {
    const terror = r.i16();
    const tmessage = r.string();
    const name = r.string();
    const partitions = [];
    const partitionCount = r.i32();
    for (let p = 0; p < partitionCount; p++) {
      const perror = r.i16();
      const pmessage = r.string();
      const replicas = [];
      const replicaCount = r.i32();
      for (let x = 0; x < replicaCount; x++) replicas.push(r.i32());
      const isr = [];
      const isrCount = r.i32();
      for (let x = 0; x < isrCount; x++) isr.push(r.i32());
      partitions.push({ error: perror, message: pmessage, replicas, isr, leader: r.i32(), leaderEpoch: r.i32() });
    }
    topics.push({ error: terror, message: tmessage, name, partitions });
  }
  return { brokers, controllerId, topics };
}

class BrokerPool {
  constructor(options) {
    this.bootstrap = options.brokers || [{ host: '127.0.0.1', port: 9092 }];
    this.clientId = options.clientId;
    this.auth = options.auth || null;
    this.tls = options.tls || null;
    this.requestTimeoutMs = options.requestTimeoutMs || 30000;
    this.connections = new Map();
    this.bootstrapConn = null;
    this.metadata = { brokers: new Map(), topics: new Map(), controllerId: -1 };
    this.metadataPromise = null;
    this.log = options.logger || null;
    this.closed = false;
  }

  async connect() {
    let lastError = null;
    for (const endpoint of this.bootstrap) {
      try {
        const conn = new VistoConnection({ ...endpoint, clientId: this.clientId, auth: this.auth, tls: this.tls, timeoutMs: this.requestTimeoutMs });
        await conn.connect();
        this.bootstrapConn = conn;
        await this.refreshMetadata();
        return;
      } catch (e) {
        lastError = e;
      }
    }
    if (lastError && lastError instanceof VistoError && lastError.code !== E.NETWORK_ERROR && lastError.code !== E.REQUEST_TIMEOUT) {
      throw lastError;
    }
    throw err(E.NETWORK_ERROR, 'cannot connect to any bootstrap broker: ' + (lastError ? lastError.message : 'no brokers configured'));
  }

  close() {
    this.closed = true;
    for (const conn of this.connections.values()) conn.close();
    this.connections.clear();
    if (this.bootstrapConn) this.bootstrapConn.close();
  }

  async _pickConn() {
    await this._ensureBootstrap();
    return this.bootstrapConn;
  }

  async _ensureBootstrap() {
    if (this.bootstrapConn && !this.bootstrapConn.closed) return;
    await this.bootstrapRequest(API.METADATA, w => { w.i32(0); }, null, 10000).catch(() => { });
  }

  async bootstrapRequest(apiKey, buildBody, parse, timeoutMs) {
    try {
      return await this._bootstrapRequestOnce(apiKey, buildBody, parse, timeoutMs);
    } catch (e) {
      if (e.code === E.NETWORK_ERROR || e.code === E.REQUEST_TIMEOUT) {
        if (this.bootstrapConn && this.bootstrapConn.closed) this.bootstrapConn = null;
        return await this._bootstrapRequestOnce(apiKey, buildBody, parse, timeoutMs);
      }
      throw e;
    }
  }

  async _bootstrapRequestOnce(apiKey, buildBody, parse, timeoutMs) {
    if (!this.bootstrapConn || this.bootstrapConn.closed) {
      for (const broker of [...this.metadata.brokers.values()]) {
        if (this.connections.has(broker.id) && !this.connections.get(broker.id).closed) {
          this.bootstrapConn = this.connections.get(broker.id);
          break;
        }
        try {
          this.bootstrapConn = await this.getConnection(broker.id);
          break;
        } catch (e) { }
      }
    }
    if (!this.bootstrapConn || this.bootstrapConn.closed) {
      throw err(E.NETWORK_ERROR, 'no available broker connection');
    }
    return this.bootstrapConn.request(apiKey, buildBody, parse, timeoutMs);
  }

  async refreshMetadata(topics) {
    if (this.metadataPromise) return this.metadataPromise;
    const run = async () => {
      const response = await this.bootstrapRequest(API.METADATA, w => {
        const list = topics || [];
        w.i32(list.length);
        for (const t of list) w.string(t);
      }, decodeMetadataResponse, this.requestTimeoutMs);
      this.metadata.brokers = new Map(response.brokers.map(b => [b.id, b]));
      this.metadata.controllerId = response.controllerId;
      const topicMap = new Map();
      for (const t of response.topics) {
        if (t.error === E.NONE) topicMap.set(t.name, t);
      }
      this.metadata.topics = topicMap;
      return this.metadata;
    };
    this.metadataPromise = run().finally(() => {
      this.metadataPromise = null;
    });
    return this.metadataPromise;
  }

  async getConnection(brokerId) {
    if (brokerId == null || brokerId < 0) throw err(E.LEADER_NOT_AVAILABLE, 'no broker for request, refresh metadata');
    let conn = this.connections.get(brokerId);
    if (conn && !conn.closed) return conn;
    const broker = this.metadata.brokers.get(brokerId);
    if (!broker) {
      await this.refreshMetadata();
      const b = this.metadata.brokers.get(brokerId);
      if (!b) throw err(E.LEADER_NOT_AVAILABLE, 'broker ' + brokerId + ' not present in metadata');
      return this.getConnection(brokerId);
    }
    conn = new VistoConnection({ host: broker.host, port: broker.port, clientId: this.clientId, auth: this.auth, tls: this.tls, timeoutMs: this.requestTimeoutMs });
    conn.onClose = () => this.connections.delete(brokerId);
    await conn.connect();
    this.connections.set(brokerId, conn);
    return conn;
  }

  async findCoordinator(type, key) {
    const response = await this.bootstrapRequest(API.FIND_COORDINATOR, w => {
      w.i8(type).string(key);
    }, r => ({ brokerId: r.i32(), host: r.string(), port: r.i32() }), this.requestTimeoutMs);
    if (!this.metadata.brokers.has(response.brokerId)) {
      this.metadata.brokers.set(response.brokerId, { id: response.brokerId, host: response.host, port: response.port });
    }
    return response;
  }

  leaderFor(topicName, partition) {
    const topic = this.metadata.topics.get(topicName);
    if (!topic || partition >= topic.partitions.length) return null;
    return topic.partitions[partition].leader;
  }

  topicNames() {
    return [...this.metadata.topics.keys()];
  }
}

function rangeAssignStrategy(subscriptionTopics, memberMetadata) {
  const assignments = new Map(memberMetadata.map(m => [m.memberId, []]));
  const topics = new Set();
  for (const m of memberMetadata) for (const t of m.subscription) topics.add(t);
  const sortedMembers = memberMetadata.slice().sort((a, b) => a.memberId < b.memberId ? -1 : 1);
  for (const topic of topics) {
    const subscribed = sortedMembers.filter(m => m.subscription.includes(topic));
    if (!subscribed.length) continue;
    const topicMeta = subscriptionTopics[topic] || { partitions: [] };
    const partitionCount = topicMeta.partitions ? topicMeta.partitions.length : 0;
    const chunk = Math.ceil(partitionCount / subscribed.length);
    subscribed.forEach((m, i) => {
      const start = i * chunk;
      const end = Math.min(partitionCount, start + chunk);
      const current = assignments.get(m.memberId) || [];
      for (let p = start; p < end; p++) current.push({ topic, partition: p });
      assignments.set(m.memberId, current);
    });
  }
  return assignments;
}

function roundRobinAssignStrategy(subscriptionTopics, memberMetadata) {
  const assignments = new Map(memberMetadata.map(m => [m.memberId, []]));
  const sortedMembers = memberMetadata.slice().sort((a, b) => a.memberId < b.memberId ? -1 : 1);
  const allTopicPartitions = [];
  const topicNames = Object.keys(subscriptionTopics).sort();
  for (const topic of topicNames) {
    const count = subscriptionTopics[topic].partitions ? subscriptionTopics[topic].partitions.length : 0;
    for (let p = 0; p < count; p++) allTopicPartitions.push({ topic, partition: p });
  }
  let memberIdx = 0;
  for (const tp of allTopicPartitions) {
    let attempts = 0;
    while (attempts < sortedMembers.length) {
      const member = sortedMembers[memberIdx % sortedMembers.length];
      memberIdx++;
      attempts++;
      if (member.subscription.includes(tp.topic)) {
        const current = assignments.get(member.memberId) || [];
        current.push(tp);
        assignments.set(member.memberId, current);
        break;
      }
    }
  }
  return assignments;
}

class Producer {
  constructor(options) {
    const opts = options || {};
    this.options = opts;
    this.acks = opts.acks === undefined ? 'all' : String(opts.acks);
    this.compression = opts.compression || 'none';
    this.lingerMs = opts.lingerMs === undefined ? 5 : opts.lingerMs;
    this.retries = opts.retries === undefined ? 10 : opts.retries;
    this.retryBackoffMs = opts.retryBackoffMs === undefined ? 200 : opts.retryBackoffMs;
    this.requestTimeoutMs = opts.requestTimeoutMs || 30000;
    this.idempotence = opts.idempotence === undefined ? true : !!opts.idempotence;
    this.transactionalId = opts.transactionalId || null;
    this.transactionTimeoutMs = opts.transactionTimeoutMs || 60000;
    this.maxMessageBytes = opts.maxMessageBytes || 1048576;
    this.pool = new BrokerPool({ ...opts, requestTimeoutMs: this.requestTimeoutMs });
    this.pid = -1;
    this.producerEpoch = -1;
    this.txnState = 'idle';
    this.txnPartitions = new Set();
    this.queues = new Map();
    this.roundRobinCounter = 0;
    this.connected = false;
    this.txnConn = null;
    this.coordinatorConn = null;
  }

  async connect() {
    if (this.connected) return;
    await this.pool.connect();
    if (this.idempotence) {
      if (this.transactionalId) {
        const coordinator = await this.pool.findCoordinator(1, this.transactionalId);
        this.coordinatorConn = await this.pool.getConnection(coordinator.brokerId);
        const result = await this.coordinatorConn.request(API.INIT_PRODUCER_ID, w => {
          w.string(this.transactionalId).i32(this.transactionTimeoutMs);
        }, r => ({ pid: r.i64(), epoch: r.i32() }), this.requestTimeoutMs);
        this.pid = result.pid;
        this.producerEpoch = result.epoch;
      } else {
        const result = await this.pool.bootstrapRequest(API.INIT_PRODUCER_ID, w => {
          w.string(null).i32(this.transactionTimeoutMs);
        }, r => ({ pid: r.i64(), epoch: r.i32() }), this.requestTimeoutMs);
        this.pid = result.pid;
        this.producerEpoch = result.epoch;
      }
      this._seq = new Map();
    }
    this.connected = true;
  }

  async begin() {
    if (!this.transactionalId) throw err(E.INVALID_REQUEST, 'transactionalId is required for transactions');
    if (this.txnState === 'inTxn') throw err(E.INVALID_TRANSACTION_STATE, 'transaction already started');
    await this.connect();
    this.txnState = 'inTxn';
    this.txnPartitions = new Set();
  }

  async send(topic, messages) {
    if (!this.connected) await this.connect();
    if (this.txnState === 'committing' || this.txnState === 'aborting') {
      throw err(E.INVALID_TRANSACTION_STATE, 'transaction is completing');
    }
    const list = Array.isArray(messages) ? messages : [messages];
    if (!list.length) return [];
    if (!this.pool.metadata.topics.has(topic)) {
      await this.pool.refreshMetadata([topic]);
      if (!this.pool.metadata.topics.has(topic)) {
        throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic ' + topic);
      }
    }
    const partitionCount = this.pool.metadata.topics.get(topic).partitions.length;
    const grouped = new Map();
    list.forEach((message, index) => {
      let partition = message.partition;
      if (partition === undefined || partition === null) {
        const keyBuf = toKeyBuffer(message.key);
        partition = keyBuf ? partitionForKey(keyBuf, partitionCount) : (this.roundRobinCounter++ % partitionCount);
      }
      if (!Number.isInteger(partition) || partition < 0 || partition >= partitionCount) {
        throw err(E.INVALID_REQUEST, 'partition ' + partition + ' out of range');
      }
      const value = message.value === undefined ? null : message.value;
      const valueBuf = toValueBuffer(value);
      if (valueBuf && valueBuf.length > this.maxMessageBytes) {
        throw err(E.MESSAGE_TOO_LARGE, 'message of ' + valueBuf.length + ' bytes exceeds limit');
      }
      if (!grouped.has(partition)) grouped.set(partition, []);
      grouped.get(partition).push({ message, index });
    });
    const results = new Array(list.length);
    const promises = [];
    for (const [partition, entries] of grouped) {
      promises.push(this._enqueue(topic, partition, entries, results));
    }
    await Promise.all(promises);
    return results;
  }

  _enqueue(topic, partition, entries, results) {
    const key = topic + ':' + partition;
    let queue = this.queues.get(key);
    if (!queue) {
      queue = { entries: [], waiters: [], inflight: false, timer: null };
      this.queues.set(key, queue);
    }
    const promise = new Promise((resolve, reject) => {
      queue.waiters.push({ count: entries.length, resolve, reject });
    });
    queue.entries.push(...entries);
    if (this.lingerMs <= 0) {
      this._flushPartition(topic, partition, queue).catch(() => { });
    } else if (!queue.timer && !queue.inflight) {
      queue.timer = setTimeout(() => {
        queue.timer = null;
        this._flushPartition(topic, partition, queue).catch(() => { });
      }, this.lingerMs);
    }
    return promise.then(offsets => {
      entries.forEach((entry, i) => {
        results[entry.index] = { topic, partition, offset: offsets[i] };
      });
    });
  }

  async _flushPartition(topic, partition, queue) {
    if (queue.inflight || !queue.entries.length) return;
    queue.inflight = true;
    const entries = queue.entries.splice(0, queue.entries.length);
    const waiters = queue.waiters.splice(0, queue.waiters.length);
    try {
      const offsets = await this._produceBatch(topic, partition, entries);
      let idx = 0;
      for (const waiter of waiters) {
        waiter.resolve(offsets.slice(idx, idx + waiter.count));
        idx += waiter.count;
      }
    } catch (e) {
      for (const waiter of waiters) waiter.reject(e);
    } finally {
      queue.inflight = false;
      if (queue.entries.length) {
        this._flushPartition(topic, partition, queue).catch(() => { });
      }
    }
  }

  async _produceBatch(topic, partition, entries) {
    const key = topic + ':' + partition;
    let attempt = 0;
    let reinitialized = false;
    while (true) {
      attempt++;
      if (attempt > this.retries + 1) {
        throw err(E.REQUEST_TIMEOUT, 'produce retries exhausted for ' + key);
      }
      const baseSeq = this.idempotence ? (this._nextSeq(key)) : -1;
      const records = entries.map((e, i) => ({
        key: e.message.key === undefined ? null : e.message.key,
        value: e.message.value === undefined ? null : e.message.value,
        timestamp: e.message.timestamp === undefined ? nowMs() : e.message.timestamp,
        headers: e.message.headers || [],
        offsetDelta: i
      }));
      let attrs = 0;
      if (this.txnState === 'inTxn') attrs |= ATTR_TRANSACTIONAL;
      const batchBuffer = buildRecordBatch({
        attrs,
        pid: this.pid,
        epoch: this.producerEpoch,
        baseSeq,
        baseTimestamp: records.length ? records[0].timestamp : nowMs(),
        records
      });
      const payload = batchBuffer;
      if (this.txnState === 'inTxn') {
        const tpKey = key;
        if (!this.txnPartitions.has(tpKey)) {
          await this.coordinatorConn.request(API.ADD_PARTITIONS_TO_TXN, w => {
            w.string(this.transactionalId).i64(this.pid).i32(this.producerEpoch).i32(1).string(topic).i32(partition);
          }, null, this.requestTimeoutMs);
          this.txnPartitions.add(tpKey);
        }
      }
      const leaderId = this.pool.leaderFor(topic, partition);
      try {
        const conn = await this.pool.getConnection(leaderId);
        const response = await conn.request(API.PRODUCE, w => {
          w.i16(this.acks === 'all' ? -1 : parseInt(this.acks, 10));
          w.i32(this.requestTimeoutMs);
          w.i64(this.pid);
          w.i32(this.producerEpoch);
          w.u8(this.txnState === 'inTxn' ? 1 : 0);
          w.i32(1);
          w.string(topic);
          w.i32(1);
          w.i32(partition);
          w.i32(baseSeq);
          w.i32(entries.length);
          w.bytes(payload, 512 * 1024 * 1024);
        }, r => {
          const topicCount = r.i32();
          const results = [];
          for (let i = 0; i < topicCount; i++) {
            const t = r.string();
            const partCount = r.i32();
            for (let p = 0; p < partCount; p++) {
              const part = r.i32();
              const perr = r.i16();
              const pmsg = r.string();
              const baseOffset = r.i64();
              results.push({ topic: t, partition: part, error: perr, message: pmsg, baseOffset });
            }
          }
          return results;
        }, this.requestTimeoutMs);
        const result = response[0];
        if (result.error === E.NONE) {
          if (this.idempotence) this._advanceSeq(key, entries.length);
          return entries.map((e, i) => result.baseOffset + i);
        }
        if (result.error === E.DUPLICATE_SEQUENCE) {
          if (this.idempotence) this._advanceSeq(key, entries.length);
          return entries.map((e, i) => result.baseOffset >= 0 ? result.baseOffset + i : -1);
        }
        if (result.error === E.OUT_OF_ORDER_SEQUENCE) {
          if (this.transactionalId) throw err(E.OUT_OF_ORDER_SEQUENCE, 'sequence gap detected during transaction');
          if (!reinitialized && this.idempotence) {
            reinitialized = true;
            await this._reinitPid();
            continue;
          }
          throw err(E.OUT_OF_ORDER_SEQUENCE, result.message);
        }
        if (result.error === E.INVALID_PRODUCER_EPOCH) {
          throw err(E.INVALID_PRODUCER_EPOCH, 'producer fenced: ' + result.message);
        }
        if (result.error === E.NOT_LEADER || result.error === E.UNKNOWN_TOPIC_OR_PARTITION || result.error === E.LEADER_NOT_AVAILABLE) {
          await this.pool.refreshMetadata();
          await sleep(this.retryBackoffMs);
          continue;
        }
        if (result.error === E.NOT_ENOUGH_REPLICAS || result.error === E.RATE_LIMITED || result.error === E.REQUEST_TIMEOUT) {
          if (!this.idempotence && result.error === E.REQUEST_TIMEOUT) {
            throw err(E.REQUEST_TIMEOUT, 'produce timed out (non-idempotent producer cannot retry safely)');
          }
          await this.pool.refreshMetadata().catch(() => { });
          await sleep(this.retryBackoffMs);
          continue;
        }
        throw err(result.error, result.message || 'produce failed');
      } catch (e) {
        if (e.code === E.NETWORK_ERROR || e.code === E.LEADER_NOT_AVAILABLE || e.code === E.REQUEST_TIMEOUT) {
          await this.pool.refreshMetadata().catch(() => { });
          await sleep(this.retryBackoffMs);
          continue;
        }
        throw e;
      }
    }
  }

  _nextSeq(key) {
    if (!this._seq) this._seq = new Map();
    const current = this._seq.get(key);
    return current === undefined ? 0 : current;
  }

  _advanceSeq(key, count) {
    this._seq.set(key, this._nextSeq(key) + count);
  }

  async _reinitPid() {
    const result = await this.pool.bootstrapRequest(API.INIT_PRODUCER_ID, w => {
      w.string(null).i32(this.transactionTimeoutMs);
    }, r => ({ pid: r.i64(), epoch: r.i32() }), this.requestTimeoutMs);
    this.pid = result.pid;
    this.producerEpoch = result.epoch;
    this._seq = new Map();
  }

  async sendOffsets(consumer) {
    if (this.txnState !== 'inTxn') throw err(E.INVALID_TRANSACTION_STATE, 'no active transaction');
    const positions = consumer.positionsSnapshot();
    if (!positions.length) return;
    await this.coordinatorConn.request(API.TXN_OFFSET_COMMIT, w => {
      w.string(this.transactionalId).i64(this.pid).i32(this.producerEpoch);
      w.string(consumer.groupId).i32(consumer.generation === undefined ? -1 : consumer.generation).string(consumer.memberId || '');
      w.i32(positions.length);
      for (const pos of positions) {
        w.string(pos.topic).i32(pos.partition).i64(pos.offset).string('');
      }
    }, null, this.requestTimeoutMs);
  }

  async commit() {
    await this._endTxn(true);
  }

  async abort() {
    await this._endTxn(false);
  }

  async _endTxn(commit) {
    if (this.txnState !== 'inTxn') throw err(E.INVALID_TRANSACTION_STATE, 'no active transaction');
    this.txnState = commit ? 'committing' : 'aborting';
    try {
      await this._drainQueues();
      await this.coordinatorConn.request(API.END_TXN, w => {
        w.string(this.transactionalId).i64(this.pid).i32(this.producerEpoch).u8(commit ? 1 : 0);
      }, null, Math.max(this.requestTimeoutMs, this.transactionTimeoutMs));
    } finally {
      this.txnState = 'idle';
      this.txnPartitions = new Set();
    }
  }

  async _drainQueues() {
    const deadline = nowMs() + 30000;
    while (nowMs() < deadline) {
      let pending = false;
      for (const queue of this.queues.values()) {
        if (queue.entries.length || queue.inflight) { pending = true; break; }
      }
      if (!pending) return;
      await sleep(20);
    }
    throw err(E.REQUEST_TIMEOUT, 'producer queues did not drain in time');
  }

  async flush(timeoutMs) {
    const deadline = nowMs() + (timeoutMs || 30000);
    while (nowMs() < deadline) {
      let pending = false;
      for (const queue of this.queues.values()) {
        if (queue.entries.length || queue.inflight) { pending = true; break; }
      }
      if (!pending) return;
      await sleep(10);
    }
    throw err(E.REQUEST_TIMEOUT, 'flush timed out');
  }

  async close(timeoutMs) {
    if (!this.connected) return;
    try { await this.flush(timeoutMs); } catch (e) { }
    if (this.txnState === 'inTxn') {
      try { await this.abort(); } catch (e) { }
    }
    this.pool.close();
    this.connected = false;
  }
}

class Consumer {
  constructor(options) {
    const opts = options || {};
    this.options = opts;
    this.groupId = opts.groupId || null;
    this.isolationLevel = opts.isolationLevel === 'read_committed' ? 1 : 0;
    this.autoOffsetReset = opts.autoOffsetReset || 'earliest';
    this.autoCommit = opts.autoCommit === undefined ? true : !!opts.autoCommit;
    this.autoCommitIntervalMs = opts.autoCommitIntervalMs || 5000;
    this.sessionTimeoutMs = opts.sessionTimeoutMs || 10000;
    this.rebalanceTimeoutMs = opts.rebalanceTimeoutMs || 20000;
    this.heartbeatIntervalMs = opts.heartbeatIntervalMs || 2000;
    this.maxPollRecords = opts.maxPollRecords || 500;
    this.fetchMaxBytes = opts.fetchMaxBytes || 4194304;
    this.fetchMaxWaitMs = opts.fetchMaxWaitMs === undefined ? 500 : opts.fetchMaxWaitMs;
    this.strategy = opts.strategy || 'range';
    this.pool = new BrokerPool({ ...opts });
    this.subscription = [];
    this.manualAssignment = null;
    this.memberId = null;
    this.generation = -1;
    this.leaderId = null;
    this.assignment = [];
    this.positions = new Map();
    this.paused = new Set();
    this.inflightFetches = new Set();
    this.needRejoin = true;
    this.joined = false;
    this.lastHeartbeatMs = 0;
    this.lastAutoCommitMs = 0;
    this.onPartitionsAssigned = opts.onPartitionsAssigned || null;
    this.onPartitionsRevoked = opts.onPartitionsRevoked || null;
    this.connected = false;
    this.coordinatorConn = null;
    this.recordBuffer = [];
    this.closed = false;
    this.backgroundTimer = null;
    this.backgroundBusy = false;
    this.joinInFlight = false;
  }

  async connect() {
    if (this.connected) return;
    await this.pool.connect();
    this.connected = true;
    this._startBackgroundCoordinator();
  }

  _startBackgroundCoordinator() {
    if (this.backgroundTimer || this.closed) return;
    const interval = Math.max(200, Math.min(500, Math.floor(this.heartbeatIntervalMs / 2)));
    this.backgroundTimer = setInterval(() => {
      this._backgroundTick().catch(() => { });
    }, interval);
    this.backgroundTimer.unref && this.backgroundTimer.unref();
  }

  async _backgroundTick() {
    if (this.closed || !this.connected || this.backgroundBusy || !this.groupId || this.manualAssignment) return;
    if (!this.joined) return;
    this.backgroundBusy = true;
    try {
      if (this.needRejoin) {
        await this._joinGroup();
      } else if (nowMs() - this.lastHeartbeatMs >= this.heartbeatIntervalMs) {
        await this._heartbeat();
      }
    } catch (e) { }
    this.backgroundBusy = false;
  }

  async subscribe(topics) {
    if (!this.groupId) throw err(E.INVALID_REQUEST, 'groupId is required for subscribe; use assign() for manual assignment');
    await this.connect();
    this.subscription = topics.slice();
    this.needRejoin = true;
    await this.pool.refreshMetadata(topics);
  }

  async assign(assignments) {
    await this.connect();
    this.manualAssignment = assignments.map(a => ({ topic: a.topic, partition: a.partition, offset: a.offset }));
    this.joined = true;
    this.needRejoin = false;
    await this.pool.refreshMetadata(this.manualAssignment.map(a => a.topic));
    this.assignment = this.manualAssignment.map(a => ({ topic: a.topic, partition: a.partition }));
    for (const a of this.manualAssignment) {
      if (a.offset !== undefined) {
        this.positions.set(a.topic + ':' + a.partition, a.offset);
      }
    }
  }

  async _ensureCoordinator() {
    for (let attempt = 0; attempt < 5; attempt++) {
      try {
        const coordinator = await this.pool.findCoordinator(0, this.groupId);
        if (this.coordinatorConn && !this.coordinatorConn.closed && this.coordinatorConn.brokerId === coordinator.brokerId) {
          return this.coordinatorConn;
        }
        this.coordinatorConn = await this.pool.getConnection(coordinator.brokerId);
        return this.coordinatorConn;
      } catch (e) {
        if (e.code !== E.NETWORK_ERROR && e.code !== E.REQUEST_TIMEOUT) throw e;
        await sleep(1500);
      }
    }
    throw err(E.NETWORK_ERROR, 'group coordinator unreachable');
  }

  async _joinGroup() {
    let waits = 0;
    while (this.joinInFlight && waits < 600) {
      await sleep(50);
      waits++;
    }
    if (this.joinInFlight) throw err(E.REQUEST_TIMEOUT, 'concurrent join in progress');
    this.joinInFlight = true;
    try {
      return await this._joinGroupInner();
    } finally {
      this.joinInFlight = false;
    }
  }

  async _joinGroupInner() {
    const conn = await this._ensureCoordinator();
    const joinOnce = async (memberId) => {
      return await conn.request(API.JOIN_GROUP, w => {
        w.string(this.groupId).string(memberId).string(this.pool.clientId || 'consumer');
        w.i32(this.sessionTimeoutMs).i32(this.rebalanceTimeoutMs);
        w.i32(this.generation === undefined ? -1 : this.generation);
        w.string('consumer');
        w.i32(1);
        w.string(this.strategy);
        w.i32(this.subscription.length);
        for (const t of this.subscription) w.string(t);
      }, r => {
        return {
          generation: r.i32(),
          protocolName: r.string(),
          leaderId: r.string(),
          memberId: r.string(),
          isLeader: r.u8() !== 0,
          members: Array.from({ length: r.i32() }, () => ({
            memberId: r.string(),
            clientId: r.string(),
            subscription: Array.from({ length: r.i32() }, () => r.string())
          }))
        };
      }, this.rebalanceTimeoutMs + 15000);
    };
    let response;
    for (let attempt = 0; attempt < 10; attempt++) {
      try {
        response = await joinOnce(this.memberId);
        break;
      } catch (e) {
        if (e.code === E.UNKNOWN_MEMBER_ID) {
          this.memberId = null;
          continue;
        }
        if (e.code === E.REBALANCE_IN_PROGRESS || e.code === E.NOT_COORDINATOR || e.code === E.NETWORK_ERROR) {
          await sleep(300);
          continue;
        }
        throw e;
      }
    }
    if (!response) throw err(E.REQUEST_TIMEOUT, 'join group did not complete');
    this.memberId = response.memberId;
    this.generation = response.generation;
    this.leaderId = response.leaderId;
    let assignments = [];
    if (response.isLeader) {
      const subscriptionTopics = {};
      for (const topic of this.subscription) {
        subscriptionTopics[topic] = this.pool.metadata.topics.get(topic) || { partitions: [] };
      }
      const strategy = response.protocolName === 'roundrobin' ? roundRobinAssignStrategy : rangeAssignStrategy;
      const computed = strategy(subscriptionTopics, response.members);
      assignments = [...computed.entries()].map(([memberId, tpList]) => ({ memberId, assignment: tpList }));
    }
    let syncResponse = null;
    for (let attempt = 0; attempt < 10; attempt++) {
      try {
        syncResponse = await conn.request(API.SYNC_GROUP, w => {
          w.string(this.groupId).i32(this.generation).string(this.memberId);
          w.i32(assignments.length);
          for (const a of assignments) {
            w.string(a.memberId);
            w.i32(a.assignment.length);
            for (const tp of a.assignment) w.string(tp.topic).i32(tp.partition);
          }
        }, r => {
          return Array.from({ length: r.i32() }, () => ({ topic: r.string(), partition: r.i32() }));
        }, this.rebalanceTimeoutMs + 15000);
        break;
      } catch (e) {
        if (e.code === E.REBALANCE_IN_PROGRESS || e.code === E.ILLEGAL_GENERATION || e.code === E.NOT_COORDINATOR) {
          await sleep(300);
          const rejoin = await this._joinGroupInner();
          return rejoin;
        }
        throw e;
      }
    }
    if (!syncResponse) throw err(E.REQUEST_TIMEOUT, 'sync group did not complete');
    const previous = this.assignment;
    if (this.onPartitionsRevoked && previous.length) {
      try { this.onPartitionsRevoked(previous); } catch (e) { }
    }
    this.assignment = syncResponse;
    this.positions.clear();
    this.inflightFetches.clear();
    this.joined = true;
    this.needRejoin = false;
    if (this.onPartitionsAssigned) {
      try { this.onPartitionsAssigned(syncResponse); } catch (e) { }
    }
    await this._loadCommittedPositions();
    return syncResponse;
  }

  async _loadCommittedPositions() {
    if (!this.assignment.length) return;
    if (this.manualAssignment) {
      for (const tp of this.manualAssignment) {
        if (tp.offset !== undefined) this.positions.set(tp.topic + ':' + tp.partition, tp.offset);
      }
    }
    const conn = await this._ensureCoordinator();
    const byTopic = new Map();
    for (const tp of this.assignment) {
      if (!byTopic.has(tp.topic)) byTopic.set(tp.topic, []);
      byTopic.get(tp.topic).push(tp.partition);
    }
    const committed = await conn.request(API.OFFSET_FETCH, w => {
      w.string(this.groupId);
      w.i32(byTopic.size);
      for (const [topic, partitions] of byTopic) {
        w.string(topic).i32(partitions.length);
        for (const p of partitions) w.i32(p);
      }
    }, r => {
      const out = {};
      const count = r.i32();
      for (let i = 0; i < count; i++) {
        const topic = r.string();
        const partition = r.i32();
        const offset = r.i64();
        r.string();
        out[topic + ':' + partition] = offset;
      }
      return out;
    }, this.pool.requestTimeoutMs);
    for (const tp of this.assignment) {
      const key = tp.topic + ':' + tp.partition;
      if (this.positions.has(key)) continue;
      const offset = committed[key];
      if (offset !== undefined && offset >= 0) {
        this.positions.set(key, offset);
      }
    }
  }

  async _resolvePosition(topic, partition) {
    const key = topic + ':' + partition;
    if (this.positions.has(key)) return this.positions.get(key);
    const leader = this.pool.leaderFor(topic, partition);
    if (leader == null || leader < 0) {
      await this.pool.refreshMetadata();
      throw err(E.LEADER_NOT_AVAILABLE, 'no leader for ' + topic + ':' + partition);
    }
    const conn = await this.pool.getConnection(leader);
    const timestamp = this.autoOffsetReset === 'latest' ? TIMESTAMP_LATEST : TIMESTAMP_EARLIEST;
    const response = await conn.request(API.LIST_OFFSETS, w => {
      w.i32(1);
      w.string(topic).i32(partition).i64(timestamp);
    }, r => {
      const count = r.i32();
      const results = [];
      for (let i = 0; i < count; i++) {
        r.string();
        r.i32();
        const e = r.i16();
        const msg = r.string();
        results.push({ error: e, message: msg, offset: r.i64(), timestamp: r.i64() });
      }
      return results;
    }, this.pool.requestTimeoutMs);
    const result = response[0];
    if (result.error !== E.NONE) throw err(result.error, result.message || 'cannot resolve offset');
    this.positions.set(key, result.offset);
    return result.offset;
  }

  async _heartbeat() {
    if (!this.joined || this.needRejoin || !this.groupId) return;
    try {
      const conn = await this._ensureCoordinator();
      await conn.request(API.HEARTBEAT, w => {
        w.string(this.groupId).i32(this.generation).string(this.memberId);
      }, null, 10000);
      this.lastHeartbeatMs = nowMs();
    } catch (e) {
      if (e.code === E.REBALANCE_IN_PROGRESS || e.code === E.ILLEGAL_GENERATION || e.code === E.UNKNOWN_MEMBER_ID || e.code === E.NOT_COORDINATOR) {
        this.needRejoin = true;
      }
    }
  }

  async poll(timeoutMs) {
    if (!this.connected) await this.connect();
    const deadline = nowMs() + (timeoutMs === undefined ? 500 : timeoutMs);
    while (true) {
      if (this.recordBuffer.length) {
        const out = this.recordBuffer.splice(0, this.maxPollRecords);
        for (const rec of out) {
          this.positions.set(rec.topic + ':' + rec.partition, rec.offset + 1);
        }
        this._maybeAutoCommit();
        return out;
      }
      if (this.needRejoin) {
        if (!this.groupId) break;
        if (this.manualAssignment) break;
        await this._joinGroup();
        continue;
      }
      if (this.groupId && nowMs() - this.lastHeartbeatMs >= this.heartbeatIntervalMs) {
        await this._heartbeat();
      }
      if (this.joined) {
        await this._fetchAssigned(deadline);
        if (this.recordBuffer.length) continue;
      }
      if (nowMs() >= deadline) break;
      await sleep(Math.min(50, Math.max(5, deadline - nowMs())));
    }
    this._maybeAutoCommit();
    return [];
  }

  _maybeAutoCommit() {
    if (!this.autoCommit || !this.groupId || !this.joined) return;
    if (nowMs() - this.lastAutoCommitMs < this.autoCommitIntervalMs) return;
    this.lastAutoCommitMs = nowMs();
    this.commitAsync().catch(() => { });
  }

  positionsSnapshot() {
    const out = [];
    for (const tp of this.assignment) {
      const key = tp.topic + ':' + tp.partition;
      const position = this.positions.get(key);
      if (position !== undefined) out.push({ topic: tp.topic, partition: tp.partition, offset: position });
    }
    return out;
  }

  async commitAsync() {
    const positions = this.positionsSnapshot();
    if (!positions.length) return;
    try {
      await this._commitOffsets(positions);
    } catch (e) {
      if (e.code === E.REBALANCE_IN_PROGRESS || e.code === E.ILLEGAL_GENERATION || e.code === E.UNKNOWN_MEMBER_ID) {
        this.needRejoin = true;
      } else {
        throw e;
      }
    }
  }

  async commit(offsets) {
    const toCommit = offsets || this.positionsSnapshot();
    if (!toCommit.length) return;
    await this._commitOffsets(toCommit);
  }

  async _commitOffsets(offsets) {
    if (!this.groupId) throw err(E.INVALID_REQUEST, 'commit requires groupId');
    const conn = await this._ensureCoordinator();
    await conn.request(API.OFFSET_COMMIT, w => {
      w.string(this.groupId).i32(this.generation).string(this.memberId || '');
      w.i32(offsets.length);
      for (const o of offsets) {
        w.string(o.topic).i32(o.partition).i64(o.offset).string(o.metadata || '');
      }
    }, null, this.pool.requestTimeoutMs);
  }

  async committed(topicPartitions) {
    if (!this.groupId) throw err(E.INVALID_REQUEST, 'committed requires groupId');
    const conn = await this._ensureCoordinator();
    return await conn.request(API.OFFSET_FETCH, w => {
      w.string(this.groupId);
      w.i32(topicPartitions.length);
      for (const tp of topicPartitions) {
        w.string(tp.topic).i32(1).i32(tp.partition);
      }
    }, r => {
      const out = {};
      const count = r.i32();
      for (let i = 0; i < count; i++) {
        const topic = r.string();
        const partition = r.i32();
        const offset = r.i64();
        r.string();
        out[topic + ':' + partition] = offset;
      }
      return out;
    }, this.pool.requestTimeoutMs);
  }

  seek(topic, partition, offset) {
    this.positions.set(topic + ':' + partition, offset);
  }

  pause(topic, partition) {
    this.paused.add(topic + ':' + partition);
  }

  resume(topic, partition) {
    this.paused.delete(topic + ':' + partition);
  }

  async _fetchAssigned(deadline) {
    const ready = this.assignment.filter(tp => {
      const key = tp.topic + ':' + tp.partition;
      return !this.paused.has(key) && !this.inflightFetches.has(key);
    });
    if (!ready.length) return;
    const byLeader = new Map();
    for (const tp of ready) {
      const leader = this.pool.leaderFor(tp.topic, tp.partition);
      if (leader == null || leader < 0) {
        await this.pool.refreshMetadata();
        return;
      }
      if (!byLeader.has(leader)) byLeader.set(leader, []);
      byLeader.get(leader).push(tp);
    }
    const waitMs = Math.max(0, Math.min(this.fetchMaxWaitMs, deadline - nowMs()));
    const requests = [];
    for (const [leader, tps] of byLeader) {
      for (const tp of tps) this.inflightFetches.add(tp.topic + ':' + tp.partition);
      requests.push((async () => {
        try {
          const conn = await this.pool.getConnection(leader);
          const offsets = await Promise.all(tps.map(tp => this._resolvePosition(tp.topic, tp.partition)));
          const response = await conn.request(API.FETCH, w => {
            w.i32(-1).i32(Math.max(0, waitMs)).i32(1).i32(this.fetchMaxBytes).i8(this.isolationLevel);
            w.i32(tps.length);
            for (let i = 0; i < tps.length; i++) {
              w.string(tps[i].topic);
              w.i32(1);
              w.i32(tps[i].partition).i64(offsets[i]).i32(this.fetchMaxBytes);
            }
          }, r => this._decodeFetchResponse(r), Math.max(1000, waitMs + 15000));
          this._ingestFetchResponse(response, tps, offsets);
        } catch (e) {
          this.lastFetchError = e;
          if (e.code === E.NETWORK_ERROR || e.code === E.NOT_LEADER || e.code === E.LEADER_NOT_AVAILABLE) {
            await this.pool.refreshMetadata().catch(() => { });
          }
        } finally {
          for (const tp of tps) this.inflightFetches.delete(tp.topic + ':' + tp.partition);
        }
      })());
    }
    await Promise.all(requests);
  }

  _decodeFetchResponse(r) {
    const topics = [];
    const topicCount = r.i32();
    for (let i = 0; i < topicCount; i++) {
      const topic = r.string();
      const partitions = [];
      const partCount = r.i32();
      for (let p = 0; p < partCount; p++) {
        const partition = r.i32();
        const perror = r.i16();
        const pmessage = r.string();
        const highWatermark = r.i64();
        const lastStableOffset = r.i64();
        r.i64();
        const logEndOffset = r.i64();
        const aborted = [];
        const abortedCount = r.i32();
        for (let a = 0; a < abortedCount; a++) {
          aborted.push({ pid: r.i64(), firstOffset: r.i64(), lastOffset: r.i64() });
        }
        const batches = [];
        const batchCount = r.i32();
        for (let b = 0; b < batchCount; b++) {
          batches.push({
            baseOffset: r.i64(),
            recordCount: r.i32(),
            attrs: r.i8(),
            pid: r.i64(),
            epoch: r.i32(),
            baseSeq: r.i32(),
            firstTimestamp: r.i64(),
            buffer: r.bytes(512 * 1024 * 1024)
          });
        }
        partitions.push({ partition, error: perror, message: pmessage, highWatermark, lastStableOffset, logEndOffset, aborted, batches });
      }
      topics.push({ topic, partitions });
    }
    return topics;
  }

  _ingestFetchResponse(response, requestedTps, offsets) {
    const offsetByTp = new Map();
    requestedTps.forEach((tp, i) => offsetByTp.set(tp.topic + ':' + tp.partition, offsets[i]));
    for (const topicResponse of response) {
      for (const part of topicResponse.partitions) {
        const key = topicResponse.topic + ':' + part.partition;
        if (part.error === E.OFFSET_OUT_OF_RANGE) {
          this.positions.delete(key);
          continue;
        }
        if (part.error !== E.NONE) continue;
        const fetchOffset = offsetByTp.get(key);
        for (const batch of part.batches) {
          if (batch.attrs & ATTR_CONTROL) continue;
          let decoded;
          try {
            const header = parseBatchHeader(batch.buffer, 0);
            decoded = parseBatchRecords(batch.buffer, header, {});
          } catch (e) {
            continue;
          }
          for (const record of decoded.records) {
            const offset = batch.baseOffset + record.offsetDelta;
            if (fetchOffset !== undefined && offset < fetchOffset) continue;
            if (this.isolationLevel === 1) {
              const aborted = part.aborted.find(a => batch.pid === a.pid && offset >= a.firstOffset && offset <= a.lastOffset);
              if (aborted) continue;
            }
            this.recordBuffer.push({
              topic: topicResponse.topic,
              partition: part.partition,
              offset,
              timestamp: record.timestamp,
              key: record.key ? Buffer.from(batch.buffer.subarray(record.key.start, record.key.start + record.key.length)) : null,
              value: record.value ? Buffer.from(batch.buffer.subarray(record.value.start, record.value.start + record.value.length)) : null,
              headers: record.headers,
              pid: batch.pid,
              epoch: batch.epoch
            });
          }
        }
      }
    }
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    if (this.backgroundTimer) {
      clearInterval(this.backgroundTimer);
      this.backgroundTimer = null;
    }
    if (this.groupId && this.joined && this.memberId) {
      if (this.autoCommit) {
        try { await this.commit(); } catch (e) { }
      }
      try {
        const conn = await this._ensureCoordinator();
        await conn.request(API.LEAVE_GROUP, w => {
          w.string(this.groupId).string(this.memberId);
        }, null, 5000);
      } catch (e) { }
    }
    this.pool.close();
  }
}

class Admin {
  constructor(options) {
    const opts = options || {};
    this.pool = new BrokerPool({ ...opts });
    this.connected = false;
  }

  async connect() {
    if (this.connected) return;
    await this.pool.connect();
    this.connected = true;
  }

  async close() {
    if (this.connected) this.pool.close();
    this.connected = false;
  }

  async createTopics(topics) {
    await this.connect();
    return await this.pool.bootstrapRequest(API.CREATE_TOPICS, w => {
      w.i32(topics.length);
      for (const t of topics) {
        w.string(t.topic);
        w.i32(t.numPartitions || 1);
        w.i16(t.replicationFactor || 1);
        const configs = t.configs || {};
        w.i32(Object.keys(configs).length);
        for (const key of Object.keys(configs)) {
          w.string(key).string(String(configs[key]));
        }
      }
      w.u8(0).i32(30000);
    }, r => {
      return Array.from({ length: r.i32() }, () => ({
        name: r.string(),
        error: r.i16(),
        message: r.string()
      }));
    }, 60000);
  }

  async createTopic(topic) {
    const results = await this.createTopics([topic]);
    const result = results[0];
    if (result.error !== E.NONE) throw err(result.error, result.message || 'create topic failed');
    return result;
  }

  async deleteTopic(name) {
    await this.connect();
    const conn = await this.pool._pickConn();
    const results = await conn.request(API.DELETE_TOPICS, w => {
      w.i32(1).string(name).i32(30000);
    }, r => {
      return Array.from({ length: r.i32() }, () => ({
        name: r.string(),
        error: r.i16(),
        message: r.string()
      }));
    }, 60000);
    const result = results[0];
    if (result.error !== E.NONE) throw err(result.error, result.message || 'delete topic failed');
    return result;
  }

  async alterTopicConfigs(name, configs) {
    await this.connect();
    await this.pool.bootstrapRequest(API.ALTER_TOPIC_CONFIG, w => {
      w.string(name);
      w.i32(Object.keys(configs).length);
      for (const key of Object.keys(configs)) w.string(key).string(String(configs[key]));
    }, null, 30000);
    return this.describeTopic(name);
  }

  async createPartitions(name, count) {
    await this.connect();
    await this.pool.bootstrapRequest(API.CREATE_PARTITIONS, w => {
      w.string(name).i32(count);
    }, null, 60000);
    return this.describeTopic(name);
  }

  async describeTopics(names) {
    await this.connect();
    const list = names && names.length ? names : null;
    if (!list) await this.pool.refreshMetadata();
    const response = await this.pool.bootstrapRequest(list ? API.DESCRIBE_TOPICS : API.DESCRIBE_TOPICS, w => {
      const finalList = list || this.pool.topicNames();
      w.i32(finalList.length);
      for (const t of finalList) w.string(t);
    }, r => {
      const brokers = [];
      const brokerCount = r.i32();
      for (let i = 0; i < brokerCount; i++) brokers.push({ id: r.i32(), host: r.string(), port: r.i32() });
      const controllerId = r.i32();
      const topics = [];
      const topicCount = r.i32();
      for (let i = 0; i < topicCount; i++) {
        const terror = r.i16();
        const tmessage = r.string();
        const name = r.string();
        const partitions = [];
        const partitionCount = r.i32();
        for (let p = 0; p < partitionCount; p++) {
          const perror = r.i16();
          const pmessage = r.string();
          const replicas = [];
          const replicaCount = r.i32();
          for (let x = 0; x < replicaCount; x++) replicas.push(r.i32());
          const isr = [];
          const isrCount = r.i32();
          for (let x = 0; x < isrCount; x++) isr.push(r.i32());
          partitions.push({ error: perror, message: pmessage, replicas, isr, leader: r.i32(), leaderEpoch: r.i32() });
        }
        const configs = {};
        const configCount = r.i32();
        for (let c = 0; c < configCount; c++) {
          configs[r.string()] = r.string();
        }
        topics.push({ error: terror, message: tmessage, name, partitions, configs });
      }
      return { brokers, controllerId, topics };
    }, 30000);
    await this.pool.refreshMetadata();
    return response;
  }

  async describeTopic(name) {
    const response = await this.describeTopics([name]);
    const topic = response.topics[0];
    if (!topic) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic ' + name);
    if (topic.error !== E.NONE) throw err(topic.error, topic.message || 'describe failed');
    return topic;
  }

  async listTopics() {
    const response = await this.describeTopics(null);
    return response.topics.filter(t => t.error === E.NONE);
  }

  async listGroups() {
    await this.connect();
    return await this.pool.bootstrapRequest(API.LIST_GROUPS, w => { w.i32(0); }, r => {
      return Array.from({ length: r.i32() }, () => ({
        groupId: r.string(),
        protocolType: r.string(),
        state: r.string(),
        members: r.i32(),
        coordinator: r.i32()
      }));
    }, 30000);
  }

  async describeGroup(groupId) {
    await this.connect();
    return await this.pool.bootstrapRequest(API.DESCRIBE_GROUP, w => {
      w.string(groupId);
    }, r => {
      const state = r.string();
      const protocolType = r.string();
      const protocol = r.string();
      const generation = r.i32();
      const members = Array.from({ length: r.i32() }, () => ({
        memberId: r.string(),
        clientId: r.string(),
        subscription: Array.from({ length: r.i32() }, () => r.string()),
        assignment: Array.from({ length: r.i32() }, () => ({ topic: r.string(), partition: r.i32() }))
      }));
      const committedOffsets = Array.from({ length: r.i32() }, () => ({
        topic: r.string(),
        partition: r.i32(),
        offset: r.i64(),
        metadata: r.string()
      }));
      return { groupId, state, protocolType, protocol, generation, members, committedOffsets };
    }, 30000);
  }

  async listOffsets(topic, options) {
    await this.connect();
    const opts = options || {};
    const rawTimestamp = opts.timestamp === undefined ? 'latest' : opts.timestamp;
    const timestamp = rawTimestamp === 'latest' ? TIMESTAMP_LATEST : rawTimestamp === 'earliest' ? TIMESTAMP_EARLIEST : rawTimestamp;
    const described = await this.describeTopic(topic);
    const byLeader = new Map();
    described.partitions.forEach((p, partition) => {
      if (p.leader == null || p.leader < 0) {
        throw err(E.LEADER_NOT_AVAILABLE, 'no leader for ' + topic + ':' + partition);
      }
      if (!byLeader.has(p.leader)) byLeader.set(p.leader, []);
      byLeader.get(p.leader).push(partition);
    });
    const parse = r => {
      const out = [];
      const count = r.i32();
      for (let i = 0; i < count; i++) {
        r.string();
        const partition = r.i32();
        const e = r.i16();
        const msg = r.string();
        out.push({ partition, error: e, message: msg, offset: r.i64(), timestamp: r.i64() });
      }
      return out;
    };
    const results = [];
    for (const [leader, partitions] of byLeader) {
      const conn = await this.pool.getConnection(leader);
      results.push(...await conn.request(API.LIST_OFFSETS, w => {
        w.i32(partitions.length);
        for (const partition of partitions) {
          w.string(topic).i32(partition).i64(timestamp);
        }
      }, parse, 30000));
    }
    return results.sort((a, b) => a.partition - b.partition);
  }

  async clusterInfo() {
    await this.connect();
    await this.pool.refreshMetadata();
    return {
      brokers: [...this.pool.metadata.brokers.values()],
      controllerId: this.pool.metadata.controllerId,
      topics: [...this.pool.metadata.topics.values()].map(t => ({
        name: t.name,
        partitions: t.partitions.length
      }))
    };
  }
}

module.exports = {
  VERSION, PRODUCT_NAME, PROTOCOL_VERSION, MIN_API_VERSION, MAX_API_VERSION,
  RECORD_BATCH_MAGIC, ATTR_CONTROL, ATTR_TRANSACTIONAL, TIMESTAMP_EARLIEST, TIMESTAMP_LATEST,
  MAX_I53, MAX_U16, HTTP_PREFIX, API, API_NAMES,
  E, RETRYABLE_ERRORS, VistoError, err, nowMs,
  sleep, randomBetween, randomToken, crc32c, murmur2,
  toKeyBuffer, toValueBuffer, partitionForKey, coordinatorIndexFor, isLoopbackHost,
  pbkdf2Hash, verifyPasswordHash, ensureDir, fsyncDirSafe, atomicWriteJson,
  atomicWriteBuffer, readJsonFile, TimerRegistry, Logger, ByteWriter,
  ByteReader, encodeFrame, FrameDecoder, RateLimiter, DEFAULT_LATENCY_BUCKETS,
  MetricsRegistry, BATCH_HEADER_SIZE, parseBatchHeader, verifyBatchCrc, parseBatchRecords,
  decodeControlRecord, buildRecordBatch, VistoConnection, decodeMetadataResponse, BrokerPool,
  rangeAssignStrategy, roundRobinAssignStrategy, Producer, Consumer, Admin,
};
