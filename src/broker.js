const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const net = require('net');
const tls = require('tls');
const http = require('http');
const https = require('https');

const {
  VERSION, PROTOCOL_VERSION, MIN_API_VERSION, MAX_API_VERSION, RECORD_BATCH_MAGIC,
  ATTR_CONTROL, ATTR_TRANSACTIONAL, TIMESTAMP_EARLIEST, TIMESTAMP_LATEST, MAX_I53,
  HTTP_PREFIX, API, API_NAMES, E, VistoError,
  err, nowMs, sleep, randomToken, crc32c,
  coordinatorIndexFor, verifyPasswordHash, ensureDir, atomicWriteJson, atomicWriteBuffer,
  readJsonFile, TimerRegistry, ByteWriter, ByteReader, encodeFrame,
  FrameDecoder, RateLimiter, DEFAULT_LATENCY_BUCKETS, MetricsRegistry, BATCH_HEADER_SIZE,
  parseBatchHeader, parseBatchRecords, decodeControlRecord, buildRecordBatch,
} = require('./api.js');
const { parseScalar, MetadataState, ClusterBus } = require('./metadata.js');
const { RaftLogStore, RaftNode } = require('./raft.js');
const { GroupCoordinator, TransactionCoordinator } = require('./transactions.js');

const SEGMENT_NAME_WIDTH = 20;
const INDEX_MAGIC = Buffer.from('JVIIDX01');
const READ_CHUNK = 65536;
const INDEX_ENTRY_SIZE = 12;

function segmentFileName(baseOffset) {
  return String(baseOffset).padStart(SEGMENT_NAME_WIDTH, '0');
}

class LogSegment {
  constructor(dir, baseOffset, indexIntervalBytes) {
    this.dir = dir;
    this.baseOffset = baseOffset;
    this.indexIntervalBytes = indexIntervalBytes;
    this.logPath = path.join(dir, segmentFileName(baseOffset) + '.log');
    this.indexPath = path.join(dir, segmentFileName(baseOffset) + '.index');
    this.size = 0;
    this.indexEntries = [];
    this.writeFd = null;
    this.indexFd = null;
    this.indexWritePos = 0;
    this.lastIndexPos = 0;
    this.largestTimestamp = 0;
    this.readFd = null;
    this.deleted = false;
  }

  static async createNew(dir, baseOffset, indexIntervalBytes) {
    const seg = new LogSegment(dir, baseOffset, indexIntervalBytes);
    await ensureDir(dir);
    seg.writeFd = await fsp.open(seg.logPath, 'w+');
    seg.indexFd = await fsp.open(seg.indexPath, 'w');
    const header = Buffer.alloc(INDEX_MAGIC.length);
    INDEX_MAGIC.copy(header);
    await seg.indexFd.write(header, 0, header.length, 0);
    seg.indexWritePos = header.length;
    seg.size = 0;
    seg.indexEntries = [];
    return seg;
  }

  static async openExisting(dir, baseOffset, indexIntervalBytes) {
    const seg = new LogSegment(dir, baseOffset, indexIntervalBytes);
    const st = await fsp.stat(seg.logPath);
    seg.size = st.size;
    return seg;
  }

  async loadIndex(trustedSize) {
    let entries = [];
    try {
      const buf = await fsp.readFile(this.indexPath);
      if (buf.length >= INDEX_MAGIC.length && buf.subarray(0, INDEX_MAGIC.length).equals(INDEX_MAGIC)) {
        let pos = INDEX_MAGIC.length;
        while (pos + INDEX_ENTRY_SIZE <= buf.length) {
          const offset = Number(buf.readBigInt64BE(pos));
          const position = buf.readUInt32BE(pos + 8);
          if (position > this.size || (entries.length && offset <= entries[entries.length - 1][0])) break;
          entries.push([offset, position]);
          pos += INDEX_ENTRY_SIZE;
        }
      }
    } catch (e) {
      entries = [];
    }
    if (trustedSize !== undefined && trustedSize !== this.size) entries = null;
    if (entries && entries.length) {
      this.indexEntries = entries;
      this.lastIndexPos = entries[entries.length - 1][1];
      this.indexWritePos = INDEX_MAGIC.length + entries.length * INDEX_ENTRY_SIZE;
      this.writeFd = await fsp.open(this.logPath, 'r+');
      this.indexFd = await fsp.open(this.indexPath, 'r+');
    }
    return entries;
  }

  async verifyIndexEntries() {
    const valid = [];
    const fd = await this.getReadFd();
    for (const [offset, position] of this.indexEntries) {
      if (position + 8 > this.size) break;
      const head = Buffer.alloc(8);
      const { bytesRead } = await fd.read(head, 0, 8, position);
      if (bytesRead < 8) break;
      const totalLen = head.readInt32BE(0);
      if (totalLen < BATCH_HEADER_SIZE - 4 || position + 4 + totalLen > this.size) break;
      valid.push([offset, position]);
    }
    this.indexEntries = valid;
    return valid;
  }

  async getWriteFd() {
    if (!this.writeFd || this.writeFd.fd === undefined) this.writeFd = await fsp.open(this.logPath, 'r+');
    return this.writeFd;
  }

  async getReadFd() {
    if (!this.readFd || this.readFd.fd === undefined) this.readFd = await fsp.open(this.logPath, 'r');
    return this.readFd;
  }

  lookupPosition(offset) {
    let lo = 0;
    let hi = this.indexEntries.length - 1;
    let best = 0;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (this.indexEntries[mid][0] <= offset) { best = this.indexEntries[mid][1]; lo = mid + 1; }
      else hi = mid - 1;
    }
    return best;
  }

  async append(buffer, baseOffset, largestTimestamp) {
    const fd = await this.getWriteFd();
    const position = this.size;
    await fd.write(buffer, 0, buffer.length, position);
    if (this.size === 0) {
      this.indexEntries.push([baseOffset, 0]);
      this.lastIndexPos = 0;
      await this._appendIndexEntry(baseOffset, 0);
    } else if (position - this.lastIndexPos >= this.indexIntervalBytes) {
      this.lastIndexPos = position;
      this.indexEntries.push([baseOffset, position]);
      await this._appendIndexEntry(baseOffset, position);
    }
    this.size += buffer.length;
    if (largestTimestamp > this.largestTimestamp) this.largestTimestamp = largestTimestamp;
  }

  async _appendIndexEntry(offset, position) {
    const entry = Buffer.alloc(INDEX_ENTRY_SIZE);
    entry.writeBigInt64BE(BigInt(offset), 0);
    entry.writeUInt32BE(position, 8);
    if (!this.indexFd || this.indexFd.fd === undefined) {
      try {
        this.indexFd = await fsp.open(this.indexPath, 'r+');
      } catch (e) {
        this.indexFd = await fsp.open(this.indexPath, 'w+');
        await this.indexFd.write(INDEX_MAGIC, 0, INDEX_MAGIC.length, 0);
        this.indexEntries = [];
        this.lastIndexPos = 0;
        this.indexWritePos = INDEX_MAGIC.length;
      }
    }
    await this.indexFd.write(entry, 0, INDEX_ENTRY_SIZE, this.indexWritePos);
    this.indexWritePos += INDEX_ENTRY_SIZE;
  }

  async readAt(position, length) {
    const fd = await this.getReadFd();
    const out = Buffer.allocUnsafe(Math.min(length, this.size - position));
    if (out.length <= 0) return Buffer.alloc(0);
    let read = 0;
    while (read < out.length) {
      const { bytesRead } = await fd.read(out, read, out.length - read, position + read);
      if (bytesRead <= 0) break;
      read += bytesRead;
    }
    return read === out.length ? out : out.subarray(0, read);
  }

  async flushNow() {
    if (this.writeFd) await this.writeFd.sync();
    if (this.indexFd) await this.indexFd.sync();
  }

  async truncateFile(position) {
    const fd = await this.getWriteFd();
    await fd.truncate(position);
    this.size = position;
    const kept = [];
    let entryCount = 0;
    for (const entry of this.indexEntries) {
      if (entry[1] < position) { kept.push(entry); entryCount++; }
    }
    this.indexEntries = kept;
    this.lastIndexPos = kept.length ? kept[kept.length - 1][1] : 0;
    this.indexWritePos = INDEX_MAGIC.length + entryCount * INDEX_ENTRY_SIZE;
    if (this.indexFd) {
      const header = Buffer.alloc(INDEX_MAGIC.length);
      INDEX_MAGIC.copy(header);
      await this.indexFd.write(header, 0, header.length, 0);
      const body = Buffer.alloc(entryCount * INDEX_ENTRY_SIZE);
      for (let i = 0; i < kept.length; i++) {
        body.writeBigInt64BE(BigInt(kept[i][0]), i * INDEX_ENTRY_SIZE);
        body.writeUInt32BE(kept[i][1], i * INDEX_ENTRY_SIZE + 8);
      }
      if (entryCount) await this.indexFd.write(body, 0, body.length, INDEX_MAGIC.length);
      await this.indexFd.truncate(INDEX_MAGIC.length + entryCount * INDEX_ENTRY_SIZE);
    }
  }

  async rewriteIndex(entries) {
    this.indexEntries = entries;
    this.lastIndexPos = entries.length ? entries[entries.length - 1][1] : 0;
    this.indexWritePos = INDEX_MAGIC.length + entries.length * INDEX_ENTRY_SIZE;
    const body = Buffer.alloc(this.indexWritePos);
    INDEX_MAGIC.copy(body, 0);
    for (let i = 0; i < entries.length; i++) {
      body.writeBigInt64BE(BigInt(entries[i][0]), INDEX_MAGIC.length + i * INDEX_ENTRY_SIZE);
      body.writeUInt32BE(entries[i][1], INDEX_MAGIC.length + i * INDEX_ENTRY_SIZE + 8);
    }
    const tmpPath = this.indexPath + '.rewrite';
    const tmpFd = await fsp.open(tmpPath, 'w');
    try {
      await tmpFd.writeFile(body);
      await tmpFd.sync();
    } finally {
      await tmpFd.close();
    }
    await fsp.rename(tmpPath, this.indexPath);
    if (this.indexFd) { try { await this.indexFd.close(); } catch (e) { } this.indexFd = null; }
    this.indexFd = await fsp.open(this.indexPath, 'r+');
  }

  async close() {
    const fds = [this.writeFd, this.indexFd, this.readFd];
    this.writeFd = null;
    this.indexFd = null;
    this.readFd = null;
    for (const fd of fds) {
      if (fd) { try { await fd.close(); } catch (e) { } }
    }
  }

  async destroy() {
    this.deleted = true;
    await this.close();
    for (const f of [this.logPath, this.indexPath]) {
      try { await fsp.unlink(f); } catch (e) { }
    }
  }
}

class SegmentScanWindow {
  constructor(segment, startPosition) {
    this.segment = segment;
    this.filePos = startPosition;
    this.buf = Buffer.alloc(0);
    this.bufStart = startPosition;
  }
  async ensure(need) {
    if (this.buf.length >= need) return;
    const want = Math.max(need, READ_CHUNK);
    const data = await this.segment.readAt(this.filePos, want);
    if (this.filePos === this.bufStart + this.buf.length && this.buf.length > 0) {
      this.buf = Buffer.concat([this.buf, data]);
    } else {
      this.buf = data;
      this.bufStart = this.filePos;
    }
    this.filePos += data.length;
  }
  async ensureRange(absStart, length) {
    const absEnd = absStart + length;
    const bufEnd = this.bufStart + this.buf.length;
    if (absStart >= this.bufStart && absEnd <= bufEnd) return;
    const fetchStart = Math.min(absStart, this.filePos);
    const fetchLen = Math.max(absEnd - fetchStart, READ_CHUNK);
    const data = await this.segment.readAt(fetchStart, fetchLen);
    this.buf = data;
    this.bufStart = fetchStart;
    this.filePos = fetchStart + data.length;
  }
  hasAt(absPos, length) {
    return absPos >= this.bufStart && absPos + length <= this.bufStart + this.buf.length;
  }
}

class ProducerStateManager {
  constructor(filePath, logger) {
    this.filePath = filePath;
    this.log = logger;
    this.producers = new Map();
    this.journalFd = null;
    this.writeChain = Promise.resolve();
    this.journalBytes = 0;
    this.dirty = false;
  }

  async load() {
    this.producers = new Map();
    try {
      const raw = await fsp.readFile(this.filePath, 'utf8');
      for (const line of raw.split('\n')) {
        if (!line.trim()) continue;
        try {
          const entry = JSON.parse(line);
          this.producers.set(entry.pid, entry);
          this.journalBytes += line.length + 1;
        } catch (e) { break; }
      }
    } catch (e) {
      if (e.code !== 'ENOENT') this.log.warn('producer state journal unreadable', { file: this.filePath, error: e.message });
    }
    this.journalFd = await fsp.open(this.filePath, 'a');
  }

  check(pid, epoch, baseSeq, count) {
    const state = this.producers.get(pid);
    if (!state) return { code: E.NONE };
    if (epoch < state.epoch) return { code: E.INVALID_PRODUCER_EPOCH, message: 'producer epoch fenced' };
    if (epoch > state.epoch) {
      if (baseSeq === 0) return { code: E.NONE, newEpoch: true };
      return { code: E.OUT_OF_ORDER_SEQUENCE, message: 'new epoch expects sequence 0, got ' + baseSeq };
    }
    if (baseSeq === state.lastSeq + 1) return { code: E.NONE };
    if (baseSeq + count - 1 <= state.lastSeq) {
      const isExactLast = baseSeq === state.lastSeq - state.lastBatchCount + 1 && count === state.lastBatchCount;
      return { code: E.DUPLICATE_SEQUENCE, baseOffset: state.lastBaseOffset, exact: isExactLast };
    }
    return { code: E.OUT_OF_ORDER_SEQUENCE, message: 'expected sequence ' + (state.lastSeq + 1) + ', got ' + baseSeq };
  }

  update(pid, epoch, baseSeq, baseOffset, count) {
    const entry = { pid, epoch, lastSeq: baseSeq + count - 1, lastBaseOffset: baseOffset, lastBatchCount: count };
    this.producers.set(pid, entry);
    this.dirty = true;
    const line = Buffer.from(JSON.stringify(entry) + '\n', 'utf8');
    this.journalBytes += line.length;
    this.writeChain = this.writeChain.then(async () => {
      const fd = this.journalFd || (this.journalFd = await fsp.open(this.filePath, 'a'));
      await fd.write(line, 0, line.length, null);
    }).catch(e => {
      this.log.error('producer state journal write failed', { error: e.message });
    });
  }

  async flushNow() {
    await this.writeChain;
    if (this.journalFd) await this.journalFd.sync();
    this.dirty = false;
  }

  async compactJournal() {
    await this.flushNow();
    const entries = [...this.producers.values()];
    const lines = entries.map(e => JSON.stringify(e)).join('\n') + (entries.length ? '\n' : '');
    const tmp = this.filePath + '.tmp';
    const fd = await fsp.open(tmp, 'w');
    try {
      await fd.writeFile(lines);
      await fd.sync();
    } finally {
      await fd.close();
    }
    if (this.journalFd) { try { await this.journalFd.close(); } catch (e) { } }
    await fsp.rename(tmp, this.filePath);
    this.journalFd = await fsp.open(this.filePath, 'a');
    this.journalBytes = Buffer.byteLength(lines);
  }

  reset() {
    this.producers = new Map();
  }

  async close() {
    await this.flushNow();
    if (this.journalFd) { try { await this.journalFd.close(); } catch (e) { } this.journalFd = null; }
  }
}

class PartitionLog {
  constructor(options) {
    this.topic = options.topic;
    this.partition = options.partition;
    this.dir = options.dir;
    this.log = options.logger;
    this.segmentBytes = options.segmentBytes;
    this.indexIntervalBytes = options.indexIntervalBytes;
    this.maxBatchBytes = options.maxBatchBytes;
    this.maxMessageBytes = options.maxMessageBytes;
    this.maxRecordsPerBatch = options.maxRecordsPerBatch;
    this.retentionMs = options.retentionMs;
    this.retentionBytes = options.retentionBytes;
    this.cleanupPolicy = options.cleanupPolicy;
    this.onDirty = options.onDirty || null;
    this.segments = [];
    this.leo = 0;
    this.logStartOffset = 0;
    this.highWatermark = 0;
    this.lastLeaderEpoch = -1;
    this.epochCheckpoint = [];
    this.txnOpen = new Map();
    this.txnAborted = [];
    this.txnDirty = false;
    this.stateDirty = false;
    this.structureLock = Promise.resolve();
    this.appendChain = Promise.resolve();
    this.closed = false;
  }

  statePath() { return path.join(this.dir, 'partition-state.json'); }
  txnStatePath() { return path.join(this.dir, 'txn-state.json'); }
  epochCheckpointPath() { return path.join(this.dir, 'leader-epoch-checkpoint'); }

  async load() {
    await ensureDir(this.dir);
    await this._cleanupTempFiles();
    const state = await readJsonFile(this.statePath());
    const files = await fsp.readdir(this.dir);
    const bases = [];
    for (const f of files) {
      const m = /^(\d{20})\.log$/.exec(f);
      if (m) bases.push(parseInt(m[1], 10));
    }
    bases.sort((a, b) => a - b);
    if (bases.length === 0) {
      const seg = await LogSegment.createNew(this.dir, 0, this.indexIntervalBytes);
      this.segments = [seg];
      this.leo = 0;
      this.logStartOffset = 0;
    } else {
      for (const base of bases) {
        const seg = await LogSegment.openExisting(this.dir, base, this.indexIntervalBytes);
        const trusted = !!(state && state.segments && state.segments[String(base)] && state.segments[String(base)].size === seg.size);
        const entries = await seg.loadIndex();
        if (entries) await seg.verifyIndexEntries();
        const isLast = base === bases[bases.length - 1];
        let scanResult;
        if (entries && trusted && !isLast) {
          scanResult = await this._scanFromIndexAnchor(seg);
        } else {
          scanResult = await this._fullScanSegment(seg, true);
        }
        this.segments.push(seg);
        this.leo = Math.max(this.leo, scanResult.leo);
        if (scanResult.largestTimestamp > seg.largestTimestamp) seg.largestTimestamp = scanResult.largestTimestamp;
      }
      this.logStartOffset = this.segments[0].baseOffset;
    }
    if (state) {
      this.highWatermark = Math.min(typeof state.highWatermark === 'number' ? state.highWatermark : this.leo, this.leo);
      if (Array.isArray(state.epochCheckpoint) && state.epochCheckpoint.length) this.epochCheckpoint = state.epochCheckpoint;
      if (typeof state.lastLeaderEpoch === 'number') this.lastLeaderEpoch = state.lastLeaderEpoch;
    }
    const epochFile = await this._loadEpochCheckpointFile();
    if (epochFile) this.epochCheckpoint = epochFile;
    if (this.epochCheckpoint.length) this.lastLeaderEpoch = this.epochCheckpoint[this.epochCheckpoint.length - 1].epoch;
    await this._loadTxnState();
    await this._validateTxnAgainstLog();
  }

  async _cleanupTempFiles() {
    try {
      const files = await fsp.readdir(this.dir);
      for (const f of files) {
        if (f.endsWith('.tmp') || f.endsWith('.tmp-' ) || f.endsWith('.rewrite') || f.includes('.tmp-')) {
          try { await fsp.unlink(path.join(this.dir, f)); } catch (e) { }
        }
      }
    } catch (e) { }
  }

  async _loadEpochCheckpointFile() {
    try {
      const raw = await fsp.readFile(this.epochCheckpointPath(), 'utf8');
      const lines = raw.split('\n').filter(l => l.trim());
      if (lines.length < 2 || parseInt(lines[0], 10) !== 1) return null;
      const count = parseInt(lines[1], 10);
      const entries = [];
      for (let i = 0; i < count && i + 2 < lines.length + 1; i++) {
        const parts = lines[i + 2] ? lines[i + 2].split(' ') : null;
        if (!parts || parts.length < 2) break;
        entries.push({ epoch: parseInt(parts[0], 10), startOffset: parseInt(parts[1], 10) });
      }
      return entries;
    } catch (e) {
      return null;
    }
  }

  async _loadTxnState() {
    const state = await readJsonFile(this.txnStatePath());
    this.txnOpen = new Map();
    this.txnAborted = [];
    if (state) {
      if (state.open && typeof state.open === 'object') {
        for (const pid of Object.keys(state.open)) this.txnOpen.set(Number(pid), state.open[pid]);
      }
      if (Array.isArray(state.aborted)) this.txnAborted = state.aborted;
    }
  }

  async _validateTxnAgainstLog() {
    for (const [pid, firstOffset] of [...this.txnOpen]) {
      if (firstOffset >= this.leo) this.txnOpen.delete(pid);
    }
    this.txnAborted = this.txnAborted.filter(a => a.lastOffset < this.leo);
  }

  async _scanFromIndexAnchor(segment) {
    const anchorPos = segment.indexEntries.length ? segment.indexEntries[segment.indexEntries.length - 1][1] : 0;
    const anchorOffset = segment.indexEntries.length ? segment.indexEntries[segment.indexEntries.length - 1][0] : segment.baseOffset;
    const window = new SegmentScanWindow(segment, anchorPos);
    let currentOffset = anchorOffset;
    let pos = anchorPos;
    let largestTimestamp = 0;
    while (pos < segment.size) {
      const header = await this._readHeaderAt(window, pos);
      if (!header) break;
      currentOffset = currentOffset + header.recordCount;
      if (header.baseTimestamp > largestTimestamp) largestTimestamp = header.baseTimestamp;
      pos = pos + 4 + header.totalLen;
    }
    return { leo: Math.max(segment.baseOffset, currentOffset), largestTimestamp };
  }

  async _fullScanSegment(segment, verifyCrc) {
    const window = new SegmentScanWindow(segment, 0);
    let currentOffset = segment.baseOffset;
    let pos = 0;
    let largestTimestamp = 0;
    let validEnd = 0;
    let validOffset = segment.baseOffset;
    const indexEntries = [];
    let lastIndexPos = 0;
    let corruptAt = -1;
    while (pos < segment.size) {
      const header = await this._readHeaderAt(window, pos);
      if (!header) { corruptAt = pos; break; }
      if (header.magic !== RECORD_BATCH_MAGIC || header.recordCount < 0 || header.recordCount > this.maxRecordsPerBatch) { corruptAt = pos; break; }
      const batchEnd = pos + 4 + header.totalLen;
      if (batchEnd > segment.size) { corruptAt = pos; break; }
      await window.ensureRange(pos, batchEnd - pos);
      if (verifyCrc) {
        const actual = crc32c(window.buf, pos - window.bufStart + 8, batchEnd - window.bufStart);
        if (actual !== header.crc) { corruptAt = pos; break; }
      }
      try {
        const freshHeader = parseBatchHeader(window.buf, pos - window.bufStart);
        parseBatchRecords(window.buf, freshHeader, { maxMessageBytes: this.maxMessageBytes });
      } catch (e) {
        corruptAt = pos;
        break;
      }
      if (header.baseTimestamp > largestTimestamp) largestTimestamp = header.baseTimestamp;
      if (indexEntries.length === 0 || pos - lastIndexPos >= this.indexIntervalBytes) {
        indexEntries.push([currentOffset, pos]);
        lastIndexPos = pos;
      }
      validEnd = batchEnd;
      validOffset = currentOffset + header.recordCount;
      currentOffset = validOffset;
      pos = batchEnd;
    }
    if (corruptAt >= 0) {
      this.log.warn('segment corruption detected, truncating', { topic: this.topic, partition: this.partition, segment: segment.baseOffset, at: corruptAt, size: segment.size });
      await segment.truncateFile(corruptAt);
      indexEntries.length = 0;
      let idxPos = 0;
      let idxOffset = null;
      const reWindow = new SegmentScanWindow(segment, 0);
      let cur = segment.baseOffset;
      while (idxPos < segment.size) {
        const header = await this._readHeaderAt(reWindow, idxPos);
        if (!header) break;
        if (idxOffset === null || idxPos - indexEntries[indexEntries.length - 1][1] >= this.indexIntervalBytes) {
          indexEntries.push([cur, idxPos]);
        }
        cur += header.recordCount;
        idxOffset = cur;
        idxPos = idxPos + 4 + header.totalLen;
      }
      await segment.rewriteIndex(indexEntries);
      return { leo: cur, largestTimestamp };
    }
    if (segment.indexEntries.length !== indexEntries.length) {
      await segment.rewriteIndex(indexEntries);
    }
    return { leo: validOffset, largestTimestamp };
  }

  async _readHeaderAt(window, pos) {
    await window.ensureRange(pos, BATCH_HEADER_SIZE);
    const rel = pos - window.bufStart;
    if (rel < 0 || rel + BATCH_HEADER_SIZE > window.buf.length) return null;
    return parseBatchHeader(window.buf, rel);
  }

  setTopicConfig(configs) {
    if (configs.retentionMs !== undefined) this.retentionMs = configs.retentionMs;
    if (configs.retentionBytes !== undefined) this.retentionBytes = configs.retentionBytes;
    if (configs.cleanupPolicy !== undefined) this.cleanupPolicy = configs.cleanupPolicy;
    if (configs.segmentBytes && configs.segmentBytes >= 1024) this.segmentBytes = configs.segmentBytes;
    if (configs.maxMessageBytes) this.maxMessageBytes = configs.maxMessageBytes;
  }

  appendBatch(buffer, options) {
    const run = this.appendChain.then(() => this._appendBatchInner(buffer, options));
    this.appendChain = run.catch(() => { });
    return run;
  }

  async _appendBatchInner(buffer, options) {
    if (this.closed) throw err(E.IO_ERROR, 'partition log closed');
    const opts = options || {};
    const header = parseBatchHeader(buffer, 0);
    if (!header) throw err(E.CORRUPT_MESSAGE, 'cannot parse batch header');
    if (header.endPos > buffer.length) throw err(E.CORRUPT_MESSAGE, 'batch header declares more bytes than provided');
    if (header.magic !== RECORD_BATCH_MAGIC) throw err(E.CORRUPT_MESSAGE, 'unsupported batch magic ' + header.magic);
    if (header.recordCount <= 0 || header.recordCount > this.maxRecordsPerBatch) throw err(E.INVALID_REQUEST, 'record count ' + header.recordCount + ' out of allowed range');
    if (buffer.length > this.maxBatchBytes) throw err(E.MESSAGE_TOO_LARGE, 'batch of ' + buffer.length + ' bytes exceeds max ' + this.maxBatchBytes);
    const actualCrc = crc32c(buffer, 8, buffer.length);
    if (actualCrc !== header.crc) throw err(E.CORRUPT_MESSAGE, 'batch crc mismatch');
    const parsed = parseBatchRecords(buffer, header, { maxMessageBytes: this.maxMessageBytes });
    const active = this.segments[this.segments.length - 1];
    if (active.size > 0 && active.size + buffer.length > this.segmentBytes) {
      await this.rollSegment();
    }
    const target = this.segments[this.segments.length - 1];
    const baseOffset = this.leo;
    await target.append(buffer, baseOffset, parsed.lastTimestamp);
    this.leo = baseOffset + header.recordCount;
    this._applyTxnForBatch(header, buffer, baseOffset);
    this._markDirty();
    return { baseOffset, recordCount: header.recordCount, header, parsed };
  }

  _applyTxnForBatch(header, buffer, baseOffset) {
    if (header.attrs & ATTR_CONTROL) {
      const marker = decodeControlRecord(header, buffer);
      if (!marker) return;
      const pid = marker.pid;
      if (marker.end === 'commit') {
        this.txnOpen.delete(pid);
      } else {
        const firstOffset = this.txnOpen.get(pid);
        if (firstOffset !== undefined) {
          this.txnAborted.push({ pid, firstOffset, lastOffset: baseOffset });
          this.txnOpen.delete(pid);
        } else {
          this.txnAborted.push({ pid, firstOffset: baseOffset, lastOffset: baseOffset });
        }
        if (this.txnAborted.length > 100000) this.txnAborted = this.txnAborted.slice(-50000);
      }
      this.txnDirty = true;
    } else if (header.attrs & ATTR_TRANSACTIONAL) {
      if (header.pid >= 0 && !this.txnOpen.has(header.pid)) {
        this.txnOpen.set(header.pid, baseOffset);
        this.txnDirty = true;
      }
    }
  }

  async rollSegment() {
    const nextBase = this.leo;
    const seg = await LogSegment.createNew(this.dir, nextBase, this.indexIntervalBytes);
    this.segments.push(seg);
    this._markDirty();
    return seg;
  }

  _findSegmentForOffset(offset) {
    let lo = 0;
    let hi = this.segments.length - 1;
    let best = -1;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (this.segments[mid].baseOffset <= offset) { best = mid; lo = mid + 1; }
      else hi = mid - 1;
    }
    return best;
  }

  async read(offset, options) {
    const opts = options || {};
    const maxBytes = opts.maxBytes === undefined ? 1048576 : opts.maxBytes;
    const maxRecords = opts.maxRecords === undefined ? 10000 : opts.maxRecords;
    const upTo = opts.upToExclusive === undefined ? MAX_I53 : opts.upToExclusive;
    if (this.closed) throw err(E.IO_ERROR, 'partition log closed');
    if (offset < this.logStartOffset) throw err(E.OFFSET_OUT_OF_RANGE, 'offset ' + offset + ' is before log start ' + this.logStartOffset);
    if (offset >= this.leo || offset >= upTo) {
      return { batches: [], nextOffset: offset, logEndOffset: this.leo };
    }
    let segIdx = this._findSegmentForOffset(offset);
    if (segIdx < 0) throw err(E.OFFSET_OUT_OF_RANGE, 'no segment for offset ' + offset);
    const batches = [];
    let totalBytes = 0;
    let totalRecords = 0;
    let nextOffset = offset;
    while (segIdx < this.segments.length) {
      const segment = this.segments[segIdx];
      if (segment.baseOffset > this.leo) break;
      let pos = 0;
      let currentOffset = segment.baseOffset;
      if (segIdx === this._findSegmentForOffset(offset) || offset > segment.baseOffset) {
        pos = segment.lookupPosition(offset);
        if (segment.indexEntries.length) {
          let anchorIdx = 0;
          for (let i = segment.indexEntries.length - 1; i >= 0; i--) {
            if (segment.indexEntries[i][1] <= pos) { anchorIdx = i; break; }
          }
          currentOffset = segment.indexEntries[anchorIdx][0];
        }
      }
      const window = new SegmentScanWindow(segment, pos);
      while (pos < segment.size && currentOffset < this.leo) {
        const header = await this._readHeaderAt(window, pos);
        if (!header) break;
        const batchEnd = pos + 4 + header.totalLen;
        if (batchEnd > segment.size) break;
        const batchBase = currentOffset;
        const batchCount = header.recordCount;
        if (offset >= batchBase + batchCount) {
          currentOffset = batchBase + batchCount;
          pos = batchEnd;
          continue;
        }
        if (upTo < MAX_I53 && batchBase + batchCount > upTo) break;
        await window.ensureRange(pos, batchEnd - pos);
        const raw = Buffer.from(window.buf.subarray(pos - window.bufStart, batchEnd - window.bufStart));
        batches.push({
          baseOffset: batchBase,
          recordCount: batchCount,
          buffer: raw,
          pid: header.pid,
          epoch: header.epoch,
          baseSeq: header.baseSeq,
          attrs: header.attrs,
          firstTimestamp: header.baseTimestamp
        });
        totalBytes += raw.length;
        totalRecords += batchCount;
        nextOffset = batchBase + batchCount;
        currentOffset = batchBase + batchCount;
        pos = batchEnd;
        if (totalRecords >= maxRecords || totalBytes >= maxBytes) {
          segIdx = this.segments.length;
          break;
        }
      }
      segIdx++;
    }
    return { batches, nextOffset: Math.max(nextOffset, offset), logEndOffset: this.leo };
  }

  async readTailEnvelopes(maxBytes) {
    let budget = 0;
    let startIdx = this.segments.length - 1;
    while (startIdx > 0) {
      const segSize = this.segments[startIdx].size;
      if (budget + segSize > maxBytes) break;
      budget += segSize;
      startIdx--;
    }
    const envelopes = [];
    for (let i = startIdx; i < this.segments.length; i++) {
      const segment = this.segments[i];
      const window = new SegmentScanWindow(segment, 0);
      let pos = 0;
      let currentOffset = segment.baseOffset;
      while (pos < segment.size) {
        const header = await this._readHeaderAt(window, pos);
        if (!header) break;
        const batchEnd = pos + 4 + header.totalLen;
        await window.ensureRange(pos, batchEnd - pos);
        const raw = Buffer.from(window.buf.subarray(pos - window.bufStart, batchEnd - window.bufStart));
        envelopes.push({ baseOffset: currentOffset, recordCount: header.recordCount, buffer: raw, pid: header.pid, epoch: header.epoch, baseSeq: header.baseSeq, attrs: header.attrs, firstTimestamp: header.baseTimestamp });
        currentOffset += header.recordCount;
        pos = batchEnd;
      }
    }
    return envelopes;
  }

  truncateTo(offset) {
    const run = this.appendChain.then(() => this._truncateToInner(offset));
    this.appendChain = run.catch(() => { });
    return run;
  }

  async _truncateToInner(offset) {
    const target = Math.min(offset, this.leo);
    if (target < this.logStartOffset) {
      await this.close();
      for (const seg of this.segments) await seg.destroy();
      this.segments = [];
      const seg = await LogSegment.createNew(this.dir, Math.max(target, this.logStartOffset), this.indexIntervalBytes);
      this.segments = [seg];
      this.leo = target;
      this.highWatermark = Math.min(this.highWatermark, this.leo);
      this._markDirty();
      return;
    }
    if (target === this.leo) return;
    let segIdx = this._findSegmentForOffset(target);
    if (segIdx < 0) return;
    const segment = this.segments[segIdx];
    let pos = segment.lookupPosition(target);
    let currentOffset = segment.baseOffset;
    if (segment.indexEntries.length) {
      for (let i = segment.indexEntries.length - 1; i >= 0; i--) {
        if (segment.indexEntries[i][0] <= target) { currentOffset = segment.indexEntries[i][0]; pos = segment.indexEntries[i][1]; break; }
      }
    }
    const window = new SegmentScanWindow(segment, pos);
    let boundaryPos = segment.size;
    let boundaryOffset = this.leo;
    while (pos < segment.size) {
      const header = await this._readHeaderAt(window, pos);
      if (!header) break;
      const batchEnd = pos + 4 + header.totalLen;
      const batchBase = currentOffset;
      const batchCount = header.recordCount;
      if (batchBase >= target) {
        boundaryPos = pos;
        boundaryOffset = batchBase;
        break;
      }
      if (batchBase + batchCount > target) {
        boundaryPos = batchEnd;
        boundaryOffset = batchBase + batchCount;
        break;
      }
      currentOffset = batchBase + batchCount;
      pos = batchEnd;
    }
    for (let i = this.segments.length - 1; i > segIdx; i--) {
      const seg = this.segments[i];
      this.segments.splice(i, 1);
      await seg.destroy();
    }
    if (boundaryOffset >= this.logStartOffset && boundaryPos <= segment.size) {
      if (boundaryPos === 0 && segIdx > 0) {
        this.segments.splice(segIdx, 1);
        await segment.destroy();
      } else if (boundaryPos < segment.size) {
        await segment.truncateFile(boundaryPos);
      }
    }
    this.leo = boundaryOffset;
    this.highWatermark = Math.min(this.highWatermark, this.leo);
    const newOpen = new Map();
    for (const [pid, firstOffset] of this.txnOpen) {
      if (firstOffset < this.leo) newOpen.set(pid, firstOffset);
    }
    this.txnOpen = newOpen;
    this.txnAborted = this.txnAborted.filter(a => a.lastOffset < this.leo);
    this.txnDirty = true;
    this._markDirty();
  }

  async recordOffsetForTimestamp(timestamp) {
    for (const segment of this.segments) {
      if (segment.largestTimestamp < timestamp) continue;
      const window = new SegmentScanWindow(segment, 0);
      let pos = 0;
      let currentOffset = segment.baseOffset;
      while (pos < segment.size) {
        const header = await this._readHeaderAt(window, pos);
        if (!header) break;
        const batchEnd = pos + 4 + header.totalLen;
        await window.ensureRange(pos, batchEnd - pos);
        try {
          const freshHeader = parseBatchHeader(window.buf, pos - window.bufStart);
          const parsed = parseBatchRecords(window.buf, freshHeader, {});
          for (const rec of parsed.records) {
            if (rec.timestamp >= timestamp) return currentOffset + rec.offsetDelta;
          }
        } catch (e) {
          break;
        }
        currentOffset += header.recordCount;
        pos = batchEnd;
      }
    }
    return this.leo;
  }

  sweep(now) {
    const run = this.appendChain.then(() => this._sweepInner(now));
    this.appendChain = run.catch(() => { });
    return run;
  }

  async _sweepInner(now) {
    const actions = { deletedSegments: 0, compactedSegments: 0, trimmedTxn: 0 };
    if (this.cleanupPolicy === 'compact') {
      const compacted = await this._compactClosedSegments();
      actions.compactedSegments = compacted;
    } else {
      let removed = 0;
      while (this.segments.length > 1) {
        const oldest = this.segments[0];
        if (this.retentionMs > 0 && oldest.largestTimestamp > 0 && now - oldest.largestTimestamp < this.retentionMs) break;
        this.segments.shift();
        await oldest.destroy();
        removed++;
        this.logStartOffset = this.segments[0].baseOffset;
        this._markDirty();
      }
      if (this.retentionBytes > 0) {
        let total = 0;
        for (const s of this.segments) total += s.size;
        while (this.segments.length > 1 && total - this.segments[0].size >= this.retentionBytes) {
          total -= this.segments[0].size;
          const oldest = this.segments.shift();
          await oldest.destroy();
          removed++;
          this.logStartOffset = this.segments[0].baseOffset;
          this._markDirty();
        }
      }
      actions.deletedSegments = removed;
    }
    const before = this.txnAborted.length;
    this.txnAborted = this.txnAborted.filter(a => a.lastOffset >= this.logStartOffset);
    if (this.txnAborted.length !== before) this.txnDirty = true;
    actions.trimmedTxn = before - this.txnAborted.length;
    return actions;
  }

  async _compactClosedSegments() {
    if (this.segments.length < 2) return 0;
    const closed = this.segments.slice(0, -1);
    const latestForKey = new Map();
    const scanSegment = async (segmentIndex, segment) => {
      const window = new SegmentScanWindow(segment, 0);
      let pos = 0;
      let batchIndex = 0;
      while (pos < segment.size) {
        const header = await this._readHeaderAt(window, pos);
        if (!header) break;
        const batchEnd = pos + 4 + header.totalLen;
        await window.ensureRange(pos, batchEnd - pos);
        if (!(header.attrs & ATTR_CONTROL)) {
          try {
            const freshHeader = parseBatchHeader(window.buf, pos - window.bufStart);
            const parsed = parseBatchRecords(window.buf, freshHeader, {});
            for (let ri = 0; ri < parsed.records.length; ri++) {
              const rec = parsed.records[ri];
              if (rec.key && rec.key.length > 0) {
                const keyBuf = Buffer.from(window.buf.subarray(rec.key.start, rec.key.start + rec.key.length));
                latestForKey.set(keyBuf.toString('hex'), { segmentIndex, batchIndex, recordIndex: ri });
              }
            }
          } catch (e) { }
        }
        pos = batchEnd;
        batchIndex++;
      }
    };
    for (let s = 0; s < closed.length; s++) await scanSegment(s, closed[s]);
    const active = this.segments[this.segments.length - 1];
    await scanSegment(this.segments.length - 1, active);
    let compactedCount = 0;
    for (let s = 0; s < closed.length; s++) {
      const segment = closed[s];
      const window = new SegmentScanWindow(segment, 0);
      let pos = 0;
      let currentOffset = segment.baseOffset;
      let batchIndex = 0;
      const kept = [];
      const keptOffsets = [];
      while (pos < segment.size) {
        const header = await this._readHeaderAt(window, pos);
        if (!header) break;
        const batchEnd = pos + 4 + header.totalLen;
        await window.ensureRange(pos, batchEnd - pos);
        let keep = false;
        if (header.attrs & ATTR_CONTROL) {
          keep = true;
        } else {
          try {
            const freshHeader = parseBatchHeader(window.buf, pos - window.bufStart);
            const parsed = parseBatchRecords(window.buf, freshHeader, {});
            for (let ri = 0; ri < parsed.records.length && !keep; ri++) {
              const rec = parsed.records[ri];
              if (!rec.key || rec.key.length === 0) continue;
              const keyHex = window.buf.subarray(rec.key.start, rec.key.start + rec.key.length).toString('hex');
              const latest = latestForKey.get(keyHex);
              if (latest && latest.segmentIndex === s && latest.batchIndex === batchIndex && latest.recordIndex === ri) { keep = true; }
            }
          } catch (e) {
            keep = true;
          }
        }
        if (keep) {
          kept.push(Buffer.from(window.buf.subarray(pos - window.bufStart, batchEnd - window.bufStart)));
          keptOffsets.push([currentOffset, pos]);
        }
        currentOffset += header.recordCount;
        pos = batchEnd;
        batchIndex++;
      }
      if (kept.length === 0 && segment.size > 0) {
        const idx = this.segments.indexOf(segment);
        if (idx >= 0) {
          this.segments.splice(idx, 1);
          await segment.destroy();
          this.logStartOffset = this.segments[0].baseOffset;
          this._markDirty();
          compactedCount++;
          continue;
        }
      }
      const totalKept = kept.reduce((a, b) => a + b.length, 0);
      if (totalKept === segment.size) continue;
      const tmpLog = segment.logPath + '.compact';
      const tmpIndex = segment.indexPath + '.compact';
      const logFd = await fsp.open(tmpLog, 'w');
      let writePos = 0;
      const newEntries = [];
      let lastIndexPos = 0;
      for (let i = 0; i < kept.length; i++) {
        await logFd.write(kept[i], 0, kept[i].length, writePos);
        if (i === 0 || writePos - lastIndexPos >= this.indexIntervalBytes) {
          newEntries.push([keptOffsets[i][0], writePos]);
          lastIndexPos = writePos;
        }
        writePos += kept[i].length;
      }
      await logFd.sync();
      await logFd.close();
      const indexBody = Buffer.alloc(INDEX_MAGIC.length + newEntries.length * INDEX_ENTRY_SIZE);
      INDEX_MAGIC.copy(indexBody, 0);
      for (let i = 0; i < newEntries.length; i++) {
        indexBody.writeBigInt64BE(BigInt(newEntries[i][0]), INDEX_MAGIC.length + i * INDEX_ENTRY_SIZE);
        indexBody.writeUInt32BE(newEntries[i][1], INDEX_MAGIC.length + i * INDEX_ENTRY_SIZE + 8);
      }
      const idxFd = await fsp.open(tmpIndex, 'w');
      await idxFd.writeFile(indexBody);
      await idxFd.sync();
      await idxFd.close();
      await segment.close();
      await fsp.rename(tmpLog, segment.logPath);
      await fsp.rename(tmpIndex, segment.indexPath);
      segment.size = writePos;
      segment.indexEntries = newEntries;
      segment.lastIndexPos = newEntries.length ? newEntries[newEntries.length - 1][1] : 0;
      segment.indexWritePos = INDEX_MAGIC.length + newEntries.length * INDEX_ENTRY_SIZE;
      segment.writeFd = await fsp.open(segment.logPath, 'r+');
      segment.readFd = null;
      segment.indexFd = await fsp.open(segment.indexPath, 'r+');
      this._markDirty();
      compactedCount++;
    }
    return compactedCount;
  }

  advanceHighWatermark(value) {
    const v = Math.min(value, this.leo);
    if (v > this.highWatermark) {
      this.highWatermark = v;
      this.stateDirty = true;
      return true;
    }
    return false;
  }

  recordEpoch(epoch, startOffset) {
    this.lastLeaderEpoch = epoch;
    if (this.epochCheckpoint.length && this.epochCheckpoint[this.epochCheckpoint.length - 1].epoch === epoch) {
      this.epochCheckpoint[this.epochCheckpoint.length - 1].startOffset = startOffset;
    } else {
      this.epochCheckpoint.push({ epoch, startOffset });
    }
    this.stateDirty = true;
  }

  endOffsetForEpoch(epoch) {
    let best = null;
    for (const entry of this.epochCheckpoint) {
      if (entry.epoch <= epoch) best = entry;
      else if (best) return best.startOffset;
    }
    if (!best) return this.logStartOffset;
    if (best === this.epochCheckpoint[this.epochCheckpoint.length - 1]) return this.leo;
    return best.startOffset;
  }

  _markDirty() {
    this.stateDirty = true;
    if (this.onDirty) this.onDirty(this);
  }

  async flushNow() {
    const active = this.segments[this.segments.length - 1];
    if (active) await active.flushNow();
  }

  async persistState() {
    const segments = {};
    for (const seg of this.segments) {
      segments[String(seg.baseOffset)] = { size: seg.size, largestTimestamp: seg.largestTimestamp };
    }
    const state = {
      topic: this.topic,
      partition: this.partition,
      highWatermark: this.highWatermark,
      logStartOffset: this.logStartOffset,
      logEndOffset: this.leo,
      lastLeaderEpoch: this.lastLeaderEpoch,
      epochCheckpoint: this.epochCheckpoint,
      segments,
      savedAt: nowMs()
    };
    await atomicWriteJson(this.statePath(), state);
    const epochLines = ['1', String(this.epochCheckpoint.length)];
    for (const entry of this.epochCheckpoint) epochLines.push(entry.epoch + ' ' + entry.startOffset);
    await atomicWriteBuffer(this.epochCheckpointPath(), Buffer.from(epochLines.join('\n') + '\n'));
    this.stateDirty = false;
  }

  async persistTxnState() {
    const open = {};
    for (const [pid, firstOffset] of this.txnOpen) open[String(pid)] = firstOffset;
    await atomicWriteJson(this.txnStatePath(), { open, aborted: this.txnAborted });
    this.txnDirty = false;
  }

  lastStableOffset() {
    let min = this.highWatermark;
    for (const firstOffset of this.txnOpen.values()) {
      if (firstOffset < min) min = firstOffset;
    }
    return min;
  }

  abortedTransactionsInRange(fromOffset, toOffset) {
    const out = [];
    for (const a of this.txnAborted) {
      if (a.lastOffset >= fromOffset && a.firstOffset < toOffset) out.push(a);
    }
    return out;
  }

  async close() {
    this.closed = true;
    for (const seg of this.segments) await seg.close();
  }

  async destroyAll() {
    for (const seg of this.segments) await seg.destroy();
    this.segments = [];
    for (const f of [this.statePath(), this.txnStatePath(), this.epochCheckpointPath()]) {
      try { await fsp.unlink(f); } catch (e) { }
    }
    try { await fsp.rm(this.dir, { recursive: true, force: true }); } catch (e) { }
  }

  describe() {
    return {
      topic: this.topic,
      partition: this.partition,
      logStartOffset: this.logStartOffset,
      logEndOffset: this.leo,
      highWatermark: this.highWatermark,
      lastStableOffset: this.lastStableOffset(),
      leaderEpoch: this.lastLeaderEpoch,
      segments: this.segments.map(s => ({ baseOffset: s.baseOffset, size: s.size, largestTimestamp: s.largestTimestamp })),
      bytes: this.segments.reduce((a, s) => a + s.size, 0),
      openTransactions: this.txnOpen.size,
      abortedTransactions: this.txnAborted.length
    };
  }
}

class LocalPartition {
  constructor(pm, topic, partition, log, producerState) {
    this.pm = pm;
    this.topic = topic;
    this.partition = partition;
    this.log = log;
    this.producerState = producerState;
    this.mode = 'closed';
    this.leaderEpoch = -1;
    this.leaderBrokerId = -1;
    this.minIsr = 1;
    this.hwWaiters = [];
    this.replicaLag = new Map();
    this.fetcherRunning = false;
    this.fetcherLeader = -1;
    this.isrProposeInFlight = false;
    this.lastIsrProposalMs = 0;
    this.eventListeners = new Map();
  }

  on(event, fn) {
    if (!this.eventListeners.has(event)) this.eventListeners.set(event, []);
    this.eventListeners.get(event).push(fn);
  }

  emit(event) {
    const listeners = this.eventListeners.get(event);
    if (!listeners) return;
    for (const fn of listeners) {
      try { fn(this); } catch (e) { }
    }
  }

  key() {
    return this.topic + ':' + this.partition;
  }

  isLeader() {
    return this.mode === 'leader';
  }

  currentHw() {
    return this.log.highWatermark;
  }
}

class PartitionManager {
  constructor(engine) {
    this.engine = engine;
    this.config = engine.config;
    this.log = engine.log;
    this.metrics = engine.metrics;
    this.selfId = engine.brokerId;
    this.partitions = new Map();
    this.topicsDir = path.join(engine.dataDir, 'topics');
    this.timers = engine.timers;
    this.dirtyLogs = new Set();
    this.isrSweepTimer = null;
    this.retentionSweepTimer = null;
    this.flushTimer = null;
    this.closed = false;
    this.reconcileChain = Promise.resolve();
    this.metricsMessagesIn = engine.metricsMessagesIn;
    this.metricsMessagesOut = engine.metricsMessagesOut;
    this.duplicateBatches = this.metrics.counter('duplicate_batches_total', 'duplicate idempotent batches detected', []);
  }

  async start() {
    await ensureDir(this.topicsDir);
    const policy = this.config.get('storage.fsyncPolicy');
    if (policy === 'interval') {
      this.flushTimer = this.timers.setInterval(() => {
        this._flushDirty().catch(e => this.log.error('flush sweep failed', { error: e.message }));
      }, this.config.get('storage.fsyncIntervalMs'));
    }
    this.isrSweepTimer = this.timers.setInterval(() => {
      this._isrSweep().catch(e => this.log.error('isr sweep failed', { error: e.message }));
    }, this.config.get('cluster.replica.isrCheckIntervalMs'));
    this.retentionSweepTimer = this.timers.setInterval(() => {
      this._retentionSweep().catch(e => this.log.error('retention sweep failed', { error: e.message }));
    }, this.config.get('storage.retentionCheckIntervalMs'));
  }

  async stop() {
    this.closed = true;
    if (this.flushTimer) this.timers.clearInterval(this.flushTimer);
    if (this.isrSweepTimer) this.timers.clearInterval(this.isrSweepTimer);
    if (this.retentionSweepTimer) this.timers.clearInterval(this.retentionSweepTimer);
    for (const p of this.partitions.values()) {
      for (const waiter of p.hwWaiters.splice(0)) {
        clearTimeout(waiter.timer);
        waiter.reject(err(E.SERVER_SHUTTING_DOWN, 'broker is shutting down'));
      }
    }
    await this._flushDirty();
    for (const p of this.partitions.values()) {
      await p.log.persistState().catch(e => this.log.error('partition state persist failed', { error: e.message }));
      await p.log.persistTxnState().catch(e => this.log.error('txn state persist failed', { error: e.message }));
      await p.producerState.close().catch(() => { });
      await p.log.close().catch(() => { });
    }
  }

  partitionKey(topic, partition) {
    return topic + ':' + partition;
  }

  getPartition(topic, partition) {
    return this.partitions.get(this.partitionKey(topic, partition)) || null;
  }

  onLogDirty(partitionLog) {
    this.dirtyLogs.add(partitionLog);
  }

  async _flushDirty() {
    const dirty = [...this.dirtyLogs];
    this.dirtyLogs.clear();
    for (const log of dirty) {
      await log.flushNow().catch(e => this.log.error('log flush failed', { topic: log.topic, partition: log.partition, error: e.message }));
      await log.persistState().catch(() => { });
      if (log.txnDirty) await log.persistTxnState().catch(() => { });
      const p = this.partitions.get(this.partitionKey(log.topic, log.partition));
      if (p && p.producerState.dirty) await p.producerState.flushNow().catch(() => { });
    }
  }

  async reconcileMetadata() {
    const run = async () => {
      const meta = this.engine.metaState;
      const desired = new Map();
      for (const entry of meta.topicPartitionsForBroker(this.selfId)) {
        desired.set(this.partitionKey(entry.topic, entry.partition), entry);
      }
      for (const [key, p] of [...this.partitions]) {
        if (!desired.has(key)) {
          this.log.info('removing local partition no longer assigned', { topic: p.topic, partition: p.partition });
          await this._closePartition(p, !desiredHasTopic(meta, p.topic));
          this.partitions.delete(key);
        }
      }
      for (const [key, entry] of desired) {
        let p = this.partitions.get(key);
        if (!p) {
          p = await this._openPartition(entry.topic, entry.partition, entry.configs);
          if (!p) continue;
          this.partitions.set(key, p);
        }
        if (!p.engineHooked) {
          p.engineHooked = true;
          const partitionKey = key;
          p.on('appended', () => this.engine.notifyPartitionEvent(partitionKey));
        }
        p.log.setTopicConfig(entry.configs);
        p.minIsr = entry.configs.minIsr || 1;
        const metaPart = entry.meta;
        if (metaPart.leader === this.selfId) {
          await this._becomeLeader(p, metaPart.leaderEpoch, metaPart.isr);
        } else {
          await this._becomeFollower(p, metaPart.leader, metaPart.leaderEpoch);
        }
      }
    };
    this.reconcileChain = this.reconcileChain.then(run).catch(e => {
      this.log.error('metadata reconcile failed', { error: e.message });
    });
    return this.reconcileChain;
  }

  async _openPartition(topic, partition, configs) {
    try {
      const dir = path.join(this.topicsDir, topic, String(partition));
      await ensureDir(dir);
      const log = new PartitionLog({
        topic,
        partition,
        dir,
        logger: this.log,
        segmentBytes: (configs && configs.segmentBytes) || this.config.get('storage.segmentBytes'),
        indexIntervalBytes: this.config.get('storage.indexIntervalBytes'),
        maxBatchBytes: this.config.get('storage.maxBatchBytes'),
        maxMessageBytes: (configs && configs.maxMessageBytes) || this.config.get('storage.maxMessageBytes'),
        maxRecordsPerBatch: this.config.get('storage.maxRecordsPerBatch'),
        retentionMs: configs ? configs.retentionMs : undefined,
        retentionBytes: configs ? configs.retentionBytes : undefined,
        cleanupPolicy: configs ? configs.cleanupPolicy : undefined,
        onDirty: pl => this.onLogDirty(pl)
      });
      await log.load();
      const producerState = new ProducerStateManager(path.join(dir, 'producer-state.jsonl'), this.log);
      await producerState.load();
      const p = new LocalPartition(this, topic, partition, log, producerState);
      return p;
    } catch (e) {
      this.log.error('failed to open partition', { topic, partition, error: e.message });
      return null;
    }
  }

  async _closePartition(p, destroyData) {
    for (const waiter of p.hwWaiters.splice(0)) {
      clearTimeout(waiter.timer);
      waiter.reject(err(E.NOT_LEADER, 'partition closed'));
    }
    p.mode = 'closed';
    if (destroyData) {
      await p.log.destroyAll().catch(e => this.log.error('partition destroy failed', { error: e.message }));
      await p.producerState.close().catch(() => { });
    } else {
      await p.log.persistState().catch(() => { });
      await p.log.persistTxnState().catch(() => { });
      await p.log.close().catch(() => { });
      await p.producerState.close().catch(() => { });
    }
  }

  async _becomeLeader(p, epoch, isr) {
    if (epoch > p.leaderEpoch) {
      p.leaderEpoch = epoch;
      p.log.recordEpoch(epoch, p.log.leo);
      if (p.producerState.producers.size === 0 && p.log.leo > 0) {
        try {
          this._rebuildProducerState(p);
        } catch (e) {
          this.log.warn('producer state rebuild failed', { topic: p.topic, partition: p.partition, error: e.message });
        }
      }
      p.replicaLag.clear();
      for (const brokerId of isr) {
        if (brokerId !== this.selfId) {
          p.replicaLag.set(brokerId, { leo: p.log.highWatermark, lastCaughtUpMs: nowMs(), lastFetchMs: 0 });
        }
      }
      this.log.info('became partition leader', { topic: p.topic, partition: p.partition, epoch, isr: isr.join(',') });
    }
    p.mode = 'leader';
    p.leaderBrokerId = this.selfId;
    p.log.persistState().catch(() => { });
    this.metricsPartitionsLeader(true);
  }

  _rebuildProducerState(p) {
    const envelopes = [];
    const scanPromise = p.log.readTailEnvelopes(4 * 1024 * 1024).then(tail => {
      envelopes.push(...tail);
      const latest = new Map();
      for (const env of envelopes) {
        if (env.pid >= 0 && env.baseSeq >= 0 && env.epoch >= 0) {
          latest.set(env.pid, { pid: env.pid, epoch: env.epoch, lastSeq: env.baseSeq + env.recordCount - 1, lastBaseOffset: env.baseOffset, lastBatchCount: env.recordCount });
        }
      }
      p.producerState.producers = latest;
      this.log.info('rebuilt producer state from log tail', { topic: p.topic, partition: p.partition, producers: latest.size });
    });
    return scanPromise;
  }

  async _becomeFollower(p, leaderBrokerId, epoch) {
    const wasLeader = p.mode === 'leader';
    if (epoch > p.leaderEpoch) {
      p.leaderEpoch = epoch;
      p.log.recordEpoch(epoch, p.log.leo);
    }
    if (wasLeader) {
      for (const waiter of p.hwWaiters.splice(0)) {
        clearTimeout(waiter.timer);
        waiter.reject(err(E.NOT_LEADER, 'leadership moved to broker ' + leaderBrokerId));
      }
      this.log.info('stepped down to follower', { topic: p.topic, partition: p.partition, leader: leaderBrokerId, epoch });
      this.metricsPartitionsLeader(false);
    }
    p.mode = 'follower';
    p.leaderBrokerId = leaderBrokerId;
    p.fetcherLeader = leaderBrokerId;
    if (leaderBrokerId > 0) this._ensureFetcher(p);
    p.log.persistState().catch(() => { });
  }

  metricsPartitionsLeader(isLeader) {
    const fn = this.metrics.gauge('partitions_leader_total', 'number of partitions led by this broker', []);
    fn([], this.partitionsLeaderCount());
  }

  partitionsLeaderCount() {
    let count = 0;
    for (const p of this.partitions.values()) if (p.mode === 'leader') count++;
    return count;
  }

  _ensureFetcher(p) {
    if (p.fetcherRunning || this.closed) return;
    p.fetcherRunning = true;
    this._runFetcher(p).catch(e => {
      this.log.error('fetcher crashed', { topic: p.topic, partition: p.partition, error: e.message });
    }).finally(() => {
      p.fetcherRunning = false;
    });
  }

  async _runFetcher(p) {
    const backoffMs = this.config.get('cluster.replica.fetchBackoffMs');
    while (!this.closed && p.mode === 'follower' && p.leaderBrokerId > 0) {
      const leaderId = p.leaderBrokerId;
      let waitMs = 25;
      try {
        const response = await this.engine.clusterBus.send(leaderId, API.REPLICA_FETCH, w => {
          w.string(p.topic).i32(p.partition).i32(this.selfId).i32(p.leaderEpoch).i64(p.log.leo).i32(this.config.get('storage.maxBatchBytes'));
        }, r => {
          const resp = {
            leaderEpoch: r.i32(),
            leaderBrokerId: r.i32(),
            leaderLeo: r.i64(),
            highWatermark: r.i64(),
            leaderLogStart: r.i64(),
            epochEndOffset: r.i64(),
            staleEpoch: r.u8() !== 0,
            offsetOutOfRange: r.u8() !== 0,
            batches: []
          };
          const batchCount = r.i32();
          for (let i = 0; i < batchCount; i++) {
            resp.batches.push({
              baseOffset: r.i64(),
              recordCount: r.i32(),
              attrs: r.i8(),
              pid: r.i64(),
              epoch: r.i32(),
              baseSeq: r.i32(),
              firstTimestamp: r.i64(),
              buffer: r.bytes(this.config.get('storage.maxBatchBytes') + 1024)
            });
          }
          return resp;
        }, this.config.get('network.requestTimeoutMs'));
        if (response.leaderEpoch > p.leaderEpoch) {
          if (response.staleEpoch && response.epochEndOffset >= 0) {
            this.log.info('truncating divergent log tail', { topic: p.topic, partition: p.partition, from: p.log.leo, to: response.epochEndOffset, oldEpoch: p.leaderEpoch, newEpoch: response.leaderEpoch });
            await p.log.truncateTo(response.epochEndOffset);
          }
          p.leaderEpoch = response.leaderEpoch;
          p.log.recordEpoch(p.leaderEpoch, p.log.leo);
        }
        p.leaderBrokerId = response.leaderBrokerId > 0 ? response.leaderBrokerId : p.leaderBrokerId;
        if (p.leaderBrokerId !== leaderId && p.leaderBrokerId !== this.selfId) {
          this.log.info('follower redirecting to new leader', { topic: p.topic, partition: p.partition, from: leaderId, to: p.leaderBrokerId });
        }
        if (response.offsetOutOfRange) {
          await p.log.truncateTo(response.leaderLogStart);
          p.log.recordEpoch(response.leaderEpoch, p.log.leo);
          waitMs = 100;
          continue;
        }
        for (const batch of response.batches) {
          if (batch.baseOffset !== p.log.leo) {
            if (batch.baseOffset > p.log.leo) break;
            await p.log.truncateTo(batch.baseOffset);
          }
          await p.log.appendBatch(batch.buffer, {});
          if (this.config.get('storage.fsyncPolicy') === 'always') {
            await p.log.flushNow();
          }
        }
        if (response.batches.length > 0) {
          p.log.advanceHighWatermark(Math.min(response.highWatermark, p.log.leo));
          p.emit('appended');
        } else {
          p.log.advanceHighWatermark(Math.min(response.highWatermark, p.log.leo));
        }
        waitMs = response.batches.length > 0 ? 0 : 100;
      } catch (e) {
        if (e.code === E.NOT_LEADER) {
          waitMs = 200;
        } else if (e.code === E.NOT_COORDINATOR || e.code === E.NETWORK_ERROR || e.code === E.REQUEST_TIMEOUT) {
          waitMs = 300;
        } else {
          this.log.warn('replica fetch error', { topic: p.topic, partition: p.partition, leader: leaderId, error: e.message });
          waitMs = 500;
        }
      }
      if (waitMs > 0) await sleep(waitMs);
    }
  }

  async handleProduce(topic, partition, buffer, options) {
    const p = this.getPartition(topic, partition);
    if (!p) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic or partition');
    if (p.mode !== 'leader') {
      throw err(E.NOT_LEADER, 'broker ' + this.selfId + ' is not the leader of ' + topic + ':' + partition);
    }
    const meta = this.engine.metaState.partitionRef(topic, partition);
    if (!meta) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic or partition');
    const header = parseBatchHeader(buffer, 0);
    if (!header) throw err(E.CORRUPT_MESSAGE, 'cannot parse batch');
    if (header.pid >= 0 && header.baseSeq >= 0) {
      const check = p.producerState.check(header.pid, header.epoch, header.baseSeq, header.recordCount);
      if (check.code === E.DUPLICATE_SEQUENCE) {
        this.duplicateBatches();
        return { duplicate: true, baseOffset: check.baseOffset, recordCount: header.recordCount };
      }
      if (check.code !== E.NONE) {
        throw err(check.code, check.message || 'producer sequence rejected');
      }
    }
    const metaPart = meta.part;
    if (options.acks === 'all' && metaPart.isr.length < p.minIsr) {
      throw err(E.NOT_ENOUGH_REPLICAS, 'insufficient in-sync replicas ' + metaPart.isr.length + ' < min.insync.replicas ' + p.minIsr);
    }
    const appendResult = await p.log.appendBatch(buffer, {});
    if (header.pid >= 0 && header.baseSeq >= 0) {
      p.producerState.update(header.pid, header.epoch, header.baseSeq, appendResult.baseOffset, header.recordCount);
    }
    if (this.config.get('storage.fsyncPolicy') === 'always') {
      await p.log.flushNow();
      await p.producerState.flushNow();
    } else if (this.config.get('storage.fsyncPolicy') === 'everyN') {
      this._everyNCounter = (this._everyNCounter || 0) + 1;
      if (this._everyNCounter >= this.config.get('storage.fsyncEveryN')) {
        this._everyNCounter = 0;
        await this._flushDirty();
      }
    }
    this.dirtyLogs.add(p.log);
    this.metricsMessagesIn(appendResult.recordCount);
    p.emit('appended');
    const endOffset = appendResult.baseOffset + appendResult.recordCount;
    if (options.acks === 'all') {
      this._recomputeHighWatermark(p);
      if (p.log.highWatermark >= endOffset) {
        return { baseOffset: appendResult.baseOffset, recordCount: appendResult.recordCount };
      }
      await this._waitForHighWatermark(p, endOffset, options.timeoutMs || this.config.get('network.requestTimeoutMs'));
    }
    return { baseOffset: appendResult.baseOffset, recordCount: appendResult.recordCount };
  }

  _waitForHighWatermark(p, endOffset, timeoutMs) {
    return new Promise((resolve, reject) => {
      const waiter = {
        endOffset,
        resolve,
        reject,
        timer: setTimeout(() => {
          const idx = p.hwWaiters.indexOf(waiter);
          if (idx >= 0) p.hwWaiters.splice(idx, 1);
          reject(err(E.REQUEST_TIMEOUT, 'replication did not reach required offset in time'));
        }, timeoutMs)
      };
      p.hwWaiters.push(waiter);
    });
  }

  _notifyHwWaiters(p) {
    const ready = [];
    const remaining = [];
    for (const waiter of p.hwWaiters) {
      if (p.log.highWatermark >= waiter.endOffset) ready.push(waiter);
      else remaining.push(waiter);
    }
    p.hwWaiters = remaining;
    for (const waiter of ready) {
      clearTimeout(waiter.timer);
      waiter.resolve();
    }
  }

  _recomputeHighWatermark(p) {
    if (p.mode !== 'leader') return false;
    const meta = this.engine.metaState.partitionRef(p.topic, p.partition);
    if (!meta) return false;
    let hw = p.log.leo;
    for (const brokerId of meta.part.isr) {
      if (brokerId === this.selfId) continue;
      const lag = p.replicaLag.get(brokerId);
      if (!lag) {
        hw = Math.min(hw, p.log.highWatermark);
      } else {
        hw = Math.min(hw, lag.leo);
      }
    }
    const advanced = p.log.advanceHighWatermark(hw);
    if (advanced) {
      this._notifyHwWaiters(p);
      p.emit('appended');
      this.dirtyLogs.add(p.log);
    }
    return advanced;
  }

  async handleReplicaFetch(topic, partition, followerId, followerEpoch, fetchOffset) {
    const p = this.getPartition(topic, partition);
    if (!p) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic or partition');
    if (p.mode !== 'leader') throw err(E.NOT_LEADER, 'not the leader of ' + topic + ':' + partition);
    const meta = this.engine.metaState.partitionRef(topic, partition);
    if (!meta) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic or partition');
    if (followerEpoch < p.leaderEpoch) {
      return {
        staleEpoch: true,
        leaderEpoch: p.leaderEpoch,
        leaderBrokerId: this.selfId,
        leaderLeo: p.log.leo,
        highWatermark: p.log.highWatermark,
        leaderLogStart: p.log.logStartOffset,
        epochEndOffset: p.log.endOffsetForEpoch(followerEpoch),
        batches: []
      };
    }
    if (followerEpoch > p.leaderEpoch) {
      throw err(E.NOT_LEADER, 'stale leader; a newer epoch ' + followerEpoch + ' exists');
    }
    const now = nowMs();
    let lag = p.replicaLag.get(followerId);
    if (!lag) {
      lag = { leo: p.log.highWatermark, lastCaughtUpMs: now, lastFetchMs: now };
      p.replicaLag.set(followerId, lag);
    }
    const wasCaughtUp = lag.leo >= p.log.leo;
    lag.leo = fetchOffset;
    lag.lastFetchMs = now;
    if (fetchOffset >= p.log.leo) lag.lastCaughtUpMs = now;
    else if (wasCaughtUp) lag.lastCaughtUpMs = now;
    if (fetchOffset < p.log.logStartOffset) {
      return {
        staleEpoch: false,
        leaderEpoch: p.leaderEpoch,
        leaderBrokerId: this.selfId,
        leaderLeo: p.log.leo,
        highWatermark: p.log.highWatermark,
        leaderLogStart: p.log.logStartOffset,
        epochEndOffset: -1,
        batches: [],
        offsetOutOfRange: true
      };
    }
    let batches = [];
    if (fetchOffset < p.log.leo) {
      const read = await p.log.read(fetchOffset, {
        maxBytes: this.config.get('storage.maxBatchBytes'),
        maxRecords: this.config.get('storage.maxRecordsPerBatch'),
        upToExclusive: MAX_I53
      });
      batches = read.batches;
    }
    this._recomputeHighWatermark(p);
    this.metricsMessagesOut(batches.reduce((a, b) => a + b.recordCount, 0));
    return {
      staleEpoch: false,
      leaderEpoch: p.leaderEpoch,
      leaderBrokerId: this.selfId,
      leaderLeo: p.log.leo,
      highWatermark: p.log.highWatermark,
      leaderLogStart: p.log.logStartOffset,
      epochEndOffset: -1,
      batches
    };
  }

  async _isrSweep() {
    const lagMaxMs = this.config.get('cluster.replica.lagMaxMs');
    const now = nowMs();
    for (const p of this.partitions.values()) {
      if (p.mode !== 'leader' || p.isrProposeInFlight) continue;
      if (now - p.lastIsrProposalMs < 2000) continue;
      const meta = this.engine.metaState.partitionRef(p.topic, p.partition);
      if (!meta) continue;
      const currentIsr = meta.part.isr;
      let newIsr = currentIsr.filter(brokerId => {
        if (brokerId === this.selfId) return true;
        const lag = p.replicaLag.get(brokerId);
        if (!lag) return false;
        return now - lag.lastCaughtUpMs <= lagMaxMs;
      });
      let propose = null;
      if (newIsr.length === 0) newIsr = [this.selfId];
      if (newIsr.length !== currentIsr.length) {
        this.log.warn('shrinking isr', { topic: p.topic, partition: p.partition, from: currentIsr.join(','), to: newIsr.join(',') });
        propose = newIsr;
      } else {
        const additions = [];
        for (const brokerId of meta.part.replicas) {
          if (currentIsr.includes(brokerId)) continue;
          const lag = p.replicaLag.get(brokerId);
          if (lag && now - lag.lastCaughtUpMs <= lagMaxMs) additions.push(brokerId);
        }
        if (additions.length) {
          propose = [...currentIsr, ...additions];
          this.log.info('expanding isr', { topic: p.topic, partition: p.partition, to: propose.join(',') });
        }
      }
      if (propose) {
        p.isrProposeInFlight = true;
        p.lastIsrProposalMs = now;
        this.engine.propose({
          op: 'updateIsr',
          topic: p.topic,
          partition: p.partition,
          leader: this.selfId,
          leaderEpoch: p.leaderEpoch,
          isr: propose
        }).then(() => {
          p.isrProposeInFlight = false;
        }).catch(e => {
          p.isrProposeInFlight = false;
          this.log.warn('isr proposal failed', { topic: p.topic, partition: p.partition, error: e.message });
        });
      }
    }
  }

  async _retentionSweep() {
    const now = nowMs();
    for (const p of this.partitions.values()) {
      try {
        const actions = await p.log.sweep(now);
        if (actions.deletedSegments || actions.compactedSegments) {
          this.log.info('retention sweep', { topic: p.topic, partition: p.partition, ...actions });
        }
        if (p.log.txnDirty) await p.log.persistTxnState();
        const producerJournal = p.producerState;
        if (producerJournal.journalBytes > 1024 * 1024) {
          await producerJournal.compactJournal();
        }
      } catch (e) {
        this.log.error('retention sweep failed for partition', { topic: p.topic, partition: p.partition, error: e.message });
      }
    }
  }

  async appendControlMarker(topic, partition, pid, producerEpoch, commit, timeoutMs) {
    const p = this.getPartition(topic, partition);
    if (!p || p.mode !== 'leader') throw err(E.NOT_LEADER, 'not the leader of ' + topic + ':' + partition);
    const markerRecord = {
      value: Buffer.concat([
        Buffer.from([0, commit ? 1 : 0]),
        (() => { const b = Buffer.alloc(8); b.writeBigInt64BE(BigInt(pid)); return b; })(),
        (() => { const b = Buffer.alloc(8); b.writeBigInt64BE(BigInt(nowMs())); return b; })()
      ])
    };
    const buffer = buildRecordBatch({
      attrs: ATTR_CONTROL,
      pid,
      epoch: producerEpoch,
      baseSeq: -1,
      baseTimestamp: nowMs(),
      records: [markerRecord]
    });
    const result = await p.log.appendBatch(buffer, {});
    const endOffset = result.baseOffset + 1;
    this._recomputeHighWatermark(p);
    if (p.log.highWatermark < endOffset) {
      await this._waitForHighWatermark(p, endOffset, timeoutMs || 10000);
    }
    p.emit('appended');
    return { baseOffset: result.baseOffset };
  }

  async sendMarkers(pid, producerEpoch, commit, partitions, timeoutMs) {
    const deadline = nowMs() + (timeoutMs || 60000);
    const pending = new Map();
    for (const tp of partitions) pending.set(tp.topic + ':' + tp.partition, tp);
    const sendOne = async tp => {
      const meta = this.engine.metaState.partitionRef(tp.topic, tp.partition);
      if (!meta || meta.part.leader <= 0) throw err(E.NOT_LEADER, 'no leader for ' + tp.topic + ':' + tp.partition);
      if (meta.part.leader === this.selfId) {
        await this.appendControlMarker(tp.topic, tp.partition, pid, producerEpoch, commit, Math.max(1000, deadline - nowMs()));
        return;
      }
      await this.engine.clusterBus.send(meta.part.leader, API.TXN_MARKER, w => {
        w.i64(pid).i32(producerEpoch).u8(commit ? 1 : 0).i32(1).string(tp.topic).i32(tp.partition);
      }, r => {
        const count = r.i32();
        for (let i = 0; i < count; i++) {
          const code = r.i16();
          const message = r.string();
          if (code !== E.NONE) throw err(code, message);
        }
        return { ok: true };
      }, Math.max(1000, Math.min(deadline - nowMs(), 15000)));
    };
    while (pending.size > 0 && nowMs() < deadline && !this.closed) {
      for (const [key, tp] of [...pending]) {
        try {
          await sendOne(tp);
          pending.delete(key);
        } catch (e) {
          if (e.code === E.NOT_LEADER || e.code === E.NETWORK_ERROR || e.code === E.REQUEST_TIMEOUT) {
            await sleep(300);
          } else {
            throw e;
          }
        }
      }
      if (pending.size > 0) await sleep(300);
    }
    if (pending.size > 0) {
      throw err(E.REQUEST_TIMEOUT, 'transaction markers were not delivered to all partitions');
    }
  }

  async fetchForConsumer(topic, partition, offset, options) {
    const p = this.getPartition(topic, partition);
    if (!p) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic or partition');
    if (p.mode !== 'leader') throw err(E.NOT_LEADER, 'not the leader of ' + topic + ':' + partition);
    if (offset < p.log.logStartOffset) {
      throw err(E.OFFSET_OUT_OF_RANGE, 'offset ' + offset + ' is before log start ' + p.log.logStartOffset);
    }
    let upTo = MAX_I53;
    if (options.isolationLevel === 1) {
      upTo = p.log.lastStableOffset();
    }
    const read = await p.log.read(offset, {
      maxBytes: options.maxBytes,
      maxRecords: options.maxRecords,
      upToExclusive: upTo
    });
    const aborted = options.isolationLevel === 1 ? p.log.abortedTransactionsInRange(offset, read.batches.length ? read.batches[read.batches.length - 1].baseOffset + read.batches[read.batches.length - 1].recordCount : offset) : [];
    this.metricsMessagesOut(read.batches.reduce((a, b) => a + b.recordCount, 0));
    return {
      batches: read.batches,
      highWatermark: p.log.highWatermark,
      lastStableOffset: p.log.lastStableOffset(),
      logStartOffset: p.log.logStartOffset,
      logEndOffset: p.log.leo,
      abortedTransactions: aborted
    };
  }

  partitionHasData(topic, partition, offset, isolationLevel) {
    const p = this.getPartition(topic, partition);
    if (!p || p.mode !== 'leader') return null;
    const limit = isolationLevel === 1 ? p.log.lastStableOffset() : p.log.leo;
    return offset < limit;
  }

  listLocalPartitions() {
    const out = [];
    for (const p of this.partitions.values()) {
      out.push({
        topic: p.topic,
        partition: p.partition,
        mode: p.mode,
        leaderEpoch: p.leaderEpoch,
        log: p.log.describe()
      });
    }
    return out;
  }

  async listOffsets(topic, partition, timestamp) {
    const p = this.getPartition(topic, partition);
    if (!p) {
      const meta = this.engine.metaState.partitionRef(topic, partition);
      if (meta && meta.part.leader > 0) {
        throw err(E.NOT_LEADER, 'broker ' + this.selfId + ' is not a replica of ' + topic + ':' + partition);
      }
      throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic or partition');
    }
    if (timestamp === TIMESTAMP_EARLIEST) return { offset: p.log.logStartOffset, timestamp: -1 };
    if (timestamp === TIMESTAMP_LATEST) return { offset: p.log.leo, timestamp: -1 };
    const offset = await p.log.recordOffsetForTimestamp(timestamp);
    return { offset, timestamp };
  }
}

function desiredHasTopic(meta, topic) {
  return meta.topics.has(topic);
}

class ClientConnection {
  constructor(server, socket) {
    this.server = server;
    this.engine = server.engine;
    this.socket = socket;
    this.id = randomToken(6);
    this.session = { authenticated: false, user: this.engine.anonymousUser() };
    this.decoder = new FrameDecoder(this.engine.config.get('network.maxFrameBytes'),
      frame => this._onFrame(frame),
      e => this.close(e.message));
    this.rateLimiter = new RateLimiter(
      this.engine.config.get('network.rateLimitPerConnectionPerSecond'),
      this.engine.config.get('network.rateLimitBurst'));
    this.waiters = new Set();
    this.inflight = 0;
    this.closed = false;
    this.lastActivity = nowMs();
    this.idleTimer = setInterval(() => {
      if (nowMs() - this.lastActivity > this.engine.config.get('network.idleTimeoutMs')) {
        this.close('idle timeout');
      }
    }, 30000);
    this.idleTimer.unref && this.idleTimer.unref();
  }

  close(reason) {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.idleTimer);
    for (const waiter of this.waiters) waiter.abort();
    this.waiters.clear();
    this.engine.cancelWaitersForConnection(this);
    try { this.socket.destroy(); } catch (e) { }
    this.server.removeConnection(this);
  }

  async send(apiKey, apiVersion, correlationId, payloadWriter, error) {
    if (this.closed) return;
    let body;
    if (error) {
      const w = new ByteWriter();
      w.i16(error.code).string(String(error.message || 'error'));
      body = w.toBuffer();
    } else {
      const w = new ByteWriter();
      w.i16(E.NONE);
      if (payloadWriter) await payloadWriter(w);
      body = w.toBuffer();
    }
    try {
      this.socket.write(encodeFrame(apiKey, apiVersion, correlationId, body));
    } catch (e) {
      this.close('write failed');
    }
  }

  async _onFrame(frame) {
    this.lastActivity = nowMs();
    if (frame.apiVersion !== PROTOCOL_VERSION) {
      this.send(frame.apiKey, PROTOCOL_VERSION, frame.correlationId, null, err(E.UNSUPPORTED_VERSION, 'unsupported api version ' + frame.apiVersion));
      return;
    }
    const securityEnabled = this.engine.config.get('security.enabled');
    if (securityEnabled && !this.session.authenticated && frame.apiKey !== API.HANDSHAKE) {
      this.send(frame.apiKey, frame.apiVersion, frame.correlationId, null, err(E.AUTHENTICATION_FAILED, 'authentication required'));
      return;
    }
    if (frame.apiKey >= 100) {
      this.send(frame.apiKey, frame.apiVersion, frame.correlationId, null, err(E.PROTOCOL_ERROR, 'cluster api on client port'));
      return;
    }
    if (this.inflight > this.engine.config.get('network.globalInflightLimit')) {
      this.send(frame.apiKey, frame.apiVersion, frame.correlationId, null, err(E.RATE_LIMITED, 'too many in-flight requests'));
      return;
    }
    if (!this.rateLimiter.tryRemove(1)) {
      const e = err(E.RATE_LIMITED, 'rate limit exceeded, retry in ' + this.rateLimiter.retryAfterMs(1) + 'ms');
      this.send(frame.apiKey, frame.apiVersion, frame.correlationId, null, e);
      return;
    }
    this.inflight++;
    const started = nowMs();
    try {
      const handler = this.engine.protocolHandlers[frame.apiKey];
      if (!handler) throw err(E.UNSUPPORTED_VERSION, 'unknown api key ' + frame.apiKey);
      const result = await handler(this, new ByteReader(frame.body));
      await this.send(frame.apiKey, frame.apiVersion, frame.correlationId, result ? result.write : null);
    } catch (e) {
      const error = e instanceof VistoError ? e : err(E.UNKNOWN_SERVER_ERROR, 'internal error: ' + e.message);
      if (this.engine.log && (!(e instanceof VistoError) || e.code === E.PROTOCOL_ERROR || e.code === E.CORRUPT_MESSAGE || e.code === E.INVALID_REQUEST)) {
        this.engine.log.warn('request failed', { api: API_NAMES[frame.apiKey] || frame.apiKey, clientId: this.clientId, error: e.message });
      }
      await this.send(frame.apiKey, frame.apiVersion, frame.correlationId, null, error);
    } finally {
      this.inflight--;
      this.engine.recordApiLatency(API_NAMES[frame.apiKey] || String(frame.apiKey), nowMs() - started);
    }
  }
}

class ClientServer {
  constructor(engine) {
    this.engine = engine;
    this.log = engine.log;
    this.connections = new Set();
    this.server = null;
    this.tlsOpts = engine.tlsOpts;
    this.totalConnections = 0;
  }

  async start() {
    const handler = socket => {
      if (this.connections.size >= this.engine.config.get('network.maxConnections')) {
        this.log.warn('rejecting connection: max connections reached', { max: this.engine.config.get('network.maxConnections') });
        socket.destroy();
        return;
      }
      const conn = new ClientConnection(this, socket);
      this.connections.add(conn);
      this.totalConnections++;
      this.engine.metricsConnections([], this.connections.size);
      this.engine.metricsConnectionsTotal();
      socket.on('data', chunk => {
        if (!conn.closed) conn.decoder.feed(chunk);
      });
      socket.on('error', () => conn.close('socket error'));
      socket.on('close', () => conn.close('socket closed'));
      socket.setNoDelay(true);
    };
    if (this.tlsOpts) {
      this.server = tls.createServer(this.tlsOpts, handler);
    } else {
      this.server = net.createServer(handler);
    }
    this.server.on('error', e => {
      this.log.error('client server error', { error: e.message });
    });
    await new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(this.engine.config.get('broker.port'), this.engine.config.get('broker.host'), () => {
        this.server.off('error', reject);
        resolve();
      });
    });
  }

  removeConnection(conn) {
    this.connections.delete(conn);
    this.engine.metricsConnections([], this.connections.size);
  }

  async stop() {
    for (const conn of [...this.connections]) conn.close('server stopping');
    if (this.server) {
      await new Promise(resolve => this.server.close(() => resolve()));
      this.server = null;
    }
  }
}

class BrokerEngine {
  constructor(config, logger) {
    this.config = config;
    this.log = logger;
    this.brokerId = config.get('broker.id');
    this.dataDir = path.resolve(config.get('storage.dataDir'));
    this.startedAtMs = 0;
    this.shutdownPromise = null;
    this.timers = new TimerRegistry();
    this.metrics = new MetricsRegistry('jaf_visto');
    this.metricsMessagesIn = this.metrics.counter('messages_in_total', 'total messages appended by this broker', []);
    this.metricsMessagesOut = this.metrics.counter('messages_out_total', 'total messages served to consumers and followers', []);
    this.metricsErrors = this.metrics.counter('errors_total', 'total request errors by type', ['type']);
    this.metricsConnections = this.metrics.gauge('connections_active', 'active client connections', []);
    this.metricsConnectionsTotal = this.metrics.counter('connections_total', 'total accepted client connections', []);
    this.metricsFetchWaiters = this.metrics.gauge('fetch_waiters_active', 'active long-poll fetch waiters', []);
    this.metricsLatency = this.metrics.histogram('request_latency_seconds', 'request latency', DEFAULT_LATENCY_BUCKETS, ['api']);
    this.metricsPartitions = this.metrics.gauge('partitions_total', 'local partitions', []);
    this.metricsHeap = this.metrics.gauge('memory_heap_bytes', 'v8 heap used', [], () => process.memoryUsage().heapUsed);
    this.metricsRss = this.metrics.gauge('memory_rss_bytes', 'process resident memory', [], () => process.memoryUsage().rss);
    this.metricsDiskUsed = this.metrics.gauge('disk_used_bytes', 'data directory usage', [], () => this.lastDiskSample ? this.lastDiskSample.usedBytes : 0);
    this.metricsDiskFree = this.metrics.gauge('disk_free_bytes', 'data directory free space', [], () => this.lastDiskSample ? this.lastDiskSample.freeBytes : 0);
    this.metricsUptime = this.metrics.gauge('uptime_seconds', 'broker uptime', [], () => this.startedAtMs ? (nowMs() - this.startedAtMs) / 1000 : 0);
    this.metricsIsController = this.metrics.gauge('is_controller', '1 when this broker is the raft controller', [], () => this.raft && this.raft.isLeader() ? 1 : 0);
    this.metaState = new MetadataState(config.get('cluster.clusterId'), config.topicDefaults());
    this.protocolHandlers = {};
    this.waitersByPartition = new Map();
    this.brokerLiveness = new Map();
    this.pidCounter = 0;
    this.pidCounterDirty = false;
    this.lastDiskSample = null;
    this.raft = null;
    this.clusterBus = null;
    this.partitionManager = null;
    this.groupCoordinator = null;
    this.txnCoordinator = null;
    this.clientServer = null;
    this.httpServer = null;
    this.registered = false;
    this.registrationTimer = null;
    this.heartbeatTimer = null;
    this.controllerSweepTimer = null;
    this.offsetsSweepTimer = null;
    this.diskSampleTimer = null;
    this.tlsOpts = null;
    this.running = false;
  }

  anonymousUser() {
    return { username: 'anonymous', roles: ['admin'], acls: [] };
  }

  recordApiLatency(api, ms) {
    this.metricsLatency([api], ms / 1000);
  }

  async start() {
    if (this.running) return;
    this.running = true;
    this.startedAtMs = nowMs();
    await ensureDir(this.dataDir);
    await ensureDir(path.join(this.dataDir, 'raft'));
    const brokerMetaFile = path.join(this.dataDir, 'broker-meta.json');
    let brokerMeta = await readJsonFile(brokerMetaFile);
    if (!brokerMeta) {
      brokerMeta = {
        brokerId: this.brokerId,
        clusterId: this.config.get('cluster.clusterId'),
        pidCounter: 0,
        createdAtMs: nowMs()
      };
      await atomicWriteJson(brokerMetaFile, brokerMeta);
    }
    if (brokerMeta.brokerId !== this.brokerId) {
      throw err(E.INVALID_CONFIG, 'data directory belongs to broker id ' + brokerMeta.brokerId + ' but config declares ' + this.brokerId);
    }
    this.pidCounter = brokerMeta.pidCounter || 0;
    this.pidLocalOffset = 100;
    this.brokerMetaFile = brokerMetaFile;
    if (this.config.get('security.tls.enabled')) {
      this.tlsOpts = {
        cert: fs.readFileSync(this.config.get('security.tls.certFile')),
        key: fs.readFileSync(this.config.get('security.tls.keyFile')),
        requestCert: this.config.get('security.tls.clientAuth'),
        rejectUnauthorized: false
      };
      if (this.config.get('security.tls.caFile')) {
        this.tlsOpts.ca = fs.readFileSync(this.config.get('security.tls.caFile'));
      }
    }
    const raftStore = new RaftLogStore(path.join(this.dataDir, 'raft', 'log.jsonl'), this.log);
    await raftStore.load();
    const peers = this.config.get('cluster.peers') || [];
    const voterIds = [this.brokerId, ...peers.map(p => p.id)].sort((a, b) => a - b);
    this.clusterBus = new ClusterBus({
      selfId: this.brokerId,
      clusterId: this.config.get('cluster.clusterId'),
      secret: this.config.get('security.enabled') ? this.config.get('security.clusterSecret') : '',
      bindHost: this.config.get('broker.clusterBindHost'),
      port: this.config.get('broker.clusterPort'),
      tlsOpts: this.tlsOpts,
      logger: this.log,
      maxFrameBytes: this.config.get('network.maxFrameBytes'),
      onFrame: (peerId, apiKey, reader) => this.handleClusterFrame(peerId, apiKey, reader),
      onPeerUp: peerId => {
        this.log.info('cluster peer connected', { peer: peerId });
      },
      onPeerDown: peerId => {
        this.log.info('cluster peer disconnected', { peer: peerId });
      },
      endpointResolver: peerId => this.resolveBrokerEndpoint(peerId)
    });
    await this.clusterBus.start();
    this.raft = new RaftNode({
      selfId: this.brokerId,
      voterIds,
      store: raftStore,
      sendRpc: (peerId, apiKey, writeBody, readResponse, timeoutMs) => this.clusterBus.send(peerId, apiKey, writeBody, readResponse, timeoutMs),
      logger: this.log,
      electionTimeoutMs: this.config.get('cluster.raft.electionTimeoutMs'),
      heartbeatMs: this.config.get('cluster.raft.heartbeatMs'),
      onApply: (cmd, index) => this.applyMetadataCommand(cmd, index),
      onLeadershipChange: (leaderId, term) => this.onLeadershipChange(leaderId, term)
    });
    this.partitionManager = new PartitionManager(this);
    await this.partitionManager.start();
    this.groupCoordinator = new GroupCoordinator({
      dataDir: this.dataDir,
      config: this.config,
      logger: this.log,
      timers: this.timers
    });
    await this.groupCoordinator.load();
    this.txnCoordinator = new TransactionCoordinator({
      dataDir: this.dataDir,
      config: this.config,
      logger: this.log,
      timers: this.timers,
      markerSender: (pid, epoch, commit, partitions, timeoutMs) => this.partitionManager.sendMarkers(pid, epoch, commit, partitions, timeoutMs),
      offsetMaterializer: (groupId, offsets) => this.materializeOffsets(groupId, offsets),
      pidAllocator: async () => this.allocatePid()
    });
    this.registerProtocolHandlers();
    await this.raft.start();
    await this.txnCoordinator.load();
    this.clientServer = new ClientServer(this);
    await this.clientServer.start();
    if (this.config.get('broker.httpPort') > 0) {
      this.httpServer = new HttpApiServer(this);
      await this.httpServer.start();
    }
    this.heartbeatTimer = this.timers.setInterval(() => {
      this.sendBrokerHeartbeat().catch(e => this.log.debug('broker heartbeat failed', { error: e.message }));
    }, this.config.get('cluster.brokerHeartbeatIntervalMs'));
    this.controllerSweepTimer = this.timers.setInterval(() => {
      this.controllerSweep().catch(e => this.log.error('controller sweep failed', { error: e.message }));
    }, 1000);
    this.offsetsSweepTimer = this.timers.setInterval(() => {
      this.groupCoordinator.sweepExpiredOffsets(nowMs()).catch(e => this.log.error('offset sweep failed', { error: e.message }));
    }, 60000);
    this.diskSampleTimer = this.timers.setInterval(() => {
      this.sampleDisk().catch(() => { });
    }, 10000);
    await this.sampleDisk();
    this.registrationLoop();
    this.log.info('broker started', {
      brokerId: this.brokerId,
      clientPort: this.config.get('broker.port'),
      clusterPort: this.config.get('broker.clusterPort'),
      httpPort: this.config.get('broker.httpPort'),
      dataDir: this.dataDir,
      voters: voterIds.join(',')
    });
  }

  async sampleDisk() {
    try {
      const stat = await fsp.statfs(this.dataDir);
      this.lastDiskSample = {
        usedBytes: Number(stat.blocks - stat.bfree) * Number(stat.bsize),
        freeBytes: Number(stat.bfree) * Number(stat.bsize),
        totalBytes: Number(stat.blocks) * Number(stat.bsize)
      };
    } catch (e) {
      this.lastDiskSample = null;
    }
  }

  resolveBrokerEndpoint(peerId) {
    const peers = this.config.get('cluster.peers') || [];
    for (const p of peers) {
      if (p.id === peerId) return { host: p.host, port: p.clusterPort };
    }
    const broker = this.metaState.brokers.get(peerId);
    if (broker) return { host: broker.host, port: broker.clusterPort };
    return null;
  }

  registrationLoop() {
    if (this.registrationTimer) this.timers.clearInterval(this.registrationTimer);
    const attempt = async () => {
      if (!this.running) return;
      if (this.registered) return;
      const controllerId = this.raft.leaderHint();
      if (controllerId == null) return;
      try {
        if (controllerId === this.brokerId) {
          await this.propose({
            op: 'registerBroker',
            broker: {
              id: this.brokerId,
              host: this.config.advertisedHost(),
              clientPort: this.config.get('broker.port'),
              clusterPort: this.config.get('broker.clusterPort'),
              httpPort: this.config.get('broker.httpPort')
            }
          });
          this.registered = true;
          this.log.info('broker registered with controller (self)', { brokerId: this.brokerId });
        } else {
          await this.clusterBus.send(controllerId, API.BROKER_REGISTER, w => {
            w.i32(this.brokerId).string(this.config.advertisedHost()).i32(this.config.get('broker.port')).i32(this.config.get('broker.clusterPort')).i32(this.config.get('broker.httpPort'));
          }, r => ({ ok: true }), 10000);
          this.log.info('broker registered with controller', { controllerId });
        }
        this.registered = true;
      } catch (e) {
        this.log.debug('registration retry', { error: e.message });
      }
    };
    attempt();
    this.registrationTimer = this.timers.setInterval(attempt, 1000);
  }

  onLeadershipChange(leaderId, term) {
    this.log.info('controller changed', { controller: leaderId === null ? 'none' : leaderId, term });
    if (leaderId === this.brokerId) {
      const now = nowMs();
      this.brokerLiveness.clear();
      for (const id of this.metaState.brokers.keys()) {
        if (id !== this.brokerId) this.brokerLiveness.set(id, now);
      }
    } else {
      this.brokerLiveness.clear();
      this.registered = false;
      this.registrationLoop();
    }
  }

  async sendBrokerHeartbeat() {
    if (!this.running) return;
    const controllerId = this.raft.leaderHint();
    if (controllerId == null || controllerId === this.brokerId) return;
    await this.clusterBus.send(controllerId, API.BROKER_HEARTBEAT, w => {
      w.i32(this.brokerId);
    }, () => ({ ok: true }), 5000);
  }

  aliveBrokerIds() {
    if (!this.raft || !this.raft.isLeader()) {
      const ids = new Set([this.brokerId]);
      for (const peerId of this.clusterBus.connectedPeers()) ids.add(peerId);
      return ids;
    }
    const sessionTimeout = this.config.get('cluster.brokerSessionTimeoutMs');
    const now = nowMs();
    const ids = new Set([this.brokerId]);
    for (const [id, lastSeen] of this.brokerLiveness) {
      if (now - lastSeen <= sessionTimeout) ids.add(id);
    }
    return ids;
  }

  async controllerSweep() {
    if (!this.raft || !this.raft.isLeader() || !this.running) return;
    const sessionTimeout = this.config.get('cluster.brokerSessionTimeoutMs');
    const now = nowMs();
    for (const [id, lastSeen] of this.brokerLiveness) {
      if (id === this.brokerId) continue;
      if (now - lastSeen > sessionTimeout) {
        this.brokerLiveness.delete(id);
        this.log.warn('broker considered dead', { broker: id, lastSeenMsAgo: now - lastSeen });
        await this.reassignPartitionsForDeadBroker(id);
      }
    }
    await this.electLeadersForUnavailablePartitions();
  }

  async reassignPartitionsForDeadBroker(deadBrokerId) {
    const alive = this.aliveBrokerIds();
    const unclean = this.config.get('cluster.uncleanLeaderElection');
    for (const topic of this.metaState.topics.values()) {
      for (let p = 0; p < topic.partitions.length; p++) {
        const part = topic.partitions[p];
        if (part.leader !== deadBrokerId) continue;
        let newIsr = part.isr.filter(id => alive.has(id));
        let newLeader = newIsr.length ? newIsr[0] : -1;
        if (newLeader === -1 && unclean) {
          const aliveReplica = part.replicas.find(id => alive.has(id));
          if (aliveReplica !== undefined) {
            newLeader = aliveReplica;
            newIsr = [aliveReplica];
          }
        }
        try {
          await this.propose({
            op: 'leaderAndIsr',
            topic: topic.name,
            partition: p,
            leader: newLeader,
            leaderEpoch: part.leaderEpoch + 1,
            isr: newIsr.length ? newIsr : part.isr
          });
          this.log.info('leader reassigned after broker failure', { topic: topic.name, partition: p, oldLeader: deadBrokerId, newLeader, epoch: part.leaderEpoch + 1 });
        } catch (e) {
          this.log.error('leader reassignment failed', { topic: topic.name, partition: p, error: e.message });
        }
      }
    }
  }

  async electLeadersForUnavailablePartitions() {
    const alive = this.aliveBrokerIds();
    const unclean = this.config.get('cluster.uncleanLeaderElection');
    for (const topic of this.metaState.topics.values()) {
      for (let p = 0; p < topic.partitions.length; p++) {
        const part = topic.partitions[p];
        if (part.leader !== -1) continue;
        const candidates = part.isr.filter(id => alive.has(id));
        let newLeader = candidates.length ? candidates[0] : -1;
        let newIsr = part.isr;
        if (newLeader === -1 && unclean) {
          const aliveReplica = part.replicas.find(id => alive.has(id));
          if (aliveReplica !== undefined) {
            newLeader = aliveReplica;
            newIsr = [aliveReplica];
          }
        }
        if (newLeader === -1) continue;
        try {
          await this.propose({
            op: 'leaderAndIsr',
            topic: topic.name,
            partition: p,
            leader: newLeader,
            leaderEpoch: part.leaderEpoch + 1,
            isr: newIsr
          });
        } catch (e) {
          this.log.debug('unavailable partition election failed', { topic: topic.name, partition: p, error: e.message });
        }
      }
    }
  }

  async applyMetadataCommand(cmd, index) {
    const result = this.metaState.apply(cmd);
    if (result.ok) {
      await this.partitionManager.reconcileMetadata();
    }
    this.log.debug('metadata applied', { index, op: cmd && cmd.op, ok: result.ok });
    return result;
  }

  async propose(cmd) {
    const check = this.metaState.validateCommand(cmd);
    if (!check.ok) {
      throw err(check.code, check.message);
    }
    if (this.raft.isLeader()) {
      return await this.raft.propose(cmd);
    }
    const controllerId = this.raft.leaderHint();
    if (controllerId == null) throw err(E.NOT_CONTROLLER, 'controller not elected yet');
    const response = await this.clusterBus.send(controllerId, API.RAFT_FORWARD, w => {
      w.string(JSON.stringify(cmd));
    }, r => {
      const resultJson = r.string();
      return resultJson ? JSON.parse(resultJson) : { ok: true };
    }, 15000);
    return response;
  }

  async handleClusterFrame(peerId, apiKey, reader) {
    switch (apiKey) {
      case API.RAFT_VOTE:
        return this.raft.handleVote(reader, peerId);
      case API.RAFT_APPEND:
        return this.raft.handleAppendEntries(reader, peerId);
      case API.RAFT_FORWARD: {
        const cmd = JSON.parse(reader.string());
        if (!this.raft.isLeader()) {
          const hint = this.raft.leaderHint();
          throw err(E.NOT_CONTROLLER, 'not the controller' + (hint != null ? ', controller is ' + hint : ''));
        }
        const result = await this.propose(cmd);
        return { write: w => { w.string(JSON.stringify(result)); } };
      }
      case API.REPLICA_FETCH: {
        const topic = reader.string();
        const partition = reader.i32();
        const followerId = reader.i32();
        const followerEpoch = reader.i32();
        const fetchOffset = reader.i64();
        reader.i32();
        const response = await this.partitionManager.handleReplicaFetch(topic, partition, followerId, followerEpoch, fetchOffset);
        return { write: w => this.writeReplicaFetchResponse(w, response) };
      }
      case API.TXN_MARKER: {
        const pid = reader.i64();
        const producerEpoch = reader.i32();
        const commit = reader.u8() !== 0;
        const count = reader.i32();
        const partitions = [];
        for (let i = 0; i < count; i++) {
          const topic = reader.string();
          const partition = reader.i32();
          partitions.push({ topic, partition });
        }
        return { write: async w => {
          w.i32(partitions.length);
          for (const tp of partitions) {
            try {
              await this.partitionManager.appendControlMarker(tp.topic, tp.partition, pid, producerEpoch, commit, 15000);
              w.i16(E.NONE).string('');
            } catch (e) {
              w.i16(e instanceof VistoError ? e.code : E.UNKNOWN_SERVER_ERROR).string(String(e.message || 'marker failed'));
            }
          }
        } };
      }
      case API.BROKER_REGISTER: {
        const brokerId = reader.i32();
        const host = reader.string();
        const clientPort = reader.i32();
        const clusterPort = reader.i32();
        const httpPort = reader.i32();
        if (brokerId !== peerId) throw err(E.INVALID_REQUEST, 'registration id mismatch');
        if (!this.raft.isLeader()) {
          const hint = this.raft.leaderHint();
          throw err(E.NOT_CONTROLLER, 'not the controller' + (hint != null ? ', controller is ' + hint : ''));
        }
        await this.propose({
          op: 'registerBroker',
          broker: { id: brokerId, host, clientPort, clusterPort, httpPort }
        });
        this.brokerLiveness.set(brokerId, nowMs());
        return { write: w => { w.i32(this.brokerId); } };
      }
      case API.BROKER_HEARTBEAT: {
        const brokerId = reader.i32();
        if (brokerId !== peerId) throw err(E.INVALID_REQUEST, 'heartbeat id mismatch');
        if (!this.raft.isLeader()) {
          const hint = this.raft.leaderHint();
          throw err(E.NOT_CONTROLLER, 'not the controller' + (hint != null ? ', controller is ' + hint : ''));
        }
        this.brokerLiveness.set(brokerId, nowMs());
        return { write: w => { w.i32(this.brokerId); } };
      }
      case API.CLUSTER_QUERY: {
        const op = reader.string();
        const payload = reader.string();
        const result = await this.handleClusterQuery(op, payload ? JSON.parse(payload) : {});
        return { write: w => { w.string(JSON.stringify(result)); } };
      }
      default:
        throw err(E.UNSUPPORTED_VERSION, 'unknown cluster api ' + apiKey);
    }
  }

  async handleClusterQuery(op, payload) {
    switch (op) {
      case 'groupList':
        return { groups: this.groupCoordinator.listGroups() };
      case 'groupDescribe':
        return { group: this.groupCoordinator.describeGroup(payload.groupId) };
      case 'offsets':
        return { offsets: await this.groupCoordinator.fetchOffsets(payload.groupId, payload.topicPartitions) };
      case 'txnList':
        return { transactions: this.txnCoordinator.listTransactions() };
      case 'txnDescribe':
        return { transaction: this.txnCoordinator.describeTransaction(payload.txnId) };
      case 'txnMaterialize':
        await this.groupCoordinator.commitOffsetsInternal(payload.groupId, payload.offsets);
        return { ok: true };
      case 'brokerStats':
        return this.collectLocalStats();
      default:
        throw err(E.INVALID_REQUEST, 'unknown cluster query ' + op);
    }
  }

  async materializeOffsets(groupId, offsets) {
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId === this.brokerId) {
      await this.groupCoordinator.commitOffsetsInternal(groupId, offsets);
      return;
    }
    await this.clusterBus.send(coordinatorId, API.CLUSTER_QUERY, w => {
      w.string('txnMaterialize').string(JSON.stringify({ groupId, offsets }));
    }, () => ({ ok: true }), 15000);
  }

  writeReplicaFetchResponse(w, response) {
    w.i32(response.leaderEpoch);
    w.i32(response.leaderBrokerId);
    w.i64(response.leaderLeo);
    w.i64(response.highWatermark);
    w.i64(response.leaderLogStart);
    w.i64(response.epochEndOffset);
    w.u8(response.staleEpoch ? 1 : 0);
    w.u8(response.offsetOutOfRange ? 1 : 0);
    w.i32(response.batches.length);
    for (const batch of response.batches) {
      w.i64(batch.baseOffset);
      w.i32(batch.recordCount);
      w.i8(batch.attrs);
      w.i64(batch.pid);
      w.i32(batch.epoch);
      w.i32(batch.baseSeq);
      w.i64(batch.firstTimestamp);
      w.bytes(batch.buffer, this.config.get('storage.maxBatchBytes') + 1024);
    }
  }

  coordinatorForGroupId(groupId) {
    const ids = this.metaState.sortedBrokerIds();
    if (!ids.length) return this.brokerId;
    return coordinatorIndexFor(groupId, ids);
  }

  coordinatorForTxnId(txnId) {
    const ids = this.metaState.sortedBrokerIds();
    if (!ids.length) return this.brokerId;
    return coordinatorIndexFor(txnId, ids);
  }

  async allocatePid() {
    if (this.pidLocalOffset === undefined) {
      this.pidLocalOffset = 0;
    }
    if (this.pidLocalOffset >= 100) {
      this.pidCounter += 200;
      this.pidLocalOffset = 0;
      await this.persistBrokerMeta();
    }
    this.pidLocalOffset += 1;
    this.pidCounterDirty = true;
    return this.brokerId * 1000000000 + this.pidCounter + this.pidLocalOffset;
  }

  async persistBrokerMeta() {
    if (!this.brokerMetaFile) return;
    await atomicWriteJson(this.brokerMetaFile, {
      brokerId: this.brokerId,
      clusterId: this.config.get('cluster.clusterId'),
      pidCounter: this.pidCounter,
      createdAtMs: this.startedAtMs
    });
    this.pidCounterDirty = false;
  }

  checkAcl(conn, op, topic) {
    const securityEnabled = this.config.get('security.enabled');
    if (!securityEnabled || !this.config.get('security.aclEnabled')) return;
    const user = conn.session.user;
    if (user.roles.includes('admin')) return;
    for (const aclEntry of user.acls || []) {
      if (aclEntry.topic === topic || aclEntry.topic === '*') {
        if ((aclEntry.ops || []).includes(op)) return;
      }
    }
    this.metricsErrors(['acl_denied']);
    throw err(E.ACL_DENIED, 'user ' + user.username + ' lacks ' + op + ' permission' + (topic ? ' on ' + topic : ''));
  }

  requireAdmin(conn) {
    const securityEnabled = this.config.get('security.enabled');
    if (!securityEnabled) return;
    const user = conn.session.user;
    if (user.roles.includes('admin')) return;
    this.metricsErrors(['acl_denied']);
    throw err(E.ACL_DENIED, 'operation requires admin role');
  }

  async shutdown(reason) {
    if (this.shutdownPromise) return this.shutdownPromise;
    const run = async () => {
      this.log.info('broker shutting down', { reason: reason || 'unknown' });
      this.running = false;
      if (this.registrationTimer) this.timers.clearInterval(this.registrationTimer);
      if (this.heartbeatTimer) this.timers.clearInterval(this.heartbeatTimer);
      if (this.controllerSweepTimer) this.timers.clearInterval(this.controllerSweepTimer);
      if (this.offsetsSweepTimer) this.timers.clearInterval(this.offsetsSweepTimer);
      if (this.diskSampleTimer) this.timers.clearInterval(this.diskSampleTimer);
      if (this.httpServer) await this.httpServer.stop();
      if (this.clientServer) await this.clientServer.stop();
      if (this.raft) {
        await this.raft.stop();
        if (this.raft.store) await this.raft.store.close();
      }
      if (this.partitionManager) await this.partitionManager.stop();
      if (this.groupCoordinator) await this.groupCoordinator.shutdown();
      if (this.txnCoordinator) await this.txnCoordinator.shutdown();
      if (this.clusterBus) await this.clusterBus.stop();
      await this.persistBrokerMeta().catch(() => { });
      this.timers.clearAll();
      this.log.info('broker stopped', { brokerId: this.brokerId });
      this.log.close();
    };
    this.shutdownPromise = run();
    return this.shutdownPromise;
  }

  cancelWaitersForConnection(conn) {
    for (const [key, waiters] of this.waitersByPartition) {
      for (const waiter of [...waiters]) {
        if (waiter.connection === conn) {
          waiters.delete(waiter);
          waiter.aborted = true;
          clearTimeout(waiter.timer);
        }
      }
      if (!waiters.size) this.waitersByPartition.delete(key);
    }
  }

  registerPartitionWaiter(partitionKey, waiter) {
    if (!this.waitersByPartition.has(partitionKey)) this.waitersByPartition.set(partitionKey, new Set());
    this.waitersByPartition.get(partitionKey).add(waiter);
  }

  notifyPartitionEvent(partitionKey) {
    const waiters = this.waitersByPartition.get(partitionKey);
    if (!waiters) return;
    for (const waiter of [...waiters]) {
      waiter.evaluate();
    }
  }

  collectLocalStats() {
    const partitions = this.partitionManager ? this.partitionManager.listLocalPartitions() : [];
    return {
      brokerId: this.brokerId,
      uptimeMs: this.startedAtMs ? nowMs() - this.startedAtMs : 0,
      version: VERSION,
      isController: !!(this.raft && this.raft.isLeader()),
      controllerId: this.raft ? this.raft.leaderHint() : null,
      connections: this.clientServer ? this.clientServer.connections.size : 0,
      totalConnections: this.clientServer ? this.clientServer.totalConnections : 0,
      topics: this.metaState.topics.size,
      partitions: partitions.length,
      leaderPartitions: partitions.filter(p => p.mode === 'leader').length,
      groups: this.groupCoordinator.groups.size,
      transactions: this.txnCoordinator.txns.size,
      memory: process.memoryUsage(),
      disk: this.lastDiskSample,
      partitionsDetail: partitions.map(p => ({
        topic: p.topic,
        partition: p.partition,
        mode: p.mode,
        leaderEpoch: p.leaderEpoch,
        logStartOffset: p.log.logStartOffset,
        logEndOffset: p.log.logEndOffset,
        highWatermark: p.log.highWatermark,
        lastStableOffset: p.log.lastStableOffset,
        bytes: p.log.bytes,
        segments: p.log.segments
      }))
    };
  }

  registerProtocolHandlers() {
    this.protocolHandlers[API.HANDSHAKE] = async (conn, r) => this.handleHandshake(conn, r);
    this.protocolHandlers[API.METADATA] = async (conn, r) => this.handleMetadata(conn, r);
    this.protocolHandlers[API.PRODUCE] = async (conn, r) => this.handleProduce(conn, r);
    this.protocolHandlers[API.FETCH] = async (conn, r) => this.handleFetch(conn, r);
    this.protocolHandlers[API.LIST_OFFSETS] = async (conn, r) => this.handleListOffsets(conn, r);
    this.protocolHandlers[API.OFFSET_COMMIT] = async (conn, r) => this.handleOffsetCommit(conn, r);
    this.protocolHandlers[API.OFFSET_FETCH] = async (conn, r) => this.handleOffsetFetch(conn, r);
    this.protocolHandlers[API.FIND_COORDINATOR] = async (conn, r) => this.handleFindCoordinator(conn, r);
    this.protocolHandlers[API.JOIN_GROUP] = async (conn, r) => this.handleJoinGroup(conn, r);
    this.protocolHandlers[API.SYNC_GROUP] = async (conn, r) => this.handleSyncGroup(conn, r);
    this.protocolHandlers[API.HEARTBEAT] = async (conn, r) => this.handleHeartbeat(conn, r);
    this.protocolHandlers[API.LEAVE_GROUP] = async (conn, r) => this.handleLeaveGroup(conn, r);
    this.protocolHandlers[API.CREATE_TOPICS] = async (conn, r) => this.handleCreateTopics(conn, r);
    this.protocolHandlers[API.DELETE_TOPICS] = async (conn, r) => this.handleDeleteTopics(conn, r);
    this.protocolHandlers[API.ALTER_TOPIC_CONFIG] = async (conn, r) => this.handleAlterTopicConfig(conn, r);
    this.protocolHandlers[API.CREATE_PARTITIONS] = async (conn, r) => this.handleCreatePartitions(conn, r);
    this.protocolHandlers[API.LIST_GROUPS] = async (conn, r) => this.handleListGroups(conn, r);
    this.protocolHandlers[API.DESCRIBE_GROUP] = async (conn, r) => this.handleDescribeGroup(conn, r);
    this.protocolHandlers[API.INIT_PRODUCER_ID] = async (conn, r) => this.handleInitProducerId(conn, r);
    this.protocolHandlers[API.ADD_PARTITIONS_TO_TXN] = async (conn, r) => this.handleAddPartitionsToTxn(conn, r);
    this.protocolHandlers[API.TXN_OFFSET_COMMIT] = async (conn, r) => this.handleTxnOffsetCommit(conn, r);
    this.protocolHandlers[API.END_TXN] = async (conn, r) => this.handleEndTxn(conn, r);
    this.protocolHandlers[API.DESCRIBE_TOPICS] = async (conn, r) => this.handleDescribeTopics(conn, r);
    this.protocolHandlers[API.SHUTDOWN] = async (conn, r) => this.handleShutdown(conn, r);
  }

  async handleHandshake(conn, r) {
    const protocolVersion = r.i16();
    const clientId = r.string() || 'unknown';
    const mechanism = r.i8();
    let username = null;
    let password = null;
    if (mechanism === 1) {
      username = r.string();
      password = r.string();
    }
    if (protocolVersion !== PROTOCOL_VERSION) throw err(E.UNSUPPORTED_VERSION, 'protocol version ' + protocolVersion + ' not supported');
    if (this.config.get('security.enabled')) {
      if (mechanism !== 1) throw err(E.AUTHENTICATION_FAILED, 'authentication required');
      const users = this.config.get('security.users') || [];
      const user = users.find(u => u.username === username);
      if (!user || !verifyPasswordHash(password || '', user.passwordHash)) {
        this.metricsErrors(['auth_failed']);
        throw err(E.AUTHENTICATION_FAILED, 'invalid credentials');
      }
      conn.session.user = { username: user.username, roles: user.roles || [], acls: user.acls || [] };
      conn.session.authenticated = true;
    } else if (mechanism === 1) {
      const users = this.config.get('security.users') || [];
      const user = users.find(u => u.username === username);
      if (!user || !verifyPasswordHash(password || '', user.passwordHash)) {
        throw err(E.AUTHENTICATION_FAILED, 'invalid credentials');
      }
      conn.session.user = { username: user.username, roles: user.roles || [], acls: user.acls || [] };
      conn.session.authenticated = true;
    }
    conn.clientId = clientId;
    return { write: w => {
      w.i32(this.brokerId).string(this.config.get('cluster.clusterId')).string(VERSION).i16(MIN_API_VERSION).i16(MAX_API_VERSION);
    } };
  }

  writeBrokerList(w, alive) {
    const brokers = [...this.metaState.brokers.values()];
    w.i32(brokers.length);
    for (const b of brokers) {
      w.i32(b.id).string(b.host).i32(b.clientPort);
    }
    w.i32(this.raft ? (this.raft.leaderHint() === null ? -1 : this.raft.leaderHint()) : -1);
    return brokers;
  }

  writeTopicMetadata(w, topicName, includeConfigs) {
    const topic = this.metaState.topics.get(topicName);
    if (!topic) {
      w.i16(E.UNKNOWN_TOPIC_OR_PARTITION).string('unknown topic ' + topicName).string(topicName).i32(0);
      if (includeConfigs) w.i32(0);
      return;
    }
    w.i16(E.NONE).string('');
    w.string(topic.name);
    w.i32(topic.partitions.length);
    for (const part of topic.partitions) {
      w.i16(E.NONE).string('');
      w.i32(part.replicas.length);
      for (const id of part.replicas) w.i32(id);
      w.i32(part.isr.length);
      for (const id of part.isr) w.i32(id);
      w.i32(part.leader);
      w.i32(part.leaderEpoch);
    }
    if (includeConfigs) {
      w.i32(Object.keys(topic.configs).length);
      for (const key of Object.keys(topic.configs)) {
        w.string(key).string(String(topic.configs[key]));
      }
    }
  }

  async handleMetadata(conn, r) {
    const topicCount = r.i32();
    const topics = [];
    for (let i = 0; i < topicCount; i++) topics.push(r.string());
    for (const t of topics) this.checkAcl(conn, 'describe', t);
    if (this.config.get('topicDefaults.autoCreate')) {
      for (const name of topics) {
        if (this.metaState.topics.has(name)) continue;
        try {
          this.checkAcl(conn, 'alter', '*');
          await this.propose({
            op: 'createTopic',
            name,
            numPartitions: this.config.get('topicDefaults.numPartitions'),
            replicationFactor: this.config.get('topicDefaults.replicationFactor'),
            configs: {}
          });
        } catch (e) { }
      }
    }
    return { write: w => {
      this.writeBrokerList(w);
      const list = topics.length ? topics : [...this.metaState.topics.keys()];
      w.i32(list.length);
      for (const t of list) this.writeTopicMetadata(w, t, false);
    } };
  }

  async handleDescribeTopics(conn, r) {
    const topicCount = r.i32();
    const topics = [];
    for (let i = 0; i < topicCount; i++) topics.push(r.string());
    for (const t of topics) this.checkAcl(conn, 'describe', t);
    return { write: w => {
      this.writeBrokerList(w);
      const list = topics.length ? topics : [...this.metaState.topics.keys()];
      w.i32(list.length);
      for (const t of list) this.writeTopicMetadata(w, t, true);
    } };
  }

  async handleProduce(conn, r) {
    const acksRaw = r.i16();
    const timeoutMs = r.i32();
    const pid = r.i64();
    const producerEpoch = r.i32();
    const transactional = r.u8() !== 0;
    const acks = acksRaw === 0 ? '0' : acksRaw === 1 ? '1' : 'all';
    if (acksRaw !== 0 && acksRaw !== 1 && acksRaw !== -1) throw err(E.INVALID_REQUEST, 'invalid acks value ' + acksRaw);
    const topicCount = r.i32();
    const requests = [];
    for (let i = 0; i < topicCount; i++) {
      const topic = r.string();
      const partitionCount = r.i32();
      for (let p = 0; p < partitionCount; p++) {
        const partition = r.i32();
        const baseSeq = r.i32();
        r.i32();
        const buffer = r.bytes(this.config.get('storage.maxBatchBytes'));
        requests.push({ topic, partition, baseSeq, buffer });
      }
    }
    for (const req of requests) {
      this.checkAcl(conn, 'write', req.topic);
    }
    const autoCreate = this.config.get('topicDefaults.autoCreate');
    if (autoCreate) {
      const missing = new Set();
      for (const req of requests) {
        if (!this.metaState.topics.has(req.topic)) missing.add(req.topic);
      }
      for (const name of missing) {
        try {
          await this.propose({
            op: 'createTopic',
            name,
            numPartitions: this.config.get('topicDefaults.numPartitions'),
            replicationFactor: this.config.get('topicDefaults.replicationFactor'),
            configs: {}
          });
        } catch (e) {
          if (e.code !== E.TOPIC_ALREADY_EXISTS) throw e;
        }
      }
    }
    const results = [];
    for (const req of requests) {
      try {
        if (transactional && !(parseBatchHeader(req.buffer, 0).attrs & ATTR_TRANSACTIONAL)) {
          const patched = Buffer.from(req.buffer);
          patched.writeUInt8(RECORD_BATCH_MAGIC, 8);
          patched.writeUInt8((patched.readUInt8(9) | ATTR_TRANSACTIONAL), 9);
          const bodyCrc = crc32c(patched, 8, patched.length);
          patched.writeUInt32BE(bodyCrc, 4);
          req.buffer = patched;
        }
        const result = await this.partitionManager.handleProduce(req.topic, req.partition, req.buffer, {
          acks,
          timeoutMs: Math.min(timeoutMs || 30000, this.config.get('network.requestTimeoutMs'))
        });
        results.push({ ...req, result, duplicate: !!result.duplicate });
      } catch (e) {
        this.metricsErrors([e instanceof VistoError ? String(e.code) : 'internal']);
        results.push({ ...req, error: e });
      }
    }
    const byTopic = new Map();
    for (const res of results) {
      if (!byTopic.has(res.topic)) byTopic.set(res.topic, []);
      byTopic.get(res.topic).push(res);
    }
    return { write: w => {
      w.i32(byTopic.size);
      for (const [topic, entries] of byTopic) {
        w.string(topic);
        w.i32(entries.length);
        for (const entry of entries) {
          w.i32(entry.partition);
          if (entry.error) {
            w.i16(entry.error instanceof VistoError ? entry.error.code : E.UNKNOWN_SERVER_ERROR);
            w.string(String(entry.error.message || 'produce failed'));
            w.i64(-1);
          } else if (entry.duplicate) {
            w.i16(E.DUPLICATE_SEQUENCE).string('duplicate batch, original offset returned');
            w.i64(entry.result.baseOffset);
          } else {
            w.i16(E.NONE).string('');
            w.i64(entry.result.baseOffset);
          }
        }
      }
    } };
  }

  async handleFetch(conn, r) {
    r.i32();
    const maxWaitMs = Math.max(0, Math.min(r.i32(), 30000));
    const minBytes = Math.max(1, r.i32());
    const maxBytes = Math.max(1, Math.min(r.i32(), this.config.get('storage.maxBatchBytes')));
    const isolationLevel = r.i8();
    const topicCount = r.i32();
    const requests = [];
    for (let i = 0; i < topicCount; i++) {
      const topic = r.string();
      const partitionCount = r.i32();
      for (let p = 0; p < partitionCount; p++) {
        const partition = r.i32();
        const offset = r.i64();
        const partitionMaxBytes = Math.max(1, Math.min(r.i32(), this.config.get('storage.maxBatchBytes')));
        requests.push({ topic, partition, offset, maxBytes: partitionMaxBytes });
      }
    }
    for (const req of requests) {
      this.checkAcl(conn, 'read', req.topic);
    }
    const buildResponse = async (requestsSubset) => {
      const byTopic = new Map();
      for (const req of requestsSubset) {
        if (!byTopic.has(req.topic)) byTopic.set(req.topic, []);
        byTopic.get(req.topic).push(req);
      }
      const w = new ByteWriter();
      w.i32(byTopic.size);
      for (const [topic, entries] of byTopic) {
        w.string(topic);
        w.i32(entries.length);
        for (const entry of entries) {
          w.i32(entry.partition);
          try {
            const result = await this.partitionManager.fetchForConsumer(entry.topic, entry.partition, entry.offset, {
              maxBytes: Math.min(entry.maxBytes, maxBytes),
              maxRecords: this.config.get('storage.maxRecordsPerBatch'),
              isolationLevel
            });
            w.i16(E.NONE).string('');
            w.i64(result.highWatermark);
            w.i64(result.lastStableOffset);
            w.i64(result.logStartOffset);
            w.i64(result.logEndOffset);
            w.i32(result.abortedTransactions.length);
            for (const a of result.abortedTransactions) {
              w.i64(a.pid).i64(a.firstOffset).i64(a.lastOffset);
            }
            w.i32(result.batches.length);
            for (const batch of result.batches) {
              w.i64(batch.baseOffset);
              w.i32(batch.recordCount);
              w.i8(batch.attrs);
              w.i64(batch.pid);
              w.i32(batch.epoch);
              w.i32(batch.baseSeq);
              w.i64(batch.firstTimestamp);
              w.bytes(batch.buffer, this.config.get('storage.maxBatchBytes') + 1024);
            }
          } catch (e) {
            w.i16(e instanceof VistoError ? e.code : E.UNKNOWN_SERVER_ERROR);
            w.string(String(e.message || 'fetch failed'));
            w.i64(-1).i64(-1).i64(-1).i64(-1).i32(0).i32(0);
          }
        }
      }
      return w;
    };
    const hasDataNow = requests.some(req => this.partitionManager.partitionHasData(req.topic, req.partition, req.offset, isolationLevel) === true);
    if (hasDataNow || maxWaitMs === 0) {
      const writer = await buildResponse(requests);
      return { write: w => { w.raw(writer.toBuffer()); } };
    }
    if (conn.waiters.size >= this.config.get('network.maxWaitersPerConnection')) {
      throw err(E.RATE_LIMITED, 'too many pending fetch requests on connection');
    }
    return await new Promise((resolve, reject) => {
      const waiter = {
        connection: conn,
        requests,
        minBytes,
        isolationLevel,
        maxBytes,
        aborted: false,
        settled: false,
        evaluate: async () => {
          if (waiter.settled || waiter.aborted) return;
          const hasData = waiter.requests.some(req => this.partitionManager.partitionHasData(req.topic, req.partition, req.offset, isolationLevel) === true);
          if (!hasData) return;
          waiter.settled = true;
          clearTimeout(waiter.timer);
          for (const req of waiter.requests) {
            this.unregisterPartitionWaiter(req.topic + ':' + req.partition, waiter);
          }
          conn.waiters.delete(waiter);
          this.metricsFetchWaiters([], conn.waiters.size);
          try {
            const writer = await buildResponse(waiter.requests);
            resolve({ write: w => { w.raw(writer.toBuffer()); } });
          } catch (e) {
            reject(e);
          }
        },
        abort: () => {
          if (waiter.settled) return;
          waiter.settled = true;
          clearTimeout(waiter.timer);
          conn.waiters.delete(waiter);
        }
      };
      waiter.timer = setTimeout(async () => {
        if (waiter.settled || waiter.aborted) return;
        waiter.settled = true;
        for (const req of waiter.requests) {
          this.unregisterPartitionWaiter(req.topic + ':' + req.partition, waiter);
        }
        conn.waiters.delete(waiter);
        this.metricsFetchWaiters([], conn.waiters.size);
        try {
          const writer = await buildResponse(waiter.requests);
          resolve({ write: w => { w.raw(writer.toBuffer()); } });
        } catch (e) {
          reject(e);
        }
      }, maxWaitMs);
      conn.waiters.add(waiter);
      this.metricsFetchWaiters([], conn.waiters.size);
      for (const req of requests) {
        this.registerPartitionWaiter(req.topic + ':' + req.partition, waiter);
      }
    });
  }

  unregisterPartitionWaiter(partitionKey, waiter) {
    const waiters = this.waitersByPartition.get(partitionKey);
    if (!waiters) return;
    waiters.delete(waiter);
    if (!waiters.size) this.waitersByPartition.delete(partitionKey);
  }

  async handleListOffsets(conn, r) {
    const requestCount = r.i32();
    const requests = [];
    for (let i = 0; i < requestCount; i++) {
      const topic = r.string();
      const partition = r.i32();
      const timestamp = r.i64();
      requests.push({ topic, partition, timestamp });
    }
    for (const req of requests) this.checkAcl(conn, 'describe', req.topic);
    const results = [];
    for (const req of requests) {
      try {
        const result = await this.partitionManager.listOffsets(req.topic, req.partition, req.timestamp);
        results.push({ ...req, result });
      } catch (e) {
        results.push({ ...req, error: e });
      }
    }
    return { write: w => {
      w.i32(results.length);
      for (const res of results) {
        w.string(res.topic).i32(res.partition);
        if (res.error) {
          w.i16(res.error instanceof VistoError ? res.error.code : E.UNKNOWN_SERVER_ERROR).string(String(res.error.message || 'error'));
          w.i64(-1).i64(-1);
        } else {
          w.i16(E.NONE).string('');
          w.i64(res.result.offset).i64(res.result.timestamp);
        }
      }
    } };
  }

  async handleOffsetCommit(conn, r) {
    const groupId = r.string();
    const generation = r.i32();
    const memberId = r.string();
    const count = r.i32();
    const offsets = [];
    for (let i = 0; i < count; i++) {
      const topic = r.string();
      const partition = r.i32();
      const offset = r.i64();
      const metadata = r.string();
      offsets.push({ topic, partition, offset, metadata });
    }
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'group coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    await this.groupCoordinator.commit({ groupId, generation, memberId, offsets });
    return { write: () => { } };
  }

  async handleOffsetFetch(conn, r) {
    const groupId = r.string();
    const topicCount = r.i32();
    const topicPartitions = [];
    for (let i = 0; i < topicCount; i++) {
      const topic = r.string();
      const partitionCount = r.i32();
      for (let p = 0; p < partitionCount; p++) {
        topicPartitions.push({ topic, partition: r.i32() });
      }
    }
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'group coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    const offsets = await this.groupCoordinator.fetchOffsets(groupId, topicPartitions);
    return { write: w => {
      w.i32(topicPartitions.length);
      for (const tp of topicPartitions) {
        const entry = offsets[tp.topic + ':' + tp.partition];
        w.string(tp.topic).i32(tp.partition);
        w.i64(entry ? entry.offset : -1);
        w.string(entry ? entry.metadata : '');
      }
    } };
  }

  async handleFindCoordinator(conn, r) {
    const type = r.i8();
    const key = r.string();
    if (type !== 0 && type !== 1) throw err(E.INVALID_REQUEST, 'coordinator type must be 0 (group) or 1 (transaction)');
    const coordinatorId = type === 0 ? this.coordinatorForGroupId(key) : this.coordinatorForTxnId(key);
    const broker = this.metaState.brokers.get(coordinatorId);
    if (!broker) throw err(E.NOT_COORDINATOR, 'coordinator broker not registered yet');
    return { write: w => {
      w.i32(broker.id).string(broker.host).i32(broker.clientPort);
    } };
  }

  async handleJoinGroup(conn, r) {
    const groupId = r.string();
    const memberId = r.string();
    const clientId = r.string();
    const sessionTimeoutMs = r.i32();
    const rebalanceTimeoutMs = r.i32();
    const generation = r.i32();
    const protocolType = r.string();
    const protocolCount = r.i32();
    const protocols = [];
    for (let i = 0; i < protocolCount; i++) {
      const name = r.string();
      const subCount = r.i32();
      const subscription = [];
      for (let s = 0; s < subCount; s++) subscription.push(r.string());
      protocols.push({ name, subscription });
    }
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'group coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    const response = await this.groupCoordinator.join({
      groupId, memberId, clientId, sessionTimeoutMs, rebalanceTimeoutMs, generation, protocolType, protocols
    });
    return { write: w => {
      w.i32(response.generation);
      w.string(response.protocolName);
      w.string(response.leaderId);
      w.string(response.memberId);
      w.u8(response.isLeader ? 1 : 0);
      w.i32(response.members.length);
      for (const m of response.members) {
        w.string(m.memberId);
        w.string(m.clientId);
        w.i32(m.subscription.length);
        for (const t of m.subscription) w.string(t);
      }
    } };
  }

  async handleSyncGroup(conn, r) {
    const groupId = r.string();
    const generation = r.i32();
    const memberId = r.string();
    const assignmentCount = r.i32();
    const assignments = [];
    for (let i = 0; i < assignmentCount; i++) {
      const targetMemberId = r.string();
      const tpCount = r.i32();
      const assignment = [];
      for (let t = 0; t < tpCount; t++) {
        assignment.push({ topic: r.string(), partition: r.i32() });
      }
      assignments.push({ memberId: targetMemberId, assignment });
    }
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'group coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    const response = await this.groupCoordinator.sync({ groupId, generation, memberId, assignments });
    return { write: w => {
      w.i32(response.assignment.length);
      for (const tp of response.assignment) {
        w.string(tp.topic).i32(tp.partition);
      }
    } };
  }

  async handleHeartbeat(conn, r) {
    const groupId = r.string();
    const generation = r.i32();
    const memberId = r.string();
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'group coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    await this.groupCoordinator.heartbeat({ groupId, generation, memberId });
    return { write: () => { } };
  }

  async handleLeaveGroup(conn, r) {
    const groupId = r.string();
    const memberId = r.string();
    const coordinatorId = this.coordinatorForGroupId(groupId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'group coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    await this.groupCoordinator.leave({ groupId, memberId });
    return { write: () => { } };
  }

  async handleCreateTopics(conn, r) {
    const count = r.i32();
    const topics = [];
    for (let i = 0; i < count; i++) {
      const name = r.string();
      const numPartitions = r.i32();
      const replicationFactor = r.i16();
      const configCount = r.i32();
      const configs = {};
      for (let c = 0; c < configCount; c++) {
        const key = r.string();
        const value = r.string();
        configs[key] = parseScalar(value);
      }
      topics.push({ name, numPartitions, replicationFactor, configs });
    }
    const validateOnly = r.u8() !== 0;
    r.i32();
    for (const t of topics) {
      this.checkAcl(conn, 'alter', '*');
    }
    const results = [];
    for (const t of topics) {
      try {
        if (validateOnly) {
          const check = this.metaState.validateCommand({ op: 'createTopic', name: t.name, numPartitions: t.numPartitions, replicationFactor: t.replicationFactor, configs: t.configs });
          if (!check.ok) throw err(check.code, check.message);
        } else {
          const result = await this.propose({
            op: 'createTopic',
            name: t.name,
            numPartitions: t.numPartitions,
            replicationFactor: t.replicationFactor,
            configs: t.configs
          });
          if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'create failed');
        }
        results.push({ name: t.name, error: null });
      } catch (e) {
        results.push({ name: t.name, error: e });
      }
    }
    return { write: w => {
      w.i32(results.length);
      for (const res of results) {
        w.string(res.name);
        w.i16(res.error ? (res.error instanceof VistoError ? res.error.code : E.UNKNOWN_SERVER_ERROR) : E.NONE);
        w.string(res.error ? String(res.error.message || 'error') : '');
      }
    } };
  }

  async handleDeleteTopics(conn, r) {
    const count = r.i32();
    const names = [];
    for (let i = 0; i < count; i++) names.push(r.string());
    r.i32();
    for (const name of names) {
      if (this.metaState.topics.has(name)) this.checkAcl(conn, 'alter', name);
      else this.requireAdmin(conn);
    }
    const results = [];
    for (const name of names) {
      try {
        const result = await this.propose({ op: 'deleteTopic', name });
        if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'delete failed');
        results.push({ name, error: null });
      } catch (e) {
        results.push({ name, error: e });
      }
    }
    return { write: w => {
      w.i32(results.length);
      for (const res of results) {
        w.string(res.name);
        w.i16(res.error ? (res.error instanceof VistoError ? res.error.code : E.UNKNOWN_SERVER_ERROR) : E.NONE);
        w.string(res.error ? String(res.error.message || 'error') : '');
      }
    } };
  }

  async handleAlterTopicConfig(conn, r) {
    const topic = r.string();
    const configCount = r.i32();
    const configs = {};
    for (let i = 0; i < configCount; i++) {
      const key = r.string();
      const value = r.string();
      configs[key] = parseScalar(value);
    }
    this.checkAcl(conn, 'alter', topic);
    const result = await this.propose({ op: 'alterTopicConfig', name: topic, configs });
    if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'alter failed');
    return { write: w => { w.i32(Object.keys(configs).length); for (const k of Object.keys(configs)) w.string(k).string(String(configs[k])); } };
  }

  async handleCreatePartitions(conn, r) {
    const topic = r.string();
    const count = r.i32();
    this.checkAcl(conn, 'alter', topic);
    const result = await this.propose({ op: 'createPartitions', name: topic, count });
    if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'create partitions failed');
    return { write: w => { w.i32(count); } };
  }

  async handleListGroups(conn, r) {
    const groups = [];
    for (const brokerId of this.metaState.sortedBrokerIds()) {
      if (brokerId === this.brokerId) {
        groups.push(...this.groupCoordinator.listGroups().map(g => ({ ...g, coordinator: this.brokerId })));
        continue;
      }
      try {
        const response = await this.clusterBus.send(brokerId, API.CLUSTER_QUERY, w => {
          w.string('groupList').string('');
        }, rr => JSON.parse(rr.string()), 3000);
        groups.push(...(response.groups || []).map(g => ({ ...g, coordinator: brokerId })));
      } catch (e) {
        groups.push({ groupId: 'unreachable-broker-' + brokerId, error: 'broker ' + brokerId + ' unreachable' });
      }
    }
    return { write: w => {
      w.i32(groups.length);
      for (const g of groups) {
        w.string(g.groupId).string(g.protocolType || '').string(g.state || 'UNKNOWN').i32(g.members || 0).i32(g.coordinator === undefined ? -1 : g.coordinator);
      }
    } };
  }

  async handleDescribeGroup(conn, r) {
    const groupId = r.string();
    const coordinatorId = this.coordinatorForGroupId(groupId);
    let described = null;
    if (coordinatorId === this.brokerId) {
      described = this.groupCoordinator.describeGroup(groupId);
    } else {
      try {
        const response = await this.clusterBus.send(coordinatorId, API.CLUSTER_QUERY, w => {
          w.string('groupDescribe').string(JSON.stringify({ groupId }));
        }, rr => JSON.parse(rr.string()), 5000);
        described = response.group;
      } catch (e) {
        throw err(E.NOT_COORDINATOR, 'coordinator broker ' + coordinatorId + ' unreachable');
      }
    }
    if (!described) throw err(E.UNKNOWN_MEMBER_ID, 'unknown group ' + groupId);
    return { write: w => {
      w.string(described.state);
      w.string(described.protocolType || '');
      w.string(described.protocol || '');
      w.i32(described.generation);
      w.i32(described.members.length);
      for (const m of described.members) {
        w.string(m.memberId).string(m.clientId);
        w.i32(m.subscription.length);
        for (const t of m.subscription) w.string(t);
        w.i32(m.assignment.length);
        for (const tp of m.assignment) w.string(tp.topic).i32(tp.partition);
      }
      w.i32(described.committedOffsets.length);
      for (const o of described.committedOffsets) {
        w.string(o.topic).i32(o.partition).i64(o.offset).string(o.metadata);
      }
    } };
  }

  async handleInitProducerId(conn, r) {
    const transactionalId = r.string();
    const txnTimeoutMs = r.i32();
    if (transactionalId === null) {
      const pid = await this.allocatePid();
      return { write: w => { w.i64(pid).i32(0); } };
    }
    const coordinatorId = this.coordinatorForTxnId(transactionalId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'transaction coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    const result = await this.txnCoordinator.initProducerId(transactionalId, txnTimeoutMs);
    return { write: w => { w.i64(result.pid).i32(result.epoch); } };
  }

  async handleAddPartitionsToTxn(conn, r) {
    const txnId = r.string();
    const pid = r.i64();
    const epoch = r.i32();
    const count = r.i32();
    const partitions = [];
    for (let i = 0; i < count; i++) {
      partitions.push({ topic: r.string(), partition: r.i32() });
    }
    const coordinatorId = this.coordinatorForTxnId(txnId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'transaction coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    await this.txnCoordinator.addPartitions(txnId, pid, epoch, partitions);
    return { write: () => { } };
  }

  async handleTxnOffsetCommit(conn, r) {
    const txnId = r.string();
    const pid = r.i64();
    const epoch = r.i32();
    const groupId = r.string();
    const generation = r.i32();
    const memberId = r.string();
    const count = r.i32();
    const offsets = [];
    for (let i = 0; i < count; i++) {
      offsets.push({ topic: r.string(), partition: r.i32(), offset: r.i64(), metadata: r.string() });
    }
    const coordinatorId = this.coordinatorForTxnId(txnId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'transaction coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    const groupCoordinatorId = this.coordinatorForGroupId(groupId);
    if (groupCoordinatorId === this.brokerId) {
      const group = this.groupCoordinator.groups.get(groupId);
      if (group && group.members.size > 0) {
        this.groupCoordinator._validateMemberForCommit(group, { generation, memberId });
      }
    }
    await this.txnCoordinator.storePendingOffsets(txnId, pid, epoch, { groupId, generation, memberId, offsets });
    return { write: () => { } };
  }

  async handleEndTxn(conn, r) {
    const txnId = r.string();
    const pid = r.i64();
    const epoch = r.i32();
    const commit = r.u8() !== 0;
    const coordinatorId = this.coordinatorForTxnId(txnId);
    if (coordinatorId !== this.brokerId) {
      throw err(E.NOT_COORDINATOR, 'transaction coordinator is broker ' + coordinatorId, { coordinatorId });
    }
    await this.txnCoordinator.endTxn(txnId, pid, epoch, commit);
    return { write: () => { } };
  }

  async handleShutdown(conn, r) {
    const delayMs = Math.max(0, Math.min(r.i32(), 30000));
    this.requireAdmin(conn);
    this.log.info('shutdown requested via api', { delayMs, user: conn.session.user.username });
    setTimeout(() => {
      if (process.listenerCount('SIGTERM') > 0) {
        process.kill(process.pid, 'SIGTERM');
      } else {
        this.shutdown('api request').then(() => process.exit(0)).catch(() => process.exit(1));
      }
    }, Math.max(50, delayMs));
    return { write: () => { } };
  }
}

class HttpApiServer {
  constructor(engine) {
    this.engine = engine;
    this.log = engine.log;
    this.server = null;
  }

  async start() {
    const handler = (req, res) => {
      this._handleRequest(req, res).catch(e => {
        this.log.error('http handler failed', { path: req.url, error: e.message });
        if (!res.headersSent) {
          res.writeHead(500, { 'content-type': 'application/json' });
        }
        try { res.end(JSON.stringify({ error: 'internal error' })); } catch (e2) { }
      });
    };
    const tlsEnabled = this.engine.config.get('security.tls.enabled');
    if (tlsEnabled) {
      this.server = https.createServer(this.engine.tlsOpts, handler);
    } else {
      this.server = http.createServer(handler);
    }
    this.server.on('error', e => this.log.error('http server error', { error: e.message }));
    const port = this.engine.config.get('broker.httpPort');
    await new Promise((resolve, reject) => {
      this.server.once('error', reject);
      this.server.listen(port, this.engine.config.get('broker.httpHost'), () => {
        this.server.off('error', reject);
        resolve();
      });
    });
  }

  async stop() {
    if (this.server) {
      await new Promise(resolve => this.server.close(() => resolve()));
      this.server = null;
    }
  }

  _readBody(req, limit) {
    return new Promise((resolve, reject) => {
      const chunks = [];
      let size = 0;
      req.on('data', chunk => {
        size += chunk.length;
        if (size > limit) {
          reject(err(E.MESSAGE_TOO_LARGE, 'request body too large'));
          req.destroy();
          return;
        }
        chunks.push(chunk);
      });
      req.on('end', () => resolve(Buffer.concat(chunks)));
      req.on('error', reject);
    });
  }

  _authenticate(req) {
    const securityEnabled = this.engine.config.get('security.enabled');
    if (!securityEnabled) return { username: 'anonymous', roles: ['admin'], acls: [] };
    const header = req.headers['authorization'] || '';
    let username = null;
    let password = null;
    if (header.startsWith('Basic ')) {
      try {
        const decoded = Buffer.from(header.slice(6), 'base64').toString('utf8');
        const idx = decoded.indexOf(':');
        username = decoded.slice(0, idx);
        password = decoded.slice(idx + 1);
      } catch (e) { }
    }
    const users = this.engine.config.get('security.users') || [];
    const user = users.find(u => u.username === username);
    if (!user || !verifyPasswordHash(password || '', user.passwordHash)) {
      return null;
    }
    return { username: user.username, roles: user.roles || [], acls: user.acls || [] };
  }

  _sendJson(res, status, obj) {
    const body = JSON.stringify(obj, null, 2);
    res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) });
    res.end(body);
  }

  async _handleRequest(req, res) {
    const url = new URL(req.url, 'http:' + HTTP_PREFIX + 'localhost');
    const pathname = url.pathname;
    const engine = this.engine;
    const user = this._authenticate(req);
    const requiresAuth = engine.config.get('security.enabled');
    const openEndpoints = pathname === '/health' || pathname === '/ready' || (pathname === '/metrics' && !engine.config.get('metrics.authRequired'));
    if (requiresAuth && !user && !openEndpoints) {
      res.writeHead(401, { 'content-type': 'application/json', 'www-authenticate': 'Basic realm="jaf-visto"' });
      res.end(JSON.stringify({ error: 'authentication required' }));
      return;
    }
    if (pathname === '/health') {
      const healthy = engine.running && !engine.shutdownPromise;
      this._sendJson(res, healthy ? 200 : 503, {
        status: healthy ? 'ok' : 'unhealthy',
        brokerId: engine.brokerId,
        uptimeMs: engine.startedAtMs ? nowMs() - engine.startedAtMs : 0
      });
      return;
    }
    if (pathname === '/ready') {
      const ready = engine.running && engine.metaState.brokers.size > 0 && !engine.shutdownPromise;
      this._sendJson(res, ready ? 200 : 503, { status: ready ? 'ready' : 'not-ready' });
      return;
    }
    if (pathname === '/metrics') {
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
      res.end(engine.metrics.render());
      return;
    }
    const isAdmin = user && user.roles.includes('admin');
    const route = this._matchRoute(req.method, pathname);
    if (!route) {
      this._sendJson(res, 404, { error: 'not found' });
      return;
    }
    try {
      await route(req, res, { url, user, isAdmin });
    } catch (e) {
      const code = e instanceof VistoError ? e.code : E.UNKNOWN_SERVER_ERROR;
      const status = code === E.UNKNOWN_TOPIC_OR_PARTITION ? 404 : code === E.INVALID_CONFIG || code === E.INVALID_REQUEST || code === E.INVALID_TOPIC ? 400 : code === E.ACL_DENIED ? 403 : 500;
      this._sendJson(res, status, { error: String(e.message || 'error'), code });
    }
  }

  _matchRoute(method, pathname) {
    const routes = this._routes();
    for (const route of routes) {
      if (route.method !== method) continue;
      const m = route.pattern.exec(pathname);
      if (m) {
        return (req, res, ctx) => route.handler(req, res, ctx, m.slice(1));
      }
    }
    return null;
  }

  _requireAdmin(ctx, res) {
    if (!this.engine.config.get('security.enabled')) return;
    if (ctx.isAdmin) return;
    throw err(E.ACL_DENIED, 'admin role required');
  }

  _routes() {
    const engine = this.engine;
    return [
      { method: 'GET', pattern: /^\/v1\/broker$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        this._sendJson(res, 200, this.engine.collectLocalStats());
      } },
      { method: 'GET', pattern: /^\/v1\/cluster$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const alive = engine.aliveBrokerIds();
        const brokers = [...engine.metaState.brokers.values()].map(b => ({
          id: b.id,
          host: b.host,
          clientPort: b.clientPort,
          clusterPort: b.clusterPort,
          httpPort: b.httpPort,
          alive: alive.has(b.id),
          connected: b.id === engine.brokerId || engine.clusterBus.hasConnection(b.id)
        }));
        this._sendJson(res, 200, {
          clusterId: engine.config.get('cluster.clusterId'),
          controllerId: engine.raft ? engine.raft.leaderHint() : null,
          isController: !!(engine.raft && engine.raft.isLeader()),
          raftTerm: engine.raft ? engine.raft.currentTerm : 0,
          raftRole: engine.raft ? engine.raft.role : 'n/a',
          raftCommitIndex: engine.raft ? engine.raft.commitIndex : -1,
          raftLastApplied: engine.raft ? engine.raft.lastApplied : -1,
          raftLogLength: engine.raft ? engine.raft.store.entries.length : -1,
          raftNextIndex: engine.raft ? [...engine.raft.nextIndex.entries()] : [],
          brokers,
          topics: engine.metaState.topics.size,
          partitions: [...engine.metaState.topics.values()].reduce((a, t) => a + t.partitions.length, 0)
        });
      } },
      { method: 'GET', pattern: /^\/v1\/topics$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const topics = [...engine.metaState.topics.keys()].map(name => engine.metaState.describeTopic(name));
        this._sendJson(res, 200, { topics });
      } },
      { method: 'POST', pattern: /^\/v1\/topics$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const body = JSON.parse((await this._readBody(req, 1024 * 1024)).toString('utf8') || '{}');
        const result = await engine.propose({
          op: 'createTopic',
          name: body.name,
          numPartitions: body.numPartitions || engine.config.get('topicDefaults.numPartitions'),
          replicationFactor: body.replicationFactor || engine.config.get('topicDefaults.replicationFactor'),
          configs: body.configs || {}
        });
        if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'create failed');
        this._sendJson(res, 201, engine.metaState.describeTopic(body.name));
      } },
      { method: 'GET', pattern: /^\/v1\/topics\/([^\/]+)$/, handler: async (req, res, ctx, params) => {
        this._requireAdmin(ctx, res);
        const topic = engine.metaState.describeTopic(decodeURIComponent(params[0]));
        if (!topic) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic');
        const local = engine.partitionManager.listLocalPartitions().filter(p => p.topic === decodeURIComponent(params[0]));
        topic.localPartitions = local.map(p => ({ partition: p.partition, mode: p.mode, log: p.log }));
        this._sendJson(res, 200, topic);
      } },
      { method: 'DELETE', pattern: /^\/v1\/topics\/([^\/]+)$/, handler: async (req, res, ctx, params) => {
        this._requireAdmin(ctx, res);
        const name = decodeURIComponent(params[0]);
        const result = await engine.propose({ op: 'deleteTopic', name });
        if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'delete failed');
        this._sendJson(res, 200, { deleted: name });
      } },
      { method: 'POST', pattern: /^\/v1\/topics\/([^\/]+)\/configs$/, handler: async (req, res, ctx, params) => {
        this._requireAdmin(ctx, res);
        const body = JSON.parse((await this._readBody(req, 1024 * 1024)).toString('utf8') || '{}');
        const result = await engine.propose({ op: 'alterTopicConfig', name: decodeURIComponent(params[0]), configs: body.configs || body });
        if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'alter failed');
        this._sendJson(res, 200, engine.metaState.describeTopic(decodeURIComponent(params[0])));
      } },
      { method: 'POST', pattern: /^\/v1\/topics\/([^\/]+)\/partitions$/, handler: async (req, res, ctx, params) => {
        this._requireAdmin(ctx, res);
        const body = JSON.parse((await this._readBody(req, 1024 * 1024)).toString('utf8') || '{}');
        const result = await engine.propose({ op: 'createPartitions', name: decodeURIComponent(params[0]), count: body.count });
        if (!result.ok) throw err(result.code || E.UNKNOWN, result.message || 'create partitions failed');
        this._sendJson(res, 200, engine.metaState.describeTopic(decodeURIComponent(params[0])));
      } },
      { method: 'GET', pattern: /^\/v1\/groups$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const groups = [];
        for (const brokerId of engine.metaState.sortedBrokerIds()) {
          if (brokerId === engine.brokerId) {
            groups.push(...engine.groupCoordinator.listGroups().map(g => ({ ...g, coordinator: brokerId })));
            continue;
          }
          try {
            const response = await engine.clusterBus.send(brokerId, API.CLUSTER_QUERY, w => {
              w.string('groupList').string('');
            }, rr => JSON.parse(rr.string()), 3000);
            groups.push(...(response.groups || []).map(g => ({ ...g, coordinator: brokerId })));
          } catch (e) {
            groups.push({ groupId: null, coordinator: brokerId, error: 'broker unreachable' });
          }
        }
        this._sendJson(res, 200, { groups });
      } },
      { method: 'GET', pattern: /^\/v1\/groups\/([^\/]+)$/, handler: async (req, res, ctx, params) => {
        this._requireAdmin(ctx, res);
        const groupId = decodeURIComponent(params[0]);
        const coordinatorId = engine.coordinatorForGroupId(groupId);
        let described = null;
        if (coordinatorId === engine.brokerId) {
          described = engine.groupCoordinator.describeGroup(groupId);
        } else {
          const response = await engine.clusterBus.send(coordinatorId, API.CLUSTER_QUERY, w => {
            w.string('groupDescribe').string(JSON.stringify({ groupId }));
          }, rr => JSON.parse(rr.string()), 5000);
          described = response.group;
        }
        if (!described) throw err(E.UNKNOWN_MEMBER_ID, 'unknown group');
        this._sendJson(res, 200, { ...described, coordinator: coordinatorId });
      } },
      { method: 'GET', pattern: /^\/v1\/offsets$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const groupId = ctx.url.searchParams.get('group');
        const topic = ctx.url.searchParams.get('topic');
        if (!groupId) throw err(E.INVALID_REQUEST, 'group query parameter required');
        const result = await this._queryOffsets(groupId, topic);
        this._sendJson(res, 200, result);
      } },
      { method: 'GET', pattern: /^\/v1\/transactions$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const transactions = [];
        for (const brokerId of engine.metaState.sortedBrokerIds()) {
          if (brokerId === engine.brokerId) {
            transactions.push(...engine.txnCoordinator.listTransactions().map(t => ({ ...t, coordinator: brokerId })));
            continue;
          }
          try {
            const response = await engine.clusterBus.send(brokerId, API.CLUSTER_QUERY, w => {
              w.string('txnList').string('');
            }, rr => JSON.parse(rr.string()), 3000);
            transactions.push(...(response.transactions || []).map(t => ({ ...t, coordinator: brokerId })));
          } catch (e) { }
        }
        this._sendJson(res, 200, { transactions });
      } },
      { method: 'GET', pattern: /^\/v1\/replication$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const alive = engine.aliveBrokerIds();
        const partitions = [];
        for (const topic of engine.metaState.topics.values()) {
          for (let p = 0; p < topic.partitions.length; p++) {
            const part = topic.partitions[p];
            const local = engine.partitionManager.getPartition(topic.name, p);
            partitions.push({
              topic: topic.name,
              partition: p,
              leader: part.leader,
              leaderEpoch: part.leaderEpoch,
              isr: part.isr,
              replicas: part.replicas,
              leaderAlive: part.leader > 0 ? alive.has(part.leader) : null,
              inSyncSize: part.isr.length,
              minIsr: topic.configs.minIsr,
              healthy: part.isr.length >= topic.configs.minIsr,
              localMode: local ? local.mode : null,
              localLog: local ? local.log.describe() : null
            });
          }
        }
        this._sendJson(res, 200, { partitions });
      } },
      { method: 'GET', pattern: /^\/v1\/storage$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        await engine.sampleDisk();
        const partitions = engine.partitionManager.listLocalPartitions().map(p => ({
          topic: p.topic,
          partition: p.partition,
          bytes: p.log.bytes,
          segments: p.log.segments.length,
          logStartOffset: p.log.logStartOffset,
          logEndOffset: p.log.logEndOffset,
          highWatermark: p.log.highWatermark
        }));
        this._sendJson(res, 200, {
          dataDir: engine.dataDir,
          disk: engine.lastDiskSample,
          partitions,
          totalBytes: partitions.reduce((a, p) => a + p.bytes, 0)
        });
      } },
      { method: 'POST', pattern: /^\/v1\/admin\/shutdown$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const body = JSON.parse((await this._readBody(req, 65536)).toString('utf8') || '{}');
        const delayMs = Math.max(50, Math.min(body.delayMs || 100, 30000));
        this._sendJson(res, 200, { status: 'shutting down', delayMs });
        setTimeout(() => {
          if (process.listenerCount('SIGTERM') > 0) {
            process.kill(process.pid, 'SIGTERM');
          } else {
            engine.shutdown('http request').then(() => process.exit(0)).catch(() => process.exit(1));
          }
        }, delayMs);
      } },
      { method: 'GET', pattern: /^\/v1\/stats$/, handler: async (req, res, ctx) => {
        this._requireAdmin(ctx, res);
        const stats = engine.collectLocalStats();
        const peerStats = [];
        for (const brokerId of engine.metaState.sortedBrokerIds()) {
          if (brokerId === engine.brokerId) continue;
          try {
            const response = await engine.clusterBus.send(brokerId, API.CLUSTER_QUERY, w => {
              w.string('brokerStats').string('');
            }, rr => JSON.parse(rr.string()), 2000);
            peerStats.push(response);
          } catch (e) {
            peerStats.push({ brokerId, unreachable: true });
          }
        }
        this._sendJson(res, 200, { local: stats, peers: peerStats });
      } }
    ];
  }

  async _queryOffsets(groupId, topic) {
    const engine = this.engine;
    const coordinatorId = engine.coordinatorForGroupId(groupId);
    let offsets;
    if (coordinatorId === engine.brokerId) {
      offsets = await engine.groupCoordinator.fetchOffsets(groupId, null);
    } else {
      const response = await engine.clusterBus.send(coordinatorId, API.CLUSTER_QUERY, w => {
        w.string('offsets').string(JSON.stringify({ groupId }));
      }, rr => JSON.parse(rr.string()), 5000);
      offsets = response.offsets || {};
    }
    const entries = Object.keys(offsets).filter(k => !topic || k.startsWith(topic + ':'));
    return { groupId, coordinator: coordinatorId, offsets: entries.map(k => ({ topicPartition: k, ...offsets[k] })) };
  }
}

module.exports = {
  SEGMENT_NAME_WIDTH, INDEX_MAGIC, READ_CHUNK, INDEX_ENTRY_SIZE, segmentFileName,
  LogSegment, SegmentScanWindow, ProducerStateManager, PartitionLog, LocalPartition,
  PartitionManager, desiredHasTopic, ClientConnection, ClientServer, BrokerEngine,
  HttpApiServer,
};
