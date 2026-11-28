const fs = require('fs');
const fsp = fs.promises;
const path = require('path');

const { E, err, nowMs, randomToken, ensureDir, atomicWriteJson, readJsonFile, TimerRegistry } = require('./api.js');
const { validateTopicName } = require('./metadata.js');

const GROUP_ID_PATTERN = /^[a-zA-Z0-9._-]{1,200}$/;
const MEMBER_PREFIX = 'jaf';

class GroupMember {
  constructor(memberId, params) {
    this.memberId = memberId;
    this.clientId = params.clientId || '';
    this.sessionTimeoutMs = params.sessionTimeoutMs;
    this.rebalanceTimeoutMs = params.rebalanceTimeoutMs;
    this.protocolType = params.protocolType || 'consumer';
    this.protocols = params.protocols || [];
    this.subscription = this.protocols.length ? this.protocols[0].subscription : [];
    this.assignment = [];
    this.rejoined = false;
    this.lastHeartbeatMs = nowMs();
    this.joinedAtMs = nowMs();
    this.joinDeferred = null;
    this.syncDeferred = null;
  }
  protocolNames() {
    return this.protocols.map(p => p.name);
  }
}

class GroupState {
  constructor(groupId) {
    this.groupId = groupId;
    this.protocolType = null;
    this.protocol = null;
    this.generation = 0;
    this.state = 'EMPTY';
    this.leaderId = null;
    this.members = new Map();
    this.joinOrder = [];
    this.offsets = new Map();
    this.joinTimer = null;
    this.syncTimer = null;
    this.sessionTimers = new Map();
    this.updatedAtMs = 0;
  }
  offsetKey(topic, partition) {
    return topic + ':' + partition;
  }
}

class GroupCoordinator {
  constructor(options) {
    this.dataDir = options.dataDir;
    this.config = options.config;
    this.log = options.logger;
    this.timers = options.timers || new TimerRegistry();
    this.groups = new Map();
    this.groupsDir = path.join(this.dataDir, 'groups');
    this.closed = false;
  }

  async load() {
    await ensureDir(this.groupsDir);
    let files = [];
    try {
      files = await fsp.readdir(this.groupsDir);
    } catch (e) { }
    for (const f of files) {
      if (!f.endsWith('.json')) continue;
      const data = await readJsonFile(path.join(this.groupsDir, f));
      if (!data || !data.groupId) continue;
      const group = new GroupState(data.groupId);
      group.generation = data.generation || 0;
      group.protocolType = data.protocolType || null;
      group.protocol = data.protocol || null;
      group.state = 'EMPTY';
      group.updatedAtMs = data.updatedAtMs || 0;
      if (data.offsets && typeof data.offsets === 'object') {
        for (const key of Object.keys(data.offsets)) {
          const parts = key.split(':');
          if (parts.length !== 2) continue;
          group.offsets.set(key, {
            topic: parts[0],
            partition: parseInt(parts[1], 10),
            offset: data.offsets[key].offset,
            metadata: data.offsets[key].metadata || '',
            committedMs: data.offsets[key].committedMs || 0
          });
        }
      }
      this.groups.set(group.groupId, group);
    }
  }

  async shutdown() {
    this.closed = true;
    for (const group of this.groups.values()) {
      this._clearGroupTimers(group);
      for (const member of group.members.values()) {
        if (member.joinDeferred) member.joinDeferred.reject(err(E.SERVER_SHUTTING_DOWN, 'broker is shutting down'));
        if (member.syncDeferred) member.syncDeferred.reject(err(E.SERVER_SHUTTING_DOWN, 'broker is shutting down'));
      }
      await this._persist(group).catch(e => this.log.error('group persist failed', { group: group.groupId, error: e.message }));
    }
  }

  groupFile(groupId) {
    return path.join(this.groupsDir, groupId + '.json');
  }

  async _persist(group) {
    const offsets = {};
    for (const [key, value] of group.offsets) {
      offsets[key] = { offset: value.offset, metadata: value.metadata, committedMs: value.committedMs };
    }
    group.updatedAtMs = nowMs();
    await atomicWriteJson(this.groupFile(group.groupId), {
      groupId: group.groupId,
      generation: group.generation,
      protocolType: group.protocolType,
      protocol: group.protocol,
      state: group.state,
      offsets,
      updatedAtMs: group.updatedAtMs
    });
  }

  _clearGroupTimers(group) {
    if (group.joinTimer) { this.timers.clearTimeout(group.joinTimer); group.joinTimer = null; }
    if (group.syncTimer) { this.timers.clearTimeout(group.syncTimer); group.syncTimer = null; }
    for (const t of group.sessionTimers.values()) this.timers.clearTimeout(t);
    group.sessionTimers.clear();
  }

  _ensureGroup(groupId) {
    let group = this.groups.get(groupId);
    if (!group) {
      group = new GroupState(groupId);
      this.groups.set(groupId, group);
    }
    return group;
  }

  validateGroupId(groupId) {
    if (typeof groupId !== 'string' || !GROUP_ID_PATTERN.test(groupId)) {
      throw err(E.INVALID_REQUEST, 'invalid group id');
    }
  }

  async join(params) {
    this.validateGroupId(params.groupId);
    if (this.closed) throw err(E.SERVER_SHUTTING_DOWN, 'shutting down');
    const group = this._ensureGroup(params.groupId);
    if (params.generation === undefined) params.generation = -1;
    this.log.debug('join request', { group: params.groupId, member: params.memberId || 'new', gen: params.generation, state: group.state, groupGen: group.generation, size: group.members.size });
    if (params.sessionTimeoutMs < this.config.get('groups.minSessionTimeoutMs') || params.sessionTimeoutMs > this.config.get('groups.maxSessionTimeoutMs')) {
      throw err(E.INVALID_REQUEST, 'session timeout must be between ' + this.config.get('groups.minSessionTimeoutMs') + ' and ' + this.config.get('groups.maxSessionTimeoutMs'));
    }
    if (!params.protocols || !params.protocols.length) throw err(E.INVALID_REQUEST, 'at least one protocol is required');
    for (const p of params.protocols) {
      if (!p.name || !Array.isArray(p.subscription)) throw err(E.INVALID_REQUEST, 'protocol requires name and subscription');
      for (const t of p.subscription) {
        if (!validateTopicName(t)) throw err(E.INVALID_TOPIC, 'invalid topic in subscription: ' + t);
      }
    }
    if (group.protocolType && params.protocolType && group.protocolType !== params.protocolType) {
      throw err(E.INVALID_REQUEST, 'protocol type mismatch: group uses ' + group.protocolType);
    }
    group.protocolType = params.protocolType || 'consumer';
    const existingMember = params.memberId ? group.members.get(params.memberId) : null;
    if (existingMember && group.state === 'STABLE' && params.generation === group.generation &&
        JSON.stringify(existingMember.protocols) === JSON.stringify(params.protocols)) {
      const isLeader = existingMember.memberId === group.leaderId;
      const memberList = isLeader ? [...group.members.values()].filter(m => m.rejoined || m === existingMember).map(m => ({ memberId: m.memberId, clientId: m.clientId, subscription: m.subscription })) : [];
      return {
        generation: group.generation,
        memberId: existingMember.memberId,
        leaderId: group.leaderId,
        protocolName: group.protocol,
        isLeader,
        members: memberList
      };
    }
    let memberId = params.memberId;
    let isNew = false;
    if (!memberId) {
      memberId = MEMBER_PREFIX + '-' + randomToken(10);
      isNew = true;
    }
    let member = group.members.get(memberId);
    if (!member) {
      if (params.memberId) throw err(E.UNKNOWN_MEMBER_ID, 'member ' + params.memberId + ' is not part of group ' + group.groupId);
      member = new GroupMember(memberId, params);
      group.members.set(memberId, member);
      group.joinOrder.push(memberId);
      isNew = true;
    } else {
      member.clientId = params.clientId || member.clientId;
      member.sessionTimeoutMs = params.sessionTimeoutMs;
      member.rebalanceTimeoutMs = params.rebalanceTimeoutMs || params.sessionTimeoutMs;
      member.protocols = params.protocols;
      member.protocolType = group.protocolType;
      member.subscription = params.protocols[0].subscription;
    }
    if (group.state === 'STABLE' || group.state === 'EMPTY' || group.state === 'SYNCING') {
      this._beginRebalance(group);
    }
    member.rejoined = true;
    member.lastHeartbeatMs = nowMs();
    return await new Promise((resolve, reject) => {
      member.joinDeferred = { resolve, reject };
      this._maybeCompleteJoin(group);
    });
  }

  _beginRebalance(group) {
    if (group.joinTimer) this.timers.clearTimeout(group.joinTimer);
    if (group.syncTimer) { this.timers.clearTimeout(group.syncTimer); group.syncTimer = null; }
    group.state = 'PREPARING';
    for (const member of group.members.values()) {
      member.rejoined = false;
      if (member.syncDeferred) {
        const d = member.syncDeferred;
        member.syncDeferred = null;
        d.reject(err(E.REBALANCE_IN_PROGRESS, 'group is rebalancing'));
      }
    }
    for (const [memberId, timer] of group.sessionTimers) {
      this.timers.clearTimeout(timer);
      group.sessionTimers.delete(memberId);
    }
    const deadline = this._joinDeadline(group);
    group.joinTimer = this.timers.setTimeout(() => {
      group.joinTimer = null;
      this._completeJoin(group).catch(e => this.log.error('join completion failed', { group: group.groupId, error: e.message }));
    }, deadline);
  }

  _joinDeadline(group) {
    let maxTimeout = 2000;
    for (const member of group.members.values()) {
      if (member.rebalanceTimeoutMs > maxTimeout) maxTimeout = member.rebalanceTimeoutMs;
    }
    return Math.min(maxTimeout, 300000);
  }

  _maybeCompleteJoin(group) {
    if (group.state !== 'PREPARING') return;
    for (const member of group.members.values()) {
      if (!member.rejoined) return;
    }
    if (group.joinTimer) { this.timers.clearTimeout(group.joinTimer); group.joinTimer = null; }
    this._completeJoin(group).catch(e => this.log.error('join completion failed', { group: group.groupId, error: e.message }));
  }

  async _completeJoin(group) {
    if (group.state !== 'PREPARING') return;
    const members = [...group.members.values()].filter(m => m.rejoined);
    for (const [memberId, member] of [...group.members]) {
      if (!member.rejoined) {
        group.members.delete(memberId);
        const idx = group.joinOrder.indexOf(memberId);
        if (idx >= 0) group.joinOrder.splice(idx, 1);
        if (member.joinDeferred) {
          const d = member.joinDeferred;
          member.joinDeferred = null;
          d.reject(err(E.UNKNOWN_MEMBER_ID, 'member did not rejoin in time'));
        }
        if (member.syncDeferred) {
          const d = member.syncDeferred;
          member.syncDeferred = null;
          d.reject(err(E.UNKNOWN_MEMBER_ID, 'member did not rejoin in time'));
        }
        this.log.info('member removed after missing rejoin', { group: group.groupId, member: memberId });
      }
    }
    if (members.length === 0) {
      group.state = 'EMPTY';
      group.leaderId = null;
      group.protocol = null;
      group.generation += 1;
      await this._persist(group);
      return;
    }
    const commonProtocol = this._pickProtocol(members);
    if (!commonProtocol) {
      group.state = 'EMPTY';
      for (const member of members) {
        if (member.joinDeferred) {
          const d = member.joinDeferred;
          member.joinDeferred = null;
          d.reject(err(E.INVALID_REQUEST, 'no common protocol among members'));
        }
      }
      return;
    }
    let leaderId = group.leaderId;
    if (!leaderId || !group.members.has(leaderId)) {
      for (const candidateId of group.joinOrder) {
        if (group.members.has(candidateId) && group.members.get(candidateId).rejoined) { leaderId = candidateId; break; }
      }
    }
    group.leaderId = leaderId;
    group.protocol = commonProtocol;
    group.generation += 1;
    group.state = 'SYNCING';
    for (const member of group.members.values()) {
      const d = member.joinDeferred;
      member.joinDeferred = null;
      if (!d) continue;
      const response = {
        generation: group.generation,
        memberId: member.memberId,
        leaderId,
        protocolName: commonProtocol,
        isLeader: member.memberId === leaderId,
        members: member.memberId === leaderId ? members.map(m => ({ memberId: m.memberId, clientId: m.clientId, subscription: m.subscription })) : []
      };
      d.resolve(response);
    }
    const syncDeadline = this._joinDeadline(group);
    group.syncTimer = this.timers.setTimeout(() => {
      group.syncTimer = null;
      if (group.state === 'SYNCING') {
        this.log.warn('sync deadline exceeded, rebalancing', { group: group.groupId });
        this._beginRebalance(group);
      }
    }, syncDeadline);
    this.log.info('join completed', { group: group.groupId, generation: group.generation, members: group.members.size, protocol: commonProtocol, leader: leaderId });
  }

  _pickProtocol(members) {
    if (!members.length) return null;
    const preferred = members[0].protocolNames();
    for (const candidate of preferred) {
      let all = true;
      for (const member of members) {
        if (!member.protocolNames().includes(candidate)) { all = false; break; }
      }
      if (all) return candidate;
    }
    return null;
  }

  async sync(params) {
    const group = this.groups.get(params.groupId);
    if (!group) throw err(E.UNKNOWN_MEMBER_ID, 'unknown group');
    this.log.debug('sync request', { group: params.groupId, member: params.memberId, state: group.state, gen: group.generation, leader: group.leaderId, reqGen: params.generation });
    const member = group.members.get(params.memberId);
    if (!member) throw err(E.UNKNOWN_MEMBER_ID, 'unknown member ' + params.memberId);
    if (params.generation !== group.generation) {
      throw err(E.ILLEGAL_GENERATION, 'expected generation ' + group.generation);
    }
    if (group.state === 'STABLE') {
      return { assignment: member.assignment };
    }
    if (group.state !== 'SYNCING') {
      throw err(E.REBALANCE_IN_PROGRESS, 'group state ' + group.state);
    }
    member.lastHeartbeatMs = nowMs();
    if (params.memberId === group.leaderId) {
      const assignments = params.assignments || [];
      for (const a of assignments) {
        const target = group.members.get(a.memberId);
        if (target) target.assignment = a.assignment || [];
      }
      for (const m of group.members.values()) {
        if (!assignments.find(a => a.memberId === m.memberId)) m.assignment = [];
      }
      for (const m of group.members.values()) {
        const d = m.syncDeferred;
        m.syncDeferred = null;
        if (d) d.resolve({ assignment: m.assignment });
      }
      group.state = 'STABLE';
      if (group.syncTimer) { this.timers.clearTimeout(group.syncTimer); group.syncTimer = null; }
      this._armSessionTimers(group);
      await this._persist(group);
      this.log.info('group stable', { group: group.groupId, generation: group.generation, members: group.members.size });
      return { assignment: member.assignment };
    }
    return await new Promise((resolve, reject) => {
      member.syncDeferred = { resolve, reject };
    });
  }

  _armSessionTimers(group) {
    for (const [memberId, timer] of group.sessionTimers) this.timers.clearTimeout(timer);
    group.sessionTimers.clear();
    for (const memberId of group.members.keys()) {
      this._rearmSessionTimer(group, memberId);
    }
  }

  _rearmSessionTimer(group, memberId) {
    const member = group.members.get(memberId);
    if (!member) return;
    const existing = group.sessionTimers.get(memberId);
    if (existing) this.timers.clearTimeout(existing);
    group.sessionTimers.set(memberId, this.timers.setTimeout(() => {
      this._expireSession(group, memberId).catch(e => this.log.error('session expiry failed', { group: group.groupId, member: memberId, error: e.message }));
    }, member.sessionTimeoutMs));
  }

  async _expireSession(group, memberId) {
    group.sessionTimers.delete(memberId);
    if (group.state !== 'STABLE' || !group.members.has(memberId)) return;
    const member = group.members.get(memberId);
    if (!member) return;
    if (nowMs() - member.lastHeartbeatMs < member.sessionTimeoutMs) {
      this._rearmSessionTimer(group, memberId);
      return;
    }
    this.log.info('member session expired', { group: group.groupId, member: memberId });
    group.members.delete(memberId);
    const idx = group.joinOrder.indexOf(memberId);
    if (idx >= 0) group.joinOrder.splice(idx, 1);
    if (group.members.size === 0) {
      group.state = 'EMPTY';
      group.leaderId = null;
      this._persist(group).catch(e => this.log.error('group persist failed', { error: e.message }));
    } else {
      this._beginRebalance(group);
    }
  }

  async heartbeat(params) {
    const group = this.groups.get(params.groupId);
    if (!group) throw err(E.UNKNOWN_MEMBER_ID, 'unknown group');
    const member = group.members.get(params.memberId);
    if (!member) throw err(E.UNKNOWN_MEMBER_ID, 'unknown member ' + params.memberId);
    if (params.generation !== group.generation) throw err(E.ILLEGAL_GENERATION, 'expected generation ' + group.generation);
    member.lastHeartbeatMs = nowMs();
    this._rearmSessionTimer(group, params.memberId);
    if (group.state === 'PREPARING') throw err(E.REBALANCE_IN_PROGRESS, 'group is rebalancing');
    if (group.state === 'SYNCING') throw err(E.REBALANCE_IN_PROGRESS, 'group is completing synchronization');
    return { ok: true };
  }

  async leave(params) {
    const group = this.groups.get(params.groupId);
    if (!group) return { ok: true };
    const member = group.members.get(params.memberId);
    if (!member) return { ok: true };
    group.members.delete(params.memberId);
    const idx = group.joinOrder.indexOf(params.memberId);
    if (idx >= 0) group.joinOrder.splice(idx, 1);
    const timer = group.sessionTimers.get(params.memberId);
    if (timer) { this.timers.clearTimeout(timer); group.sessionTimers.delete(params.memberId); }
    if (member.joinDeferred) {
      const d = member.joinDeferred;
      member.joinDeferred = null;
      d.reject(err(E.UNKNOWN_MEMBER_ID, 'member left the group'));
    }
    if (group.members.size === 0) {
      group.state = 'EMPTY';
      group.leaderId = null;
      if (group.joinTimer) { this.timers.clearTimeout(group.joinTimer); group.joinTimer = null; }
      await this._persist(group);
    } else if (group.state === 'STABLE' || group.state === 'SYNCING' || group.state === 'PREPARING') {
      this._beginRebalance(group);
    }
    this.log.info('member left', { group: group.groupId, member: params.memberId });
    return { ok: true };
  }

  _validateMemberForCommit(group, params) {
    if (group.members.size === 0) {
      if (params.generation !== -1 && group.generation !== 0) {
        throw err(E.ILLEGAL_GENERATION, 'group has no members; commit with generation -1');
      }
      return;
    }
    const member = group.members.get(params.memberId);
    if (!member) throw err(E.UNKNOWN_MEMBER_ID, 'unknown member ' + params.memberId);
    if (params.generation !== group.generation) throw err(E.ILLEGAL_GENERATION, 'expected generation ' + group.generation);
    if (group.state !== 'STABLE') throw err(E.REBALANCE_IN_PROGRESS, 'group is rebalancing');
  }

  async commit(params) {
    this.validateGroupId(params.groupId);
    const group = this._ensureGroup(params.groupId);
    this._validateMemberForCommit(group, params);
    await this._applyOffsets(group, params.offsets || []);
    await this._persist(group);
    return { ok: true };
  }

  async commitOffsetsInternal(groupId, offsets) {
    this.validateGroupId(groupId);
    const group = this._ensureGroup(groupId);
    await this._applyOffsets(group, offsets);
    await this._persist(group);
  }

  async _applyOffsets(group, offsets) {
    const now = nowMs();
    for (const o of offsets) {
      if (!validateTopicName(o.topic) || !Number.isInteger(o.partition) || o.partition < 0) {
        throw err(E.INVALID_REQUEST, 'invalid topic partition in offset commit');
      }
      if (!Number.isInteger(o.offset) || o.offset < 0) {
        throw err(E.OFFSET_OUT_OF_RANGE, 'invalid offset ' + o.offset);
      }
      group.offsets.set(group.offsetKey(o.topic, o.partition), {
        topic: o.topic,
        partition: o.partition,
        offset: o.offset,
        metadata: String(o.metadata || '').slice(0, 500),
        committedMs: now
      });
    }
  }

  async fetchOffsets(groupId, topicPartitions) {
    this.validateGroupId(groupId);
    const group = this.groups.get(groupId);
    if (!group) return {};
    const out = {};
    const wanted = topicPartitions || [...group.offsets.values()].map(o => ({ topic: o.topic, partition: o.partition }));
    for (const tp of wanted) {
      const entry = group.offsets.get(group.offsetKey(tp.topic, tp.partition));
      if (entry) out[tp.topic + ':' + tp.partition] = { offset: entry.offset, metadata: entry.metadata };
    }
    return out;
  }

  listGroups() {
    const out = [];
    for (const group of this.groups.values()) {
      out.push({ groupId: group.groupId, protocolType: group.protocolType, state: group.state, members: group.members.size, generation: group.generation });
    }
    return out;
  }

  describeGroup(groupId) {
    const group = this.groups.get(groupId);
    if (!group) return null;
    return {
      groupId: group.groupId,
      state: group.state,
      protocolType: group.protocolType,
      protocol: group.protocol,
      generation: group.generation,
      members: [...group.members.values()].map(m => ({
        memberId: m.memberId,
        clientId: m.clientId,
        subscription: m.subscription,
        assignment: m.assignment
      })),
      committedOffsets: [...group.offsets.values()].map(o => ({ topic: o.topic, partition: o.partition, offset: o.offset, metadata: o.metadata, committedMs: o.committedMs }))
    };
  }

  async sweepExpiredOffsets(now) {
    const retention = this.config.get('groups.offsetsRetentionMs');
    for (const group of this.groups.values()) {
      if (group.members.size > 0) continue;
      let changed = false;
      for (const [key, entry] of group.offsets) {
        if (now - entry.committedMs > retention) {
          group.offsets.delete(key);
          changed = true;
        }
      }
      if (changed) await this._persist(group);
    }
  }
}
const TXN_ID_PATTERN = /^[a-zA-Z0-9._-]{1,200}$/;
const TXN_EMPTY = 'EMPTY';
const TXN_ONGOING = 'ONGOING';
const TXN_PREPARE_COMMIT = 'PREPARE_COMMIT';
const TXN_PREPARE_ABORT = 'PREPARE_ABORT';
const TXN_COMPLETE_COMMIT = 'COMPLETE_COMMIT';
const TXN_COMPLETE_ABORT = 'COMPLETE_ABORT';

class TransactionState {
  constructor(txnId) {
    this.txnId = txnId;
    this.pid = -1;
    this.epoch = -1;
    this.status = TXN_EMPTY;
    this.partitions = new Set();
    this.timeoutMs = 60000;
    this.startedMs = 0;
    this.lastUpdatedMs = nowMs();
    this.pendingOffsets = [];
    this.inFlight = null;
  }
}

class TransactionCoordinator {
  constructor(options) {
    this.dataDir = options.dataDir;
    this.config = options.config;
    this.log = options.logger;
    this.timers = options.timers || new TimerRegistry();
    this.markerSender = options.markerSender;
    this.offsetMaterializer = options.offsetMaterializer;
    this.pidAllocator = options.pidAllocator || (async () => Math.floor(Math.random() * 1000000000));
    this.txns = new Map();
    this.txnsDir = path.join(this.dataDir, 'transactions');
    this.sweepTimer = null;
    this.closed = false;
  }

  async load() {
    await ensureDir(this.txnsDir);
    let files = [];
    try {
      files = await fsp.readdir(this.txnsDir);
    } catch (e) { }
    for (const f of files) {
      if (!f.endsWith('.json')) continue;
      const data = await readJsonFile(path.join(this.txnsDir, f));
      if (!data || !data.txnId) continue;
      const state = new TransactionState(data.txnId);
      state.pid = data.pid;
      state.epoch = data.epoch;
      state.status = data.status || TXN_EMPTY;
      state.timeoutMs = data.timeoutMs || this.config.get('transactions.timeoutMs');
      state.startedMs = data.startedMs || 0;
      state.lastUpdatedMs = data.lastUpdatedMs || 0;
      state.partitions = new Set(data.partitions || []);
      state.pendingOffsets = data.pendingOffsets || [];
      this.txns.set(state.txnId, state);
      if (state.status === TXN_PREPARE_COMMIT || state.status === TXN_PREPARE_ABORT) {
        this._finishPrepared(state, state.status === TXN_PREPARE_COMMIT).catch(e => {
          this.log.error('txn recovery failed', { txnId: state.txnId, error: e.message });
        });
      } else if (state.status === TXN_ONGOING && nowMs() - state.lastUpdatedMs > state.timeoutMs) {
        this.log.warn('aborting timed out transaction during recovery', { txnId: state.txnId });
        this._abortInternal(state).catch(e => {
          this.log.error('txn recovery abort failed', { txnId: state.txnId, error: e.message });
        });
      }
    }
    this.sweepTimer = this.timers.setInterval(() => {
      this._sweep().catch(e => this.log.error('txn sweep failed', { error: e.message }));
    }, 5000);
  }

  async shutdown() {
    this.closed = true;
    if (this.sweepTimer) this.timers.clearInterval(this.sweepTimer);
    for (const state of this.txns.values()) {
      await this._persist(state).catch(e => this.log.error('txn persist failed', { txnId: state.txnId, error: e.message }));
    }
  }

  txnFile(txnId) {
    return path.join(this.txnsDir, txnId + '.json');
  }

  async _persist(state) {
    state.lastUpdatedMs = nowMs();
    await atomicWriteJson(this.txnFile(state.txnId), {
      txnId: state.txnId,
      pid: state.pid,
      epoch: state.epoch,
      status: state.status,
      timeoutMs: state.timeoutMs,
      startedMs: state.startedMs,
      lastUpdatedMs: state.lastUpdatedMs,
      partitions: [...state.partitions],
      pendingOffsets: state.pendingOffsets
    });
  }

  validateTxnId(txnId) {
    if (typeof txnId !== 'string' || !TXN_ID_PATTERN.test(txnId)) {
      throw err(E.INVALID_REQUEST, 'invalid transactional id');
    }
  }

  async initProducerId(txnId, timeoutMs) {
    this.validateTxnId(txnId);
    const maxTimeout = this.config.get('transactions.maxTimeoutMs');
    const effectiveTimeout = Math.min(Math.max(timeoutMs || this.config.get('transactions.timeoutMs'), 1000), maxTimeout);
    let state = this.txns.get(txnId);
    if (!state) {
      state = new TransactionState(txnId);
      this.txns.set(txnId, state);
    }
    if (state.status === TXN_ONGOING || state.status === TXN_PREPARE_COMMIT || state.status === TXN_PREPARE_ABORT) {
      const previous = state;
      previous.epoch += 1;
      this.log.info('fencing previous transactional producer', { txnId, pid: previous.pid, epoch: previous.epoch });
      if (previous.status === TXN_ONGOING) {
        this._abortInternal(previous, false).catch(e => this.log.error('abort of fenced txn failed', { txnId, error: e.message }));
      }
      state = new TransactionState(txnId);
      state.pid = previous.pid >= 0 ? previous.pid : await this.pidAllocator();
      state.epoch = previous.epoch;
      this.txns.set(txnId, state);
    } else {
      state.epoch += 1;
      if (state.pid < 0) state.pid = await this.pidAllocator();
    }
    state.status = TXN_EMPTY;
    state.partitions = new Set();
    state.pendingOffsets = [];
    state.timeoutMs = effectiveTimeout;
    state.startedMs = nowMs();
    await this._persist(state);
    return { pid: state.pid, epoch: state.epoch };
  }

  assignPid(txnId, pid) {
    const state = this.txns.get(txnId);
    if (state && state.pid < 0) state.pid = pid;
    return state;
  }

  _validateProducer(state, pid, epoch) {
    if (state.pid !== pid) throw err(E.INVALID_PRODUCER_EPOCH, 'producer id ' + pid + ' does not own transaction ' + state.txnId);
    if (epoch !== state.epoch) throw err(E.INVALID_PRODUCER_EPOCH, 'producer epoch fenced, expected ' + state.epoch);
  }

  async addPartitions(txnId, pid, epoch, partitions) {
    this.validateTxnId(txnId);
    const state = this.txns.get(txnId);
    if (!state) throw err(E.TRANSACTIONAL_ID_NOT_FOUND, 'unknown transactional id ' + txnId);
    this._validateProducer(state, pid, epoch);
    if (state.status === TXN_PREPARE_COMMIT || state.status === TXN_PREPARE_ABORT) {
      throw err(E.INVALID_TRANSACTION_STATE, 'transaction is completing');
    }
    if (state.status === TXN_COMPLETE_COMMIT || state.status === TXN_COMPLETE_ABORT || state.status === TXN_EMPTY) {
      state.status = TXN_ONGOING;
      state.partitions = new Set();
      state.pendingOffsets = [];
      state.startedMs = nowMs();
    }
    for (const tp of partitions) {
      if (!validateTopicName(tp.topic) || !Number.isInteger(tp.partition) || tp.partition < 0) {
        throw err(E.INVALID_REQUEST, 'invalid partition in addPartitionsToTxn');
      }
      state.partitions.add(tp.topic + ':' + tp.partition);
    }
    await this._persist(state);
    return { ok: true };
  }

  async storePendingOffsets(txnId, pid, epoch, entry) {
    this.validateTxnId(txnId);
    const state = this.txns.get(txnId);
    if (!state) throw err(E.TRANSACTIONAL_ID_NOT_FOUND, 'unknown transactional id ' + txnId);
    this._validateProducer(state, pid, epoch);
    if (state.status === TXN_EMPTY || state.status === TXN_COMPLETE_COMMIT || state.status === TXN_COMPLETE_ABORT) {
      state.status = TXN_ONGOING;
      state.partitions = new Set();
      state.pendingOffsets = [];
      state.startedMs = nowMs();
    }
    if (state.status !== TXN_ONGOING) throw err(E.INVALID_TRANSACTION_STATE, 'transaction is not ongoing');
    state.pendingOffsets.push({
      groupId: entry.groupId,
      generation: entry.generation,
      memberId: entry.memberId,
      offsets: entry.offsets
    });
    await this._persist(state);
    return { ok: true };
  }

  async endTxn(txnId, pid, epoch, commit) {
    this.validateTxnId(txnId);
    const state = this.txns.get(txnId);
    if (!state) throw err(E.TRANSACTIONAL_ID_NOT_FOUND, 'unknown transactional id ' + txnId);
    this._validateProducer(state, pid, epoch);
    if (state.status !== TXN_ONGOING) {
      if ((state.status === TXN_COMPLETE_COMMIT && commit) || (state.status === TXN_COMPLETE_ABORT && !commit)) {
        return { ok: true, already: true };
      }
      if (state.status === TXN_EMPTY) {
        state.status = commit ? TXN_COMPLETE_COMMIT : TXN_COMPLETE_ABORT;
        state.partitions = new Set();
        state.pendingOffsets = [];
        await this._persist(state);
        return { ok: true };
      }
      throw err(E.INVALID_TRANSACTION_STATE, 'transaction status is ' + state.status);
    }
    state.status = commit ? TXN_PREPARE_COMMIT : TXN_PREPARE_ABORT;
    await this._persist(state);
    await this._sendMarkersAndWait(state, commit);
    await this._finalize(state, commit);
    return { ok: true };
  }

  async _abortInternal(state, persist) {
    if (state.status !== TXN_ONGOING) return;
    state.status = TXN_PREPARE_ABORT;
    if (persist !== false) await this._persist(state);
    try {
      await this._sendMarkersAndWait(state, false);
    } catch (e) {
      this.log.error('marker delivery failed during abort', { txnId: state.txnId, error: e.message });
    }
    await this._finalize(state, false, persist !== false);
  }

  async _finishPrepared(state, commit) {
    try {
      await this._sendMarkersAndWait(state, commit);
    } catch (e) {
      this.log.error('marker delivery failed during recovery', { txnId: state.txnId, error: e.message });
      return;
    }
    await this._finalize(state, commit);
  }

  async _sendMarkersAndWait(state, commit) {
    if (state.partitions.size === 0) return;
    const partitions = [...state.partitions].map(s => {
      const idx = s.lastIndexOf(':');
      return { topic: s.slice(0, idx), partition: parseInt(s.slice(idx + 1), 10) };
    });
    await this.markerSender(state.pid, state.epoch, commit, partitions, state.timeoutMs);
  }

  async _finalize(state, commit, persist) {
    state.status = commit ? TXN_COMPLETE_COMMIT : TXN_COMPLETE_ABORT;
    if (commit && state.pendingOffsets.length) {
      for (const entry of state.pendingOffsets) {
        try {
          await this.offsetMaterializer(entry.groupId, entry.offsets);
        } catch (e) {
          this.log.error('transactional offset materialization failed', { txnId: state.txnId, groupId: entry.groupId, error: e.message });
        }
      }
    }
    state.partitions = new Set();
    state.pendingOffsets = [];
    if (persist !== false) await this._persist(state);
    this.log.info('transaction finalized', { txnId: state.txnId, commit, pid: state.pid, epoch: state.epoch });
  }

  async _sweep() {
    const now = nowMs();
    for (const state of this.txns.values()) {
      if (state.status === TXN_ONGOING && now - state.lastUpdatedMs > state.timeoutMs) {
        this.log.warn('transaction timed out, aborting', { txnId: state.txnId, pid: state.pid });
        await this._abortInternal(state).catch(e => this.log.error('txn abort failed', { txnId: state.txnId, error: e.message }));
      }
    }
  }

  describeTransaction(txnId) {
    const state = this.txns.get(txnId);
    if (!state) return null;
    return {
      txnId: state.txnId,
      pid: state.pid,
      epoch: state.epoch,
      status: state.status,
      partitions: [...state.partitions],
      timeoutMs: state.timeoutMs,
      pendingOffsetCommits: state.pendingOffsets.length
    };
  }

  listTransactions() {
    const out = [];
    for (const state of this.txns.values()) {
      out.push({ txnId: state.txnId, pid: state.pid, epoch: state.epoch, status: state.status });
    }
    return out;
  }
}

module.exports = {
  GROUP_ID_PATTERN, MEMBER_PREFIX, GroupMember, GroupState, GroupCoordinator,
  TXN_ID_PATTERN, TXN_EMPTY, TXN_ONGOING, TXN_PREPARE_COMMIT, TXN_PREPARE_ABORT,
  TXN_COMPLETE_COMMIT, TXN_COMPLETE_ABORT, TransactionState, TransactionCoordinator,
};
