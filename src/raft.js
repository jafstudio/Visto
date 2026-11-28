const fs = require('fs');
const fsp = fs.promises;
const path = require('path');

const { API, E, err, randomBetween, atomicWriteJson, readJsonFile } = require('./api.js');

class RaftLogStore {
  constructor(filePath, logger) {
    this.filePath = filePath;
    this.log = logger;
    this.entries = [];
    this.fd = null;
  }

  async load() {
    try {
      const raw = await fsp.readFile(this.filePath, 'utf8');
      for (const line of raw.split('\n')) {
        if (!line.trim()) continue;
        try {
          this.entries.push(JSON.parse(line));
        } catch (e) {
          this.log.warn('raft log has partial tail entry, ignoring remainder', { file: this.filePath });
          break;
        }
      }
    } catch (e) {
      if (e.code !== 'ENOENT') this.log.warn('raft log unreadable, starting empty', { error: e.message });
    }
    this.fd = await fsp.open(this.filePath, 'a');
  }

  lastIndex() {
    return this.entries.length;
  }

  entryAt(index) {
    return index >= 1 && index <= this.entries.length ? this.entries[index - 1] : null;
  }

  async append(entry) {
    const line = Buffer.from(JSON.stringify(entry) + '\n', 'utf8');
    await this.fd.write(line, 0, line.length, null);
    await this.fd.sync();
    this.entries.push(entry);
  }

  async truncateFrom(index) {
    if (index < 1 || index > this.entries.length) return;
    this.entries = this.entries.slice(0, index - 1);
    const body = this.entries.map(e => JSON.stringify(e)).join('\n') + (this.entries.length ? '\n' : '');
    const tmp = this.filePath + '.tmp';
    const fd = await fsp.open(tmp, 'w');
    try {
      await fd.writeFile(body);
      await fd.sync();
    } finally {
      await fd.close();
    }
    if (this.fd) { try { await this.fd.close(); } catch (e) { } }
    await fsp.rename(tmp, this.filePath);
    this.fd = await fsp.open(this.filePath, 'a');
  }

  async close() {
    if (this.fd) { try { await this.fd.close(); } catch (e) { } this.fd = null; }
  }
}

class RaftNode {
  constructor(options) {
    this.selfId = options.selfId;
    this.voterIds = options.voterIds;
    this.store = options.store;
    this.sendRpc = options.sendRpc;
    this.log = options.logger;
    this.electionTimeoutMs = options.electionTimeoutMs;
    this.heartbeatMs = options.heartbeatMs;
    this.onApply = options.onApply;
    this.onLeadershipChange = options.onLeadershipChange;
    this.role = 'follower';
    this.currentTerm = 0;
    this.votedFor = null;
    this.leaderId = null;
    this.notifiedLeader = undefined;
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.nextIndex = new Map();
    this.matchIndex = new Map();
    this.pendingProposals = new Map();
    this.electionTimer = null;
    this.heartbeatTimer = null;
    this.started = false;
    this.applyPromise = null;
    this.applyQueue = [];
    this.proposeChain = Promise.resolve();
    this.rpcChain = Promise.resolve();
  }

  async start() {
    const state = await readJsonFile(path.join(path.dirname(this.store.filePath), 'state.json'));
    if (state) {
      this.currentTerm = state.currentTerm || 0;
      this.votedFor = state.votedFor === undefined ? null : state.votedFor;
    }
    this.commitIndex = 0;
    this.lastApplied = 0;
    this.started = true;
    if (this.voterIds.length === 1 && this.voterIds[0] === this.selfId) {
      await this._becomeLeader();
      await this._applyCommitted();
      return;
    }
    this._resetElectionTimer();
  }

  async stop() {
    this.started = false;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.electionTimer = null;
    this.heartbeatTimer = null;
    for (const pending of this.pendingProposals.values()) {
      clearTimeout(pending.timer);
      pending.reject(err(E.SERVER_SHUTTING_DOWN, 'raft node stopping'));
    }
    this.pendingProposals.clear();
  }

  isLeader() {
    return this.role === 'leader';
  }

  _persistState() {
    const dir = path.dirname(this.store.filePath);
    return atomicWriteJson(path.join(dir, 'state.json'), { currentTerm: this.currentTerm, votedFor: this.votedFor });
  }

  _resetElectionTimer() {
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (!this.started) return;
    const timeout = randomBetween(this.electionTimeoutMs, this.electionTimeoutMs * 2);
    this.electionTimer = setTimeout(() => {
      this._startElection().catch(e => this.log.error('election failed', { error: e.message }));
    }, timeout);
    this.electionTimer.unref && this.electionTimer.unref();
  }

  async _startElection() {
    if (!this.started || this.role === 'leader') return;
    this.role = 'candidate';
    this.currentTerm += 1;
    const electionTerm = this.currentTerm;
    this.votedFor = this.selfId;
    this.leaderId = null;
    this._notifyLeadership(null, this.currentTerm);
    await this._persistState();
    this.log.info('starting election', { term: this.currentTerm, self: this.selfId });
    const lastLogIndex = this.store.lastIndex();
    const lastLogTerm = lastLogIndex > 0 ? this.store.entryAt(lastLogIndex).term : 0;
    let votes = 1;
    const majority = Math.floor(this.voterIds.length / 2) + 1;
    for (const voterId of this.voterIds) {
      if (voterId === this.selfId) continue;
      this.sendRpc(voterId, API.RAFT_VOTE, w => {
        w.i32(this.currentTerm).i32(this.selfId).i32(lastLogIndex).i32(lastLogTerm);
      }, r => ({ term: r.i32(), granted: r.u8() !== 0 }), 3000).then(reply => {
        if (reply.term > this.currentTerm) {
          this._stepDown(reply.term);
          return;
        }
        if (this.role !== 'candidate' || this.currentTerm !== electionTerm) return;
        if (reply.granted) votes += 1;
        if (votes >= majority && this.role === 'candidate') {
          this._becomeLeader().catch(e => this.log.error('leader transition failed', { error: e.message }));
        }
      }).catch(() => { });
    }
    this._resetElectionTimer();
  }

  _notifyLeadership(leaderId, term) {
    if (this.notifiedLeader === leaderId) return;
    this.notifiedLeader = leaderId;
    if (this.onLeadershipChange) this.onLeadershipChange(leaderId, term);
  }

  _stepDown(term) {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
      this._persistState().catch(e => this.log.error('raft state persist failed', { error: e.message }));
    }
    if (this.role !== 'follower') {
      const wasLeader = this.role === 'leader';
      this.role = 'follower';
      if (wasLeader) {
        this.leaderId = null;
        this._notifyLeadership(null, this.currentTerm);
      }
      for (const pending of this.pendingProposals.values()) {
        clearTimeout(pending.timer);
        pending.reject(err(E.NOT_CONTROLLER, 'leadership lost'));
      }
      this.pendingProposals.clear();
    }
    this._resetElectionTimer();
  }

  async _becomeLeader() {
    this.role = 'leader';
    this.leaderId = this.selfId;
    this._notifyLeadership(this.selfId, this.currentTerm);
    for (const voterId of this.voterIds) {
      this.nextIndex.set(voterId, this.store.lastIndex() + 1);
      this.matchIndex.set(voterId, 0);
    }
    this.log.info('became raft leader', { term: this.currentTerm, self: this.selfId });
    const noopAppend = this.proposeChain.then(() => this.store.append({ term: this.currentTerm, index: this.store.lastIndex() + 1, command: { op: 'noop' } }));
    this.proposeChain = noopAppend.catch(() => { });
    await noopAppend;
    if (this.role !== 'leader') return;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => {
      this._sendHeartbeats().catch(e => this.log.error('heartbeat round failed', { error: e.message }));
    }, this.heartbeatMs);
    this.heartbeatTimer.unref && this.heartbeatTimer.unref();
    this._resetElectionTimer();
    await this._sendHeartbeats();
    this._advanceCommit();
    await this._applyCommitted();
  }

  async _sendHeartbeats() {
    if (this.role !== 'leader' || !this.started) return;
    for (const voterId of this.voterIds) {
      if (voterId === this.selfId) continue;
      this._sendAppendEntries(voterId).catch(() => { });
    }
  }

  async _sendAppendEntries(peerId) {
    if (this.role !== 'leader') return;
    const nextIdx = this.nextIndex.get(peerId) || 1;
    const prevLogIndex = nextIdx - 1;
    const prevEntry = prevLogIndex > 0 ? this.store.entryAt(prevLogIndex) : null;
    const prevLogTerm = prevEntry ? prevEntry.term : 0;
    const entries = [];
    for (let i = nextIdx; i <= this.store.lastIndex() && entries.length < 500; i++) {
      entries.push(this.store.entryAt(i));
    }
    await this.sendRpc(peerId, API.RAFT_APPEND, w => {
      w.i32(this.currentTerm).i32(this.selfId).i32(prevLogIndex).i32(prevLogTerm).i32(this.commitIndex).i32(entries.length);
      for (const e of entries) {
        w.i32(e.term).i32(e.index).string(JSON.stringify(e.command));
      }
    }, r => ({ term: r.i32(), success: r.u8() !== 0, matchIndex: r.i32(), conflictIndex: r.i32() }), 5000).then(reply => {
      if (reply.term > this.currentTerm) {
        this._stepDown(reply.term);
        return;
      }
      if (this.role !== 'leader') return;
      if (reply.success) {
        this.matchIndex.set(peerId, Math.max(this.matchIndex.get(peerId) || 0, reply.matchIndex));
        this.nextIndex.set(peerId, reply.matchIndex + 1);
        this._advanceCommit();
      } else {
        let ni = this.nextIndex.get(peerId) || 1;
        if (reply.conflictIndex > 0) ni = Math.min(ni - 1, reply.conflictIndex);
        else ni = ni - 1;
        this.nextIndex.set(peerId, Math.max(1, ni));
      }
    }).catch(() => { });
  }

  _advanceCommit() {
    if (this.role !== 'leader') return;
    const matches = [...this.matchIndex.values(), this.store.lastIndex()].sort((a, b) => a - b);
    const majority = Math.floor(this.voterIds.length / 2) + 1;
    const majorityMatch = matches[matches.length - majority];
    if (majorityMatch !== undefined && majorityMatch > this.commitIndex) {
      const entry = this.store.entryAt(majorityMatch);
      if (entry && entry.term === this.currentTerm) {
        this.commitIndex = majorityMatch;
        this._applyCommitted().catch(e => this.log.error('apply failed', { error: e.message }));
        this._sendHeartbeats().catch(() => { });
      }
    }
  }

  _applyCommitted() {
    if (this.applyPromise) return this.applyPromise;
    const run = async () => {
      while (this.lastApplied < this.commitIndex) {
        this.lastApplied += 1;
        const entry = this.store.entryAt(this.lastApplied);
        if (!entry) break;
        let result = { ok: true };
        try {
          result = await this.onApply(entry.command, this.lastApplied) || { ok: true };
        } catch (e) {
          this.log.error('metadata apply failed', { index: this.lastApplied, error: e.message, command: JSON.stringify(entry.command).slice(0, 300) });
          result = { ok: false, code: E.UNKNOWN, message: e.message };
        }
        const pending = this.pendingProposals.get(this.lastApplied);
        if (pending) {
          this.pendingProposals.delete(this.lastApplied);
          clearTimeout(pending.timer);
          pending.resolve(result);
        }
      }
    };
    this.applyPromise = run().finally(() => { this.applyPromise = null; });
    return this.applyPromise;
  }

  propose(command) {
    if (this.role !== 'leader') {
      return Promise.reject(err(E.NOT_CONTROLLER, 'not the controller'));
    }
    const run = this.proposeChain.then(() => this._proposeInner(command));
    this.proposeChain = run.catch(() => { });
    return run;
  }

  _proposeInner(command) {
    if (this.role !== 'leader') {
      return Promise.reject(err(E.NOT_CONTROLLER, 'not the controller'));
    }
    const index = this.store.lastIndex() + 1;
    const entry = { term: this.currentTerm, index, command };
    return new Promise((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        this.pendingProposals.delete(index);
        reject(err(E.REQUEST_TIMEOUT, 'proposal not committed in time'));
      }, 10000);
      timer.unref && timer.unref();
      this.pendingProposals.set(index, {
        resolve: v => { if (!settled) { settled = true; resolve(v); } },
        reject: e => { if (!settled) { settled = true; reject(e); } },
        timer
      });
      this.store.append(entry).then(() => {
        this._sendHeartbeats().then(() => {
          this._advanceCommit();
        }).catch(() => { });
      }).catch(e => {
        this.pendingProposals.delete(index);
        clearTimeout(timer);
        if (!settled) { settled = true; reject(e); }
      });
    });
  }

  handleVote(reader, fromBrokerId) {
    const payload = {
      term: reader.i32(),
      candidateId: reader.i32(),
      lastLogIndex: reader.i32(),
      lastLogTerm: reader.i32()
    };
    const run = this.rpcChain.then(() => this._handleVoteInner(payload, fromBrokerId));
    this.rpcChain = run.catch(() => { });
    return run;
  }

  async _handleVoteInner(payload, fromBrokerId) {
    const term = payload.term;
    const candidateId = payload.candidateId;
    const lastLogIndex = payload.lastLogIndex;
    const lastLogTerm = payload.lastLogTerm;
    let granted = false;
    if (term > this.currentTerm) {
      this._stepDown(term);
    }
    if (term === this.currentTerm) {
      const myLastIndex = this.store.lastIndex();
      const myLastTerm = myLastIndex > 0 ? this.store.entryAt(myLastIndex).term : 0;
      const upToDate = lastLogTerm > myLastTerm || (lastLogTerm === myLastTerm && lastLogIndex >= myLastIndex);
      if ((this.votedFor === null || this.votedFor === candidateId) && upToDate) {
        granted = true;
        this.votedFor = candidateId;
        await this._persistState();
        this._resetElectionTimer();
      }
    }
    return { write: w => { w.i32(this.currentTerm).u8(granted ? 1 : 0); } };
  }

  handleAppendEntries(reader, fromBrokerId) {
    const term = reader.i32();
    const leaderId = reader.i32();
    const prevLogIndex = reader.i32();
    const prevLogTerm = reader.i32();
    const leaderCommit = reader.i32();
    const entryCount = reader.i32();
    const entries = [];
    for (let i = 0; i < entryCount; i++) {
      const eTerm = reader.i32();
      const eIndex = reader.i32();
      const commandJson = reader.string();
      entries.push({ term: eTerm, index: eIndex, command: JSON.parse(commandJson) });
    }
    const payload = { term, leaderId, prevLogIndex, prevLogTerm, leaderCommit, entries };
    const run = this.rpcChain.then(() => this._handleAppendEntriesInner(payload, fromBrokerId));
    this.rpcChain = run.catch(() => { });
    return run;
  }

  async _handleAppendEntriesInner(payload, fromBrokerId) {
    const term = payload.term;
    const leaderId = payload.leaderId;
    const prevLogIndex = payload.prevLogIndex;
    const prevLogTerm = payload.prevLogTerm;
    const leaderCommit = payload.leaderCommit;
    const entries = payload.entries;
    let success = false;
    let conflictIndex = 0;
    let matchIndex = 0;
    if (term < this.currentTerm) {
      return { write: w => { w.i32(this.currentTerm).u8(0).i32(0).i32(0); } };
    }
    if (term > this.currentTerm || this.role !== 'follower') {
      this._stepDown(term);
    }
    this.leaderId = leaderId;
    this._notifyLeadership(leaderId, term);
    this._resetElectionTimer();
    if (prevLogIndex > this.store.lastIndex()) {
      conflictIndex = this.store.lastIndex() + 1;
    } else if (prevLogIndex > 0) {
      const existing = this.store.entryAt(prevLogIndex);
      if (existing && existing.term !== prevLogTerm) {
        conflictIndex = prevLogIndex;
        for (let i = prevLogIndex; i >= 1; i--) {
          const e = this.store.entryAt(i);
          if (!e || e.term !== existing.term) { conflictIndex = i + 1; break; }
          conflictIndex = i;
        }
      }
    }
    if (conflictIndex === 0) {
      let lastNewIndex = prevLogIndex;
      for (const entry of entries) {
        const existing = this.store.entryAt(entry.index);
        if (existing && existing.term !== entry.term) {
          await this.store.truncateFrom(entry.index);
        }
        if (!this.store.entryAt(entry.index)) {
          if (entry.index !== this.store.lastIndex() + 1) {
            conflictIndex = this.store.lastIndex() + 1;
            break;
          }
          await this.store.append(entry);
        }
        lastNewIndex = entry.index;
      }
      if (conflictIndex === 0) {
        success = true;
        matchIndex = lastNewIndex;
        if (leaderCommit > this.commitIndex) {
          this.commitIndex = Math.min(leaderCommit, this.store.lastIndex());
          this._applyCommitted().catch(e => this.log.error('apply failed', { error: e.message }));
        }
      }
    }
    return { write: w => { w.i32(this.currentTerm).u8(success ? 1 : 0).i32(matchIndex).i32(conflictIndex); } };
  }

  leaderHint() {
    return this.role === 'leader' ? this.selfId : this.leaderId;
  }
}

module.exports = {
  RaftLogStore, RaftNode,
};
