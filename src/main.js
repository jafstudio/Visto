#!/usr/bin/env node
const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const net = require('net');

const {
  VERSION, PRODUCT_NAME, PROTOCOL_VERSION, HTTP_PREFIX, API,
  E, VistoError, err, nowMs, sleep,
  crc32c, murmur2, partitionForKey, pbkdf2Hash, verifyPasswordHash,
  ensureDir, atomicWriteJson, readJsonFile, Logger, ByteWriter,
  ByteReader, encodeFrame, FrameDecoder, MetricsRegistry, parseBatchHeader,
  parseBatchRecords, buildRecordBatch, VistoConnection, Producer, Consumer,
  Admin,
} = require('./api.js');
const { parseScalar, Config, loadConfig, MetadataState, ClusterBus } = require('./metadata.js');
const { RaftLogStore, RaftNode } = require('./raft.js');
const { GroupCoordinator, TransactionCoordinator } = require('./transactions.js');
const {
  LogSegment, ProducerStateManager, PartitionLog, PartitionManager, ClientServer,
  BrokerEngine, HttpApiServer,
} = require('./broker.js');

function parseCliArgs(argv) {
  const positional = [];
  const flags = {};
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--') {
      for (let j = i + 1; j < argv.length; j++) positional.push(argv[j]);
      break;
    }
    if (arg.startsWith('--')) {
      const body = arg.slice(2);
      const eq = body.indexOf('=');
      if (eq >= 0) {
        flags[body.slice(0, eq)] = body.slice(eq + 1);
      } else if (body === 'help') {
        flags.help = 'true';
      } else {
        const next = argv[i + 1];
        if (next !== undefined && !next.startsWith('--')) {
          flags[body] = next;
          i++;
        } else {
          flags[body] = 'true';
        }
      }
    } else {
      positional.push(arg);
    }
  }
  return { positional, flags };
}

function parseBrokersFlag(flags) {
  const raw = flags.brokers || flags.broker || '127.0.0.1:9092';
  return raw.split(',').map(item => {
    const [host, port] = item.split(':');
    return { host: host || '127.0.0.1', port: parseInt(port || '9092', 10) };
  });
}

function parseAuth(flags) {
  const username = flags.user || process.env.JAF_USER;
  const password = flags.password || process.env.JAF_PASSWORD;
  if (username && password !== undefined) return { username, password };
  return null;
}

function printCliHelp() {
  const lines = [
    PRODUCT_NAME + ' ' + VERSION,
    '',
    'Usage: node main.js <command> [options]',
    '',
    'Commands:',
    '  start                          start broker (uses --config)',
    '  stop                           stop broker via pidfile or remote api',
    '  version                        print version',
    '  init                           initialize storage directory',
    '  doctor                         validate configuration and environment',
    '  topic create     --name n [--partitions p] [--replication-factor r] [--config k=v,...]',
    '  topic list                     list topics',
    '  topic describe   --name n      show topic details',
    '  topic delete     --name n      delete topic',
    '  topic partitions --name n --count c   add partitions',
    '  produce          --topic t --value v [--key k] [--repeat n] [--file f]',
    '  consume          --topic t [--group g] [--from beginning|end] [--offset n] [--count n]',
    '  groups list                    list consumer groups',
    '  groups describe  --group g     show group state and offsets',
    '  offsets          --topic t [--group g]   show log and committed offsets',
    '  cluster status                 show cluster state',
    '  broker info                    show broker stats via http api',
    '  user add         --name u --password p [--roles admin,producer] [--acl topic:read,write] [--config f]',
    '',
    'Common options:',
    '  --config file        configuration file (json)',
    '  --brokers h:p,h:p    target brokers (default 127.0.0.1:9092)',
    '  --user/--password    credentials when security is enabled',
    '  --http-port port     http api port for broker info (default 9094)'
  ];
  for (const line of lines) console.log(line);
}

async function runCli(argv) {
  const { positional, flags } = parseCliArgs(argv);
  const command = positional[0];
  const sub = positional[1];
  if (!command || command === 'help' || flags.help) {
    printCliHelp();
    return 0;
  }
  if (command === 'version') {
    console.log(PRODUCT_NAME + ' ' + VERSION);
    return 0;
  }
  if (command === 'start') {
    return await cliStartBroker(flags);
  }
  if (command === 'stop') {
    return await cliStopBroker(flags);
  }
  if (command === 'init') {
    return await cliInit(flags);
  }
  if (command === 'doctor') {
    return await cliDoctor(flags);
  }
  if (command === 'user') {
    if (sub === 'add') return await cliUserAdd(positional.slice(2), flags);
    console.error('unknown user subcommand: ' + sub);
    return 1;
  }
  if (command === 'topic') {
    return await cliTopic(sub, positional.slice(2), flags);
  }
  if (command === 'produce') {
    return await cliProduce(flags);
  }
  if (command === 'consume') {
    return await cliConsume(flags);
  }
  if (command === 'groups') {
    return await cliGroups(sub, flags);
  }
  if (command === 'offsets') {
    return await cliOffsets(flags);
  }
  if (command === 'cluster') {
    if (sub === 'status') return await cliClusterStatus(flags);
    console.error('unknown cluster subcommand: ' + sub);
    return 1;
  }
  if (command === 'broker') {
    if (sub === 'info') return await cliBrokerInfo(flags);
    console.error('unknown broker subcommand: ' + sub);
    return 1;
  }
  console.error('unknown command: ' + command);
  printCliHelp();
  return 1;
}

async function cliStartBroker(flags) {
  const config = loadConfig({ configFile: flags.config, argv: process.argv.slice(2) });
  const logger = new Logger({ level: config.get('logging.level'), file: config.get('logging.file'), json: config.get('logging.json') });
  process.on('uncaughtException', e => {
    logger.error('uncaught exception', { error: e.message, stack: String(e.stack || '').split('\n').slice(0, 4).join(' | ') });
  });
  process.on('unhandledRejection', e => {
    logger.error('unhandled rejection', { error: e && e.message ? e.message : String(e) });
  });
  const dataDir = path.resolve(config.get('storage.dataDir'));
  const pidFile = path.join(dataDir, 'broker.pid');
  await ensureDir(dataDir);
  const existingPid = await readJsonFile(pidFile);
  if (existingPid && existingPid.pid) {
    try {
      process.kill(existingPid.pid, 0);
      throw err(E.INVALID_CONFIG, 'broker already running with pid ' + existingPid.pid + ' (pidfile ' + pidFile + ')');
    } catch (e) {
      if (e.code === E.INVALID_CONFIG) throw e;
    }
  }
  const engine = new BrokerEngine(config, logger);
  let shuttingDown = false;
  const shutdown = async signal => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info('signal received, shutting down', { signal });
    try {
      await engine.shutdown(signal);
    } finally {
      try { await fsp.unlink(pidFile); } catch (e) { }
      process.exit(0);
    }
  };
  process.on('SIGTERM', () => { shutdown('SIGTERM'); });
  process.on('SIGINT', () => { shutdown('SIGINT'); });
  await engine.start();
  await atomicWriteJson(pidFile, { pid: process.pid, brokerId: config.get('broker.id'), startedAtMs: nowMs() });
  logger.info('pidfile written', { pidFile });
  await new Promise(() => { });
  return 0;
}

async function cliStopBroker(flags) {
  if (flags.host || flags['http-port'] || flags.url) {
    const host = flags.host || '127.0.0.1';
    const port = parseInt(flags['http-port'] || '9094', 10);
    const headers = {};
    const auth = parseAuth(flags);
    if (auth) headers.authorization = 'Basic ' + Buffer.from(auth.username + ':' + auth.password).toString('base64');
    const response = await fetch('http:' + HTTP_PREFIX + host + ':' + port + '/v1/admin/shutdown', {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...headers },
      body: JSON.stringify({ delayMs: 100 })
    });
    const body = await response.json().catch(() => ({}));
    console.log(JSON.stringify({ status: response.status, body }, null, 2));
    return response.status === 200 ? 0 : 1;
  }
  const config = loadConfig({ configFile: flags.config, argv: process.argv.slice(2), skipSecurityValidation: true });
  const dataDir = path.resolve(config.get('storage.dataDir'));
  const pidFile = path.join(dataDir, 'broker.pid');
  const info = await readJsonFile(pidFile);
  if (!info || !info.pid) {
    console.error('no pidfile at ' + pidFile + '; use --host/--http-port for remote shutdown');
    return 1;
  }
  try {
    process.kill(info.pid, 'SIGTERM');
  } catch (e) {
    console.error('cannot signal pid ' + info.pid + ': ' + e.message);
    return 1;
  }
  const deadline = nowMs() + 30000;
  while (nowMs() < deadline) {
    try {
      process.kill(info.pid, 0);
      await sleep(200);
    } catch (e) {
      console.log('broker stopped (pid ' + info.pid + ')');
      return 0;
    }
  }
  console.error('broker did not stop within 30s');
  return 1;
}

async function cliInit(flags) {
  const config = loadConfig({ configFile: flags.config, argv: process.argv.slice(2), skipSecurityValidation: true });
  const dataDir = path.resolve(config.get('storage.dataDir'));
  await ensureDir(dataDir);
  await ensureDir(path.join(dataDir, 'topics'));
  await ensureDir(path.join(dataDir, 'groups'));
  await ensureDir(path.join(dataDir, 'transactions'));
  await ensureDir(path.join(dataDir, 'raft'));
  console.log('initialized storage at ' + dataDir);
  return 0;
}

async function cliDoctor(flags) {
  const problems = [];
  const checks = [];
  const nodeMajor = parseInt(process.versions.node.split('.')[0], 10);
  checks.push({ check: 'node version', result: process.versions.node, ok: nodeMajor >= 18 });
  if (nodeMajor < 18) problems.push('node >= 18 required');
  let config = null;
  try {
    config = loadConfig({ configFile: flags.config, argv: process.argv.slice(2) });
    checks.push({ check: 'configuration', result: 'valid', ok: true });
  } catch (e) {
    checks.push({ check: 'configuration', result: e.message, ok: false });
    problems.push('configuration invalid');
  }
  if (config) {
    const dataDir = path.resolve(config.get('storage.dataDir'));
    try {
      await ensureDir(dataDir);
      const probe = path.join(dataDir, '.probe-' + process.pid);
      await fsp.writeFile(probe, 'x');
      await fsp.unlink(probe);
      checks.push({ check: 'data directory writable', result: dataDir, ok: true });
    } catch (e) {
      checks.push({ check: 'data directory writable', result: e.message, ok: false });
      problems.push('data directory not writable');
    }
    for (const [name, port, host] of [['client port', config.get('broker.port'), config.get('broker.host')], ['cluster port', config.get('broker.clusterPort'), config.get('broker.clusterBindHost')], ['http port', config.get('broker.httpPort'), config.get('broker.httpHost')]]) {
      if (port === 0) continue;
      const free = await new Promise(resolve => {
        const srv = net.createServer();
        srv.once('error', () => resolve(false));
        srv.listen(port, host === '0.0.0.0' ? undefined : host, () => srv.close(() => resolve(true)));
      });
      checks.push({ check: name + ' available (' + host + ':' + port + ')', result: free ? 'free' : 'in use', ok: free });
      if (!free) problems.push(name + ' in use');
    }
    if (config.get('security.tls.enabled')) {
      try {
        fs.accessSync(config.get('security.tls.certFile'), fs.constants.R_OK);
        fs.accessSync(config.get('security.tls.keyFile'), fs.constants.R_OK);
        checks.push({ check: 'tls certificates', result: 'readable', ok: true });
      } catch (e) {
        checks.push({ check: 'tls certificates', result: e.message, ok: false });
        problems.push('tls files unreadable');
      }
    }
    try {
      const stat = await fsp.statfs(dataDir);
      const freeBytes = Number(stat.bfree) * Number(stat.bsize);
      checks.push({ check: 'disk free', result: (freeBytes / 1048576).toFixed(0) + ' MB', ok: freeBytes > 104857600 });
      if (freeBytes <= 104857600) problems.push('less than 100MB free in data directory');
    } catch (e) {
      checks.push({ check: 'disk free', result: 'unknown', ok: true });
    }
  }
  for (const check of checks) {
    console.log((check.ok ? '  OK ' : 'FAIL ') + check.check + ': ' + check.result);
  }
  if (problems.length) {
    console.error('doctor found ' + problems.length + ' problem(s)');
    return 1;
  }
  console.log('all checks passed');
  return 0;
}

async function cliUserAdd(positional, flags) {
  const configFile = flags.config;
  if (!configFile) {
    console.error('--config <file> is required for user add');
    return 1;
  }
  const name = flags.name || positional[0];
  const password = flags.password || positional[1];
  if (!name || !password) {
    console.error('user add requires --name and --password');
    return 1;
  }
  const raw = await fsp.readFile(configFile, 'utf8');
  const configJson = JSON.parse(raw);
  if (!configJson.security) configJson.security = {};
  if (!Array.isArray(configJson.security.users)) configJson.security.users = [];
  if (configJson.security.users.find(u => u.username === name)) {
    console.error('user ' + name + ' already exists');
    return 1;
  }
  const roles = (flags.roles || 'admin').split(',').map(s => s.trim()).filter(Boolean);
  const acls = [];
  const aclRaw = flags.acl || flags.acls;
  if (aclRaw) {
    for (const part of String(aclRaw).split(';')) {
      const sep = part.lastIndexOf(':');
      const topic = part.slice(0, sep);
      const ops = sep >= 0 ? part.slice(sep + 1) : '';
      if (topic && ops) acls.push({ topic: topic.trim(), ops: ops.split(/[|,]/).map(s => s.trim()).filter(Boolean) });
    }
  }
  configJson.security.users.push({ username: name, passwordHash: pbkdf2Hash(password), roles, acls });
  await fsp.writeFile(configFile, JSON.stringify(configJson, null, 2) + '\n');
  console.log('user ' + name + ' added with roles [' + roles.join(', ') + ']');
  return 0;
}

async function cliTopic(sub, positional, flags) {
  const brokers = parseBrokersFlag(flags);
  const auth = parseAuth(flags);
  const admin = new Admin({ brokers, auth });
  try {
    await admin.connect();
    if (sub === 'create') {
      const name = flags.name;
      if (!name) throw err(E.INVALID_REQUEST, '--name required');
      const configs = {};
      if (flags['topic-config']) {
        for (const pair of String(flags['topic-config']).split(',')) {
          const [k, v] = pair.split('=');
          if (k) configs[k.trim()] = parseScalar(v);
        }
      }
      const result = await admin.createTopic({
        topic: name,
        numPartitions: parseInt(flags.partitions || '1', 10),
        replicationFactor: parseInt(flags['replication-factor'] || '1', 10),
        configs
      });
      console.log('created topic ' + result.name);
      return 0;
    }
    if (sub === 'list') {
      const topics = await admin.listTopics();
      for (const t of topics) {
        console.log(t.name + ' partitions=' + t.partitions.length);
      }
      return 0;
    }
    if (sub === 'describe') {
      const name = flags.name;
      if (!name) throw err(E.INVALID_REQUEST, '--name required');
      const topic = await admin.describeTopic(name);
      console.log(JSON.stringify(topic, null, 2));
      return 0;
    }
    if (sub === 'delete') {
      const name = flags.name;
      if (!name) throw err(E.INVALID_REQUEST, '--name required');
      await admin.deleteTopic(name);
      console.log('deleted topic ' + name);
      return 0;
    }
    if (sub === 'partitions') {
      const name = flags.name;
      const count = parseInt(flags.count || '0', 10);
      if (!name || !count) throw err(E.INVALID_REQUEST, '--name and --count required');
      const topic = await admin.createPartitions(name, count);
      console.log('topic ' + name + ' now has ' + topic.partitions.length + ' partitions');
      return 0;
    }
    console.error('unknown topic subcommand: ' + sub);
    return 1;
  } finally {
    await admin.close().catch(() => { });
  }
}

async function cliProduce(flags) {
  const brokers = parseBrokersFlag(flags);
  const auth = parseAuth(flags);
  const topic = flags.topic;
  if (!topic) throw err(E.INVALID_REQUEST, '--topic required');
  const producer = new Producer({
    brokers,
    auth,
    acks: flags.acks || 'all',
    lingerMs: parseInt(flags.linger || '5', 10)
  });
  let values = [];
  if (flags.file) {
    const content = await fsp.readFile(flags.file, 'utf8');
    values = content.split('\n').filter(l => l.length > 0);
  } else {
    values = [flags.value === undefined ? 'hello-from-jaf-visto' : flags.value];
  }
  const repeat = parseInt(flags.repeat || flags.count || '1', 10);
  const interval = parseInt(flags.interval || '0', 10);
  try {
    await producer.connect();
    const started = nowMs();
    let produced = 0;
    for (let r = 0; r < repeat; r++) {
      const messages = values.map((v, i) => {
        const value = repeat > 1 && !flags.file ? v + '-' + (r * values.length + i) : v;
        const message = { value, timestamp: nowMs() };
        if (flags.key !== undefined) message.key = flags.key + (repeat > 1 ? '-' + r : '');
        if (flags.partition !== undefined) message.partition = parseInt(flags.partition, 10);
        return message;
      });
      const results = await producer.send(topic, messages);
      produced += results.length;
      if (interval > 0 && r < repeat - 1) await sleep(interval);
    }
    await producer.flush(30000);
    const elapsed = (nowMs() - started) / 1000;
    console.log('produced ' + produced + ' messages in ' + elapsed.toFixed(2) + 's (' + (produced / elapsed).toFixed(0) + ' msg/s)');
  } finally {
    await producer.close(10000).catch(() => { });
  }
  return 0;
}

async function cliConsume(flags) {
  const brokers = parseBrokersFlag(flags);
  const auth = parseAuth(flags);
  const topic = flags.topic;
  if (!topic) throw err(E.INVALID_REQUEST, '--topic required');
  const groupId = flags.group || null;
  const count = parseInt(flags.count || '0', 10);
  const timeoutMs = parseInt(flags['timeout-ms'] || '10000', 10);
  const consumer = new Consumer({
    brokers,
    auth,
    groupId,
    autoOffsetReset: flags.from === 'end' ? 'latest' : 'earliest',
    autoCommit: !!groupId,
    isolationLevel: flags.isolation === 'read_committed' ? 'read_committed' : 'read_uncommitted',
    maxPollRecords: parseInt(flags['max-records'] || '500', 10)
  });
  let consumed = 0;
  let running = true;
  const stop = () => { running = false; };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
  try {
    await consumer.connect();
    if (groupId) {
      await consumer.subscribe([topic]);
    } else {
      let partitions;
      if (flags.partition !== undefined) {
        partitions = [parseInt(flags.partition, 10)];
      } else {
        await consumer.pool.refreshMetadata([topic]);
        const meta = consumer.pool.metadata.topics.get(topic);
        if (!meta) throw err(E.UNKNOWN_TOPIC_OR_PARTITION, 'unknown topic ' + topic);
        partitions = meta.partitions.map((p, i) => i);
      }
      await consumer.assign(partitions.map(p => ({ topic, partition: p, offset: flags.offset !== undefined ? parseInt(flags.offset, 10) : undefined })));
    }
    const started = nowMs();
    while (running && (count === 0 || consumed < count)) {
      const records = await consumer.poll(500);
      for (const record of records) {
        if (count > 0 && consumed >= count) break;
        consumed++;
        const key = record.key === null ? null : record.key.toString('utf8');
        const value = record.value === null ? null : record.value.toString('utf8');
        console.log(JSON.stringify({ topic: record.topic, partition: record.partition, offset: record.offset, timestamp: record.timestamp, key, value, headers: record.headers }));
      }
      if (!records.length && nowMs() - started > timeoutMs) break;
    }
    if (count > 0 && consumed < count) {
      console.error('only received ' + consumed + ' of ' + count + ' requested messages');
    }
  } finally {
    await consumer.close().catch(() => { });
    process.off('SIGINT', stop);
    process.off('SIGTERM', stop);
  }
  return 0;
}

async function cliGroups(sub, flags) {
  const brokers = parseBrokersFlag(flags);
  const auth = parseAuth(flags);
  const admin = new Admin({ brokers, auth });
  try {
    await admin.connect();
    if (sub === 'list') {
      const groups = await admin.listGroups();
      for (const g of groups) {
        console.log((g.groupId || '(unreachable broker ' + g.coordinator + ')') + ' state=' + (g.state || '?') + ' members=' + (g.members || 0) + ' coordinator=' + g.coordinator);
      }
      return 0;
    }
    if (sub === 'describe') {
      const groupId = flags.group;
      if (!groupId) throw err(E.INVALID_REQUEST, '--group required');
      const described = await admin.describeGroup(groupId);
      console.log(JSON.stringify(described, null, 2));
      return 0;
    }
    console.error('unknown groups subcommand: ' + sub);
    return 1;
  } finally {
    await admin.close().catch(() => { });
  }
}

async function cliOffsets(flags) {
  const brokers = parseBrokersFlag(flags);
  const auth = parseAuth(flags);
  const topic = flags.topic;
  if (!topic) throw err(E.INVALID_REQUEST, '--topic required');
  const admin = new Admin({ brokers, auth });
  try {
    await admin.connect();
    const offsets = await admin.listOffsets(topic, { timestamp: 'earliest' });
    const latest = await admin.listOffsets(topic, { timestamp: 'latest' });
    let committed = {};
    if (flags.group) {
      const described = await admin.describeGroup(flags.group);
      for (const entry of described.committedOffsets) {
        committed[entry.topic + ':' + entry.partition] = entry.offset;
      }
    }
    for (let i = 0; i < offsets.length; i++) {
      const key = topic + ':' + offsets[i].partition;
      console.log('partition=' + offsets[i].partition +
        ' earliest=' + offsets[i].offset +
        ' latest=' + (latest[i] ? latest[i].offset : '?') +
        (flags.group ? ' committed=' + (committed[key] !== undefined ? committed[key] : '-') : ''));
    }
    return 0;
  } finally {
    await admin.close().catch(() => { });
  }
}

async function cliClusterStatus(flags) {
  const brokers = parseBrokersFlag(flags);
  const auth = parseAuth(flags);
  const admin = new Admin({ brokers, auth });
  try {
    await admin.connect();
    const info = await admin.clusterInfo();
    const groups = await admin.listGroups().catch(() => []);
    const clusterId = (admin.pool.bootstrapConn && admin.pool.bootstrapConn.clusterId) || 'unknown';
    console.log('clusterId: ' + clusterId);
    console.log('controller: broker ' + info.controllerId);
    console.log('brokers:');
    for (const broker of info.brokers) {
      console.log('  id=' + broker.id + ' ' + broker.host + ':' + broker.port);
    }
    console.log('topics: ' + info.topics.length);
    for (const topic of info.topics) {
      console.log('  ' + topic.name + ' partitions=' + topic.partitions);
    }
    console.log('groups: ' + groups.filter(g => g.groupId).length);
    return 0;
  } finally {
    await admin.close().catch(() => { });
  }
}

async function cliBrokerInfo(flags) {
  const host = flags.host || '127.0.0.1';
  const port = parseInt(flags['http-port'] || '9094', 10);
  const headers = {};
  const auth = parseAuth(flags);
  if (auth) headers.authorization = 'Basic ' + Buffer.from(auth.username + ':' + auth.password).toString('base64');
  const response = await fetch('http:' + HTTP_PREFIX + host + ':' + port + '/v1/broker', { headers });
  if (response.status !== 200) {
    console.error('http api returned ' + response.status);
    return 1;
  }
  const info = await response.json();
  console.log(JSON.stringify(info, null, 2));
  return 0;
}

const jafVistoExports = {
  VERSION,
  PRODUCT_NAME,
  PROTOCOL_VERSION,
  ERROR_CODES: E,
  VistoError,
  API,
  Producer,
  Consumer,
  Admin,
  VistoConnection,
  BrokerEngine,
  ClientServer,
  HttpApiServer,
  PartitionLog,
  ProducerStateManager,
  GroupCoordinator,
  TransactionCoordinator,
  RaftNode,
  RaftLogStore,
  MetadataState,
  ClusterBus,
  PartitionManager,
  LogSegment,
  MetricsRegistry,
  Logger,
  ByteWriter,
  ByteReader,
  encodeFrame,
  FrameDecoder,
  buildRecordBatch,
  parseBatchHeader,
  parseBatchRecords,
  murmur2,
  crc32c,
  partitionForKey,
  loadConfig,
  Config,
  pbkdf2Hash,
  verifyPasswordHash,
  runCli
};

module.exports = jafVistoExports;

if (require.main === module) {
  runCli(process.argv.slice(2)).then(code => {
    process.exit(code === undefined ? 0 : code);
  }).catch(e => {
    if (e instanceof VistoError) {
      console.error('error [' + e.code + ']: ' + e.message);
    } else {
      console.error('error: ' + (e && e.message ? e.message : String(e)));
    }
    process.exit(1);
  });
}