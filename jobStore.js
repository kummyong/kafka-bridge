'use strict';

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const VALID_START_FROM = new Set(['resume', 'latest', 'earliest']);
const TOPIC_REGEX = /^[A-Za-z0-9._-]{1,249}$/;

function createError(message, status) {
  return Object.assign(new Error(message), { status });
}

function isPlainObject(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val);
}

function normalizeCluster(raw) {
  const obj = isPlainObject(raw) ? raw : {};
  let brokers = [];
  if (typeof obj.brokers === 'string') {
    brokers = obj.brokers.split(',').map((b) => b.trim()).filter(Boolean);
  } else if (Array.isArray(obj.brokers)) {
    brokers = obj.brokers
      .map((b) => (b == null ? '' : String(b).trim()))
      .filter(Boolean);
  }

  const clientId = typeof obj.clientId === 'string' && obj.clientId.trim()
    ? obj.clientId.trim()
    : 'kafka-bridge';

  const ssl = obj.ssl === true;

  const rawSasl = isPlainObject(obj.sasl) ? obj.sasl : {};
  const mechanism = typeof rawSasl.mechanism === 'string' && rawSasl.mechanism.trim()
    ? rawSasl.mechanism.trim()
    : 'none';
  const username = typeof rawSasl.username === 'string' ? rawSasl.username.trim() : '';
  const password = typeof rawSasl.password === 'string' ? rawSasl.password : '';

  return {
    brokers,
    clientId,
    ssl,
    sasl: {
      mechanism,
      username,
      password,
    },
  };
}

function maskCluster(cluster) {
  if (cluster === null || cluster === undefined) {
    return null;
  }
  const norm = normalizeCluster(cluster);
  const hasPassword = Boolean(norm.sasl.password && norm.sasl.password.length > 0);
  return {
    brokers: [...norm.brokers],
    clientId: norm.clientId,
    ssl: norm.ssl,
    sasl: {
      mechanism: norm.sasl.mechanism,
      username: norm.sasl.username,
      password: '',
      hasPassword,
    },
  };
}

function cloneCluster(cluster) {
  if (!cluster) return null;
  return {
    brokers: [...cluster.brokers],
    clientId: cluster.clientId,
    ssl: cluster.ssl,
    sasl: {
      mechanism: cluster.sasl.mechanism,
      username: cluster.sasl.username,
      password: cluster.sasl.password,
    },
  };
}

const DEFAULT_CATCH_UP_LIMIT = 1000;
const MAX_CATCH_UP_LIMIT = 1000000;

function isValidCatchUpLimit(val) {
  return typeof val === 'number' && Number.isInteger(val) && val >= 0 && val <= MAX_CATCH_UP_LIMIT;
}

function validateCatchUpLimit(rawLimit) {
  if (rawLimit === undefined) return DEFAULT_CATCH_UP_LIMIT;
  if (!isValidCatchUpLimit(rawLimit)) {
    throw createError('초당 최대 건수는 0에서 1000000 사이의 정수여야 합니다.', 400);
  }
  return rawLimit;
}

function normalizeCatchUpLimit(rawLimit) {
  return isValidCatchUpLimit(rawLimit) ? rawLimit : DEFAULT_CATCH_UP_LIMIT;
}

function cloneJob(job) {
  return {
    id: job.id,
    name: job.name,
    sourceTopic: job.sourceTopic,
    targetTopic: job.targetTopic,
    groupId: job.groupId,
    startFrom: job.startFrom,
    catchUpLimit: job.catchUpLimit,
    preserveTimestamp: job.preserveTimestamp,
    preservePartition: job.preservePartition,
    autoStart: job.autoStart,
  };
}

function cloneConfig(cfg) {
  return {
    version: 2,
    clusters: {
      source: cloneCluster(cfg.clusters.source),
      target: cloneCluster(cfg.clusters.target),
    },
    jobs: cfg.jobs.map(cloneJob),
  };
}

function validateTopic(rawTopic, label) {
  const topic = typeof rawTopic === 'string' ? rawTopic.trim() : '';
  if (!topic || topic === '.' || topic === '..' || !TOPIC_REGEX.test(topic)) {
    throw createError(`유효하지 않은 ${label} 토픽 이름입니다.`, 400);
  }
  return topic;
}

function buildValidatedJob(id, raw, existingJobs) {
  if (!isPlainObject(raw)) {
    throw createError('작업 설정은 객체여야 합니다.', 400);
  }

  const sourceTopic = validateTopic(raw.sourceTopic, '원본');
  const targetTopic = validateTopic(raw.targetTopic, '대상');

  const autoName = `${sourceTopic} → ${targetTopic}`;
  let name = typeof raw.name === 'string' ? raw.name.trim() : '';
  if (!name) {
    name = autoName;
  }
  if (name !== autoName && name.length > 100) {
    throw createError('작업 이름은 100자를 초과할 수 없습니다.', 400);
  }

  let groupId = typeof raw.groupId === 'string' ? raw.groupId.trim() : '';
  const usedGroupIds = new Set(existingJobs.filter((j) => j.id !== id).map((j) => j.groupId));
  if (!groupId) {
    const baseGroupId = `kafka-bridge-${sourceTopic}`;
    groupId = baseGroupId;
    let suffix = 2;
    while (usedGroupIds.has(groupId)) {
      groupId = `${baseGroupId}-${suffix++}`;
    }
  } else if (usedGroupIds.has(groupId)) {
    throw createError(`이미 다른 작업에서 사용 중인 컨슈머 그룹 ID입니다: ${groupId}`, 409);
  }
  if (groupId.length > 255) {
    throw createError('컨슈머 그룹 ID는 255자를 초과할 수 없습니다.', 400);
  }

  const startFrom = VALID_START_FROM.has(raw.startFrom) ? raw.startFrom : 'resume';
  const catchUpLimit = validateCatchUpLimit(raw.catchUpLimit);
  const preserveTimestamp = raw.preserveTimestamp === true;
  const preservePartition = raw.preservePartition === true;
  const autoStart = raw.autoStart === true;

  return {
    id,
    name,
    sourceTopic,
    targetTopic,
    groupId,
    startFrom,
    catchUpLimit,
    preserveTimestamp,
    preservePartition,
    autoStart,
  };
}

function isV2Format(parsed) {
  return (
    isPlainObject(parsed) &&
    parsed.version === 2 &&
    isPlainObject(parsed.clusters) &&
    ('source' in parsed.clusters) &&
    ('target' in parsed.clusters) &&
    (parsed.clusters.source === null || isPlainObject(parsed.clusters.source)) &&
    (parsed.clusters.target === null || isPlainObject(parsed.clusters.target)) &&
    Array.isArray(parsed.jobs)
  );
}

function isV1Format(parsed) {
  return (
    isPlainObject(parsed) &&
    parsed.version === undefined &&
    isPlainObject(parsed.source) &&
    isPlainObject(parsed.target)
  );
}

function convertV1ToV2(v1) {
  const sourceCluster = normalizeCluster(v1.source);
  const targetCluster = normalizeCluster(v1.target);

  const jobs = [];
  const srcTopic = typeof v1.source.topic === 'string' ? v1.source.topic.trim() : '';
  const tgtTopic = typeof v1.target.topic === 'string' ? v1.target.topic.trim() : '';

  if (srcTopic && tgtTopic) {
    const rawGroupId = typeof v1.source.groupId === 'string' ? v1.source.groupId.trim() : '';
    const groupId = rawGroupId || 'kafka-bridge-group';
    const startFrom = VALID_START_FROM.has(v1.source.startFrom) ? v1.source.startFrom : 'resume';

    jobs.push({
      id: 'job-1',
      name: `${srcTopic} → ${tgtTopic}`,
      sourceTopic: srcTopic,
      targetTopic: tgtTopic,
      groupId,
      startFrom,
      catchUpLimit: DEFAULT_CATCH_UP_LIMIT,
      preserveTimestamp: v1.target.preserveTimestamp === true,
      preservePartition: v1.target.preservePartition === true,
      autoStart: true,
    });
  }

  return {
    version: 2,
    clusters: {
      source: sourceCluster,
      target: targetCluster,
    },
    jobs,
  };
}

function normalizeLoadedV2(parsed) {
  const source = parsed.clusters.source === null ? null : normalizeCluster(parsed.clusters.source);
  const target = parsed.clusters.target === null ? null : normalizeCluster(parsed.clusters.target);
  const jobs = parsed.jobs.map((j) => {
    if (!isPlainObject(j) || typeof j.id !== 'string' || !j.id) {
      throw createError('설정 파일의 작업 항목이 손상되었습니다.', 500);
    }
    const srcTopic = typeof j.sourceTopic === 'string' ? j.sourceTopic.trim() : '';
    const tgtTopic = typeof j.targetTopic === 'string' ? j.targetTopic.trim() : '';
    const name = typeof j.name === 'string' && j.name.trim()
      ? j.name.trim()
      : `${srcTopic} → ${tgtTopic}`;
    const groupId = typeof j.groupId === 'string' && j.groupId.trim()
      ? j.groupId.trim()
      : `kafka-bridge-${srcTopic}`;
    const startFrom = VALID_START_FROM.has(j.startFrom) ? j.startFrom : 'resume';
    const catchUpLimit = normalizeCatchUpLimit(j.catchUpLimit);
    return {
      id: j.id,
      name,
      sourceTopic: srcTopic,
      targetTopic: tgtTopic,
      groupId,
      startFrom,
      catchUpLimit,
      preserveTimestamp: j.preserveTimestamp === true,
      preservePartition: j.preservePartition === true,
      autoStart: j.autoStart === true,
    };
  });

  const seenIds = new Set();
  const seenGroupIds = new Set();
  for (const job of jobs) {
    if (seenIds.has(job.id)) {
      throw createError(`설정 파일에 중복된 작업 ID가 있습니다: ${job.id}`, 500);
    }
    seenIds.add(job.id);
    if (seenGroupIds.has(job.groupId)) {
      throw createError(`설정 파일에 중복된 컨슈머 그룹 ID가 있습니다: ${job.groupId}`, 500);
    }
    seenGroupIds.add(job.groupId);
  }

  return {
    version: 2,
    clusters: { source, target },
    jobs,
  };
}

class JobStore {
  constructor(configPath) {
    this.configPath = configPath;
  }

  _readDisk() {
    let text;
    try {
      text = fs.readFileSync(this.configPath, 'utf8');
    } catch (err) {
      if (err && err.code === 'ENOENT') {
        return {
          isV1OnDisk: false,
          data: {
            version: 2,
            clusters: { source: null, target: null },
            jobs: [],
          },
        };
      }
      throw createError(`설정 파일을 읽을 수 없습니다: ${err.message}`, 500);
    }

    let parsed;
    try {
      parsed = JSON.parse(text);
    } catch (_err) {
      throw createError('설정 파일의 JSON 형식이 올바르지 않습니다.', 500);
    }

    if (isV2Format(parsed)) {
      return {
        isV1OnDisk: false,
        data: normalizeLoadedV2(parsed),
      };
    }

    if (isV1Format(parsed)) {
      return {
        isV1OnDisk: true,
        data: convertV1ToV2(parsed),
      };
    }

    throw createError('알 수 없는 설정 파일 형식입니다.', 500);
  }

  _backupV1File() {
    const dir = path.dirname(this.configPath);
    const ext = path.extname(this.configPath);
    const base = path.basename(this.configPath, ext);
    const suffixExt = ext || '.json';

    let backupPath = path.join(dir, `${base}.v1-backup${suffixExt}`);
    if (fs.existsSync(backupPath)) {
      backupPath = path.join(dir, `${base}.v1-backup-${Date.now()}${suffixExt}`);
    }

    fs.copyFileSync(this.configPath, backupPath, fs.constants.COPYFILE_EXCL);
    try {
      fs.chmodSync(backupPath, 0o600);
    } catch (_err) {
      // Ignore chmod failure on unsupported platforms
    }
  }

  _writeDisk(data, isV1OnDisk) {
    const dir = path.dirname(this.configPath);
    fs.mkdirSync(dir, { recursive: true });

    if (isV1OnDisk) {
      this._backupV1File();
    }

    const tmpPath = `${this.configPath}.tmp`;
    const payload = `${JSON.stringify(data, null, 2)}\n`;

    fs.writeFileSync(tmpPath, payload, { encoding: 'utf8', mode: 0o600 });
    try {
      fs.chmodSync(tmpPath, 0o600);
    } catch (_err) {
      // Ignore chmod failure
    }

    try {
      fs.renameSync(tmpPath, this.configPath);
    } catch (err) {
      try {
        fs.unlinkSync(tmpPath);
      } catch (_unlinkErr) {
        // Ignore cleanup error
      }
      throw err;
    }

    try {
      fs.chmodSync(this.configPath, 0o600);
    } catch (_err) {
      // Ignore chmod failure
    }
  }

  load() {
    const { data } = this._readDisk();
    return cloneConfig(data);
  }

  getClusters() {
    const { data } = this._readDisk();
    return {
      source: cloneCluster(data.clusters.source),
      target: cloneCluster(data.clusters.target),
    };
  }

  saveClusters(raw) {
    if (!isPlainObject(raw) || !isPlainObject(raw.source) || !isPlainObject(raw.target)) {
      throw createError('원본 및 대상 클러스터 설정이 모두 필요합니다.', 400);
    }

    const { isV1OnDisk, data } = this._readDisk();

    const nextSource = normalizeCluster(raw.source);
    const nextTarget = normalizeCluster(raw.target);

    if (nextSource.brokers.length === 0) {
      throw createError('원본 클러스터의 브로커 주소를 1개 이상 입력해야 합니다.', 400);
    }
    if (nextTarget.brokers.length === 0) {
      throw createError('대상 클러스터의 브로커 주소를 1개 이상 입력해야 합니다.', 400);
    }

    this._applyPasswordRule(nextSource, data.clusters.source, 'A 운영');
    this._applyPasswordRule(nextTarget, data.clusters.target, 'B 받는 쪽');

    data.clusters = {
      source: nextSource,
      target: nextTarget,
    };

    this._writeDisk(data, isV1OnDisk);

    return {
      source: cloneCluster(nextSource),
      target: cloneCluster(nextTarget),
    };
  }

  _applyPasswordRule(nextCluster, prevCluster, label) {
    if (nextCluster.sasl.mechanism === 'none') {
      nextCluster.sasl.password = '';
    } else if (nextCluster.sasl.password === '' && prevCluster && prevCluster.sasl) {
      const prevPassword = prevCluster.sasl.password || '';
      if (prevPassword) {
        const prevBrokers = new Set(
          (Array.isArray(prevCluster.brokers) ? prevCluster.brokers : []).map((b) => String(b).toLowerCase())
        );
        const addedBroker = nextCluster.brokers.some((b) => !prevBrokers.has(String(b).toLowerCase()));
        const usernameChanged = (nextCluster.sasl.username || '') !== (prevCluster.sasl.username || '');
        if (addedBroker || usernameChanged) {
          throw createError(`${label}의 주소나 아이디가 바뀌었습니다. 비밀번호를 다시 입력하세요.`, 400);
        }
      }
      nextCluster.sasl.password = prevPassword;
    }
  }

  listJobs() {
    const { data } = this._readDisk();
    return data.jobs.map(cloneJob);
  }

  getJob(id) {
    const { data } = this._readDisk();
    const job = data.jobs.find((j) => j.id === id);
    if (!job) {
      throw createError('작업을 찾을 수 없습니다.', 404);
    }
    return cloneJob(job);
  }

  createJob(raw) {
    const { isV1OnDisk, data } = this._readDisk();
    const id = crypto.randomUUID();
    const job = buildValidatedJob(id, raw, data.jobs);
    data.jobs.push(job);
    this._writeDisk(data, isV1OnDisk);
    return cloneJob(job);
  }

  updateJob(id, raw) {
    if (!isPlainObject(raw)) {
      throw createError('작업 설정은 객체여야 합니다.', 400);
    }
    const { isV1OnDisk, data } = this._readDisk();
    const index = data.jobs.findIndex((j) => j.id === id);
    if (index === -1) {
      throw createError('작업을 찾을 수 없습니다.', 404);
    }

    const current = data.jobs[index];
    const isAutoName = current.name === `${current.sourceTopic} → ${current.targetTopic}`;
    const merged = {
      name: raw.name !== undefined ? raw.name : (isAutoName ? undefined : current.name),
      sourceTopic: raw.sourceTopic !== undefined ? raw.sourceTopic : current.sourceTopic,
      targetTopic: raw.targetTopic !== undefined ? raw.targetTopic : current.targetTopic,
      groupId: raw.groupId !== undefined ? raw.groupId : current.groupId,
      startFrom: raw.startFrom !== undefined ? raw.startFrom : current.startFrom,
      catchUpLimit: raw.catchUpLimit !== undefined ? raw.catchUpLimit : current.catchUpLimit,
      preserveTimestamp: raw.preserveTimestamp !== undefined ? raw.preserveTimestamp : current.preserveTimestamp,
      preservePartition: raw.preservePartition !== undefined ? raw.preservePartition : current.preservePartition,
      autoStart: raw.autoStart !== undefined ? raw.autoStart : current.autoStart,
    };

    const updated = buildValidatedJob(id, merged, data.jobs);
    data.jobs[index] = updated;
    this._writeDisk(data, isV1OnDisk);
    return cloneJob(updated);
  }

  deleteJob(id) {
    const { isV1OnDisk, data } = this._readDisk();
    const index = data.jobs.findIndex((j) => j.id === id);
    if (index === -1) {
      throw createError('작업을 찾을 수 없습니다.', 404);
    }
    data.jobs.splice(index, 1);
    this._writeDisk(data, isV1OnDisk);
  }
}

module.exports = {
  JobStore,
  normalizeCluster,
  maskCluster,
};
