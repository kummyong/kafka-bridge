'use strict';

const fs = require('fs');
const os = require('os');
const path = require('path');
const { JobStore, normalizeCluster, maskCluster } = require('../jobStore');

function makeTempDir() {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'job-store-test-'));
}

function makeCluster(overrides = {}) {
  return {
    brokers: ['localhost:9092'],
    clientId: 'test-client',
    ssl: false,
    sasl: { mechanism: 'none', username: '', password: '' },
    ...overrides
  };
}

let tempDir;
let configPath;
let store;

beforeEach(() => {
  tempDir = makeTempDir();
  configPath = path.join(tempDir, 'config.json');
  store = new JobStore(configPath);
});

afterEach(() => {
  jest.restoreAllMocks();
  fs.rmSync(tempDir, { recursive: true, force: true });
});

describe('normalizeCluster', () => {
  test('handles non-object input with defaults', () => {
    for (const input of [null, undefined, 'str', 123, []]) {
      expect(normalizeCluster(input)).toEqual({
        brokers: [],
        clientId: 'kafka-bridge',
        ssl: false,
        sasl: { mechanism: 'none', username: '', password: '' }
      });
    }
  });

  test('parses comma-separated string and array brokers, trims and filters empty values', () => {
    expect(normalizeCluster({ brokers: ' a:9092 , , b:9093,  ' }).brokers).toEqual(['a:9092', 'b:9093']);
    expect(normalizeCluster({ brokers: [' a:9092 ', '', '  ', null, 'b:9093'] }).brokers).toEqual(['a:9092', 'b:9093']);
  });

  test('defaults clientId and sasl mechanism and uses strict boolean for ssl', () => {
    const result = normalizeCluster({
      brokers: ['a:9092'],
      clientId: '   ',
      ssl: 'true',
      sasl: { mechanism: '  ', username: 'u', password: 'p' }
    });
    expect(result).toEqual({
      brokers: ['a:9092'],
      clientId: 'kafka-bridge',
      ssl: false,
      sasl: { mechanism: 'none', username: 'u', password: 'p' }
    });
  });
});

describe('maskCluster', () => {
  test('returns null for null or undefined', () => {
    expect(maskCluster(null)).toBeNull();
    expect(maskCluster(undefined)).toBeNull();
  });

  test('masks password and sets hasPassword without mutating input', () => {
    const raw = makeCluster({
      sasl: { mechanism: 'plain', username: 'user', password: 'secret' }
    });
    const masked = maskCluster(raw);
    expect(masked.sasl).toEqual({
      mechanism: 'plain',
      username: 'user',
      password: '',
      hasPassword: true
    });
    expect(raw.sasl.password).toBe('secret');

    masked.brokers.push('other:9092');
    expect(raw.brokers).toEqual(['localhost:9092']);
  });

  test('sets hasPassword to false when password is empty', () => {
    const masked = maskCluster(makeCluster());
    expect(masked.sasl.hasPassword).toBe(false);
    expect(masked.sasl.password).toBe('');
  });
});

describe('JobStore load and legacy migration', () => {
  test('returns empty v2 config when file does not exist', () => {
    expect(store.load()).toEqual({
      version: 2,
      clusters: { source: null, target: null },
      jobs: []
    });
    expect(store.getClusters()).toEqual({ source: null, target: null });
    expect(store.listJobs()).toEqual([]);
  });

  test('throws 500 when JSON is corrupted', () => {
    fs.writeFileSync(configPath, '{broken json', 'utf8');
    expect(() => store.load()).toThrow(expect.objectContaining({ status: 500 }));
  });

  test('throws 500 when config is neither v2 nor legacy format', () => {
    fs.writeFileSync(configPath, JSON.stringify({ version: 99, foo: 'bar' }), 'utf8');
    expect(() => store.load()).toThrow(expect.objectContaining({ status: 500 }));
  });

  test('throws 500 and preserves file when v2 config has duplicate job id', () => {
    const raw = JSON.stringify({
      version: 2,
      clusters: { source: null, target: null },
      jobs: [
        { id: 'dup-id', sourceTopic: 't1', targetTopic: 't2', groupId: 'g1' },
        { id: 'dup-id', sourceTopic: 't3', targetTopic: 't4', groupId: 'g2' },
      ],
    });
    fs.writeFileSync(configPath, raw, 'utf8');

    expect(() => store.load()).toThrow(expect.objectContaining({
      status: 500,
      message: expect.stringContaining('dup-id'),
    }));
    expect(() => store.createJob({ sourceTopic: 't5', targetTopic: 't6' })).toThrow(
      expect.objectContaining({ status: 500 })
    );
    expect(fs.readFileSync(configPath, 'utf8')).toBe(raw);
  });

  test('throws 500 and preserves file when v2 config has duplicate groupId', () => {
    const raw = JSON.stringify({
      version: 2,
      clusters: { source: null, target: null },
      jobs: [
        { id: 'job-1', sourceTopic: 't1', targetTopic: 't2', groupId: 'dup-group' },
        { id: 'job-2', sourceTopic: 't3', targetTopic: 't4', groupId: 'dup-group' },
      ],
    });
    fs.writeFileSync(configPath, raw, 'utf8');

    expect(() => store.load()).toThrow(expect.objectContaining({
      status: 500,
      message: expect.stringContaining('dup-group'),
    }));
    expect(() => store.createJob({ sourceTopic: 't5', targetTopic: 't6' })).toThrow(
      expect.objectContaining({ status: 500 })
    );
    expect(fs.readFileSync(configPath, 'utf8')).toBe(raw);
  });

  test('migrates v1 config in memory without modifying file on disk', () => {
    const v1 = {
      source: {
        brokers: ['src:9092'],
        clientId: 'src-client',
        topic: 'bad topic name!',
        ssl: true,
        startFrom: 'earliest',
        sasl: { mechanism: 'plain', username: 'u', password: 'p' }
      },
      target: {
        brokers: 'dst:9092, dst:9093',
        clientId: 'dst-client',
        topic: 'out.topic',
        preserveTimestamp: true,
        preservePartition: false,
        sasl: { mechanism: 'none', username: '', password: '' }
      }
    };
    const rawText = JSON.stringify(v1);
    fs.writeFileSync(configPath, rawText, 'utf8');

    const loaded = store.load();
    expect(loaded.version).toBe(2);
    expect(loaded.clusters.source.brokers).toEqual(['src:9092']);
    expect(loaded.clusters.target.brokers).toEqual(['dst:9092', 'dst:9093']);
    expect(loaded.jobs).toEqual([
      {
        id: 'job-1',
        name: 'bad topic name! → out.topic',
        sourceTopic: 'bad topic name!',
        targetTopic: 'out.topic',
        groupId: 'kafka-bridge-group',
        startFrom: 'earliest',
        preserveTimestamp: true,
        preservePartition: false,
        autoStart: true,
        catchUpLimit: 1000
      }
    ]);
    expect(fs.readFileSync(configPath, 'utf8')).toBe(rawText);
  });

  test('does not create job from v1 config when either topic is empty', () => {
    const v1 = {
      source: { brokers: ['src:9092'], topic: 'in-topic' },
      target: { brokers: ['dst:9092'], topic: '   ' }
    };
    fs.writeFileSync(configPath, JSON.stringify(v1), 'utf8');
    const loaded = store.load();
    expect(loaded.jobs).toEqual([]);
  });

  test('preserves existing groupId from v1 config', () => {
    const v1 = {
      source: { brokers: ['src:9092'], topic: 'in', groupId: 'legacy-group' },
      target: { brokers: ['dst:9092'], topic: 'out' }
    };
    fs.writeFileSync(configPath, JSON.stringify(v1), 'utf8');
    expect(store.listJobs()[0].groupId).toBe('legacy-group');
  });
});

describe('JobStore clusters and persistence', () => {
  test('rejects invalid clusters payloads with 400', () => {
    expect(() => store.saveClusters(null)).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.saveClusters({ source: makeCluster(), target: null })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.saveClusters({ source: makeCluster({ brokers: [] }), target: makeCluster() })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.saveClusters({ source: makeCluster(), target: makeCluster({ brokers: ' , ' }) })).toThrow(expect.objectContaining({ status: 400 }));
  });

  test('keeps stored password when new password is empty and mechanism is not none, clears when none', () => {
    store.saveClusters({
      source: makeCluster({ sasl: { mechanism: 'plain', username: 'u1', password: 'pw1' } }),
      target: makeCluster({ sasl: { mechanism: 'scram-sha-256', username: 'u2', password: 'pw2' } })
    });

    store.saveClusters({
      source: makeCluster({ sasl: { mechanism: 'plain', username: 'u1', password: '' } }),
      target: makeCluster({ sasl: { mechanism: 'none', username: 'u2', password: 'pw2' } })
    });

    const clusters = store.getClusters();
    expect(clusters.source.sasl.password).toBe('pw1');
    expect(clusters.target.sasl.password).toBe('');
  });

  test('requires password re-entry when broker is added or username changes with stored password', () => {
    store.saveClusters({
      source: makeCluster({
        brokers: ['b1:9092', 'b2:9092'],
        sasl: { mechanism: 'plain', username: 'u1', password: 'pw1' }
      }),
      target: makeCluster({
        brokers: ['t1:9092', 't2:9092'],
        sasl: { mechanism: 'scram-sha-256', username: 'u2', password: 'pw2' }
      })
    });

    // 브로커 주소가 줄거나 순서/대소문자만 바뀌면 기존 비밀번호 유지
    store.saveClusters({
      source: makeCluster({
        brokers: ['B2:9092'],
        sasl: { mechanism: 'plain', username: 'u1', password: '' }
      }),
      target: makeCluster({
        brokers: ['T2:9092', 't1:9092'],
        sasl: { mechanism: 'scram-sha-256', username: 'u2', password: '' }
      })
    });
    expect(store.getClusters().source.sasl.password).toBe('pw1');
    expect(store.getClusters().target.sasl.password).toBe('pw2');

    // A 운영: 전에 없던 주소 추가
    expect(() =>
      store.saveClusters({
        source: makeCluster({
          brokers: ['b2:9092', 'b3:9092'],
          sasl: { mechanism: 'plain', username: 'u1', password: '' }
        }),
        target: makeCluster({
          brokers: ['t2:9092', 't1:9092'],
          sasl: { mechanism: 'scram-sha-256', username: 'u2', password: '' }
        })
      })
    ).toThrow('A 운영의 주소나 아이디가 바뀌었습니다. 비밀번호를 다시 입력하세요.');
    expect(store.getClusters().source.brokers).toEqual(['B2:9092']);

    // B 받는 쪽: 아이디 변경
    let caught;
    try {
      store.saveClusters({
        source: makeCluster({
          brokers: ['B2:9092'],
          sasl: { mechanism: 'plain', username: 'u1', password: '' }
        }),
        target: makeCluster({
          brokers: ['t2:9092', 't1:9092'],
          sasl: { mechanism: 'scram-sha-256', username: 'u2-new', password: '' }
        })
      });
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeDefined();
    expect(caught.status).toBe(400);
    expect(caught.message).toBe('B 받는 쪽의 주소나 아이디가 바뀌었습니다. 비밀번호를 다시 입력하세요.');
    expect(store.getClusters().target.sasl.username).toBe('u2');

  });

  test('allows empty password when no password is stored even if broker or username changes', () => {
    store.saveClusters({
      source: makeCluster({ brokers: ['a1:9092'], sasl: { mechanism: 'plain', username: 'u1', password: '' } }),
      target: makeCluster({ brokers: ['b1:9092'], sasl: { mechanism: 'plain', username: 'u2', password: '' } })
    });

    store.saveClusters({
      source: makeCluster({ brokers: ['a2:9092'], sasl: { mechanism: 'plain', username: 'u1-new', password: '' } }),
      target: makeCluster({ brokers: ['b2:9092'], sasl: { mechanism: 'plain', username: 'u2-new', password: '' } })
    });

    const clusters = store.getClusters();
    expect(clusters.source.sasl.password).toBe('');
    expect(clusters.target.sasl.password).toBe('');
  });

  test('returns defensive copies on every read', () => {
    store.saveClusters({ source: makeCluster(), target: makeCluster() });
    const clusters = store.getClusters();
    clusters.source.brokers.push('mutated:9092');
    expect(store.getClusters().source.brokers).toEqual(['localhost:9092']);

    const created = store.createJob({ sourceTopic: 'a', targetTopic: 'b' });
    created.name = 'mutated';
    expect(store.getJob(created.id).name).toBe('a → b');
  });

  test('backs up v1 config before saving and uses timestamped name if backup exists', () => {
    const v1 = {
      source: { brokers: ['src:9092'], topic: 'in' },
      target: { brokers: ['dst:9092'], topic: 'out' }
    };
    const v1Text = JSON.stringify(v1);
    fs.writeFileSync(configPath, v1Text, 'utf8');

    store.saveClusters({ source: makeCluster(), target: makeCluster() });
    const firstBackup = path.join(tempDir, 'config.v1-backup.json');
    expect(fs.readFileSync(firstBackup, 'utf8')).toBe(v1Text);

    fs.writeFileSync(configPath, v1Text, 'utf8');
    jest.spyOn(Date, 'now').mockReturnValue(1700000000000);
    store.saveClusters({ source: makeCluster(), target: makeCluster() });
    const secondBackup = path.join(tempDir, 'config.v1-backup-1700000000000.json');
    expect(fs.readFileSync(secondBackup, 'utf8')).toBe(v1Text);
    expect(fs.readFileSync(firstBackup, 'utf8')).toBe(v1Text);
  });

  test('aborts save if backup fails', () => {
    const v1 = {
      source: { brokers: ['src:9092'], topic: 'in' },
      target: { brokers: ['dst:9092'], topic: 'out' }
    };
    const v1Text = JSON.stringify(v1);
    fs.writeFileSync(configPath, v1Text, 'utf8');

    jest.spyOn(fs, 'copyFileSync').mockImplementation(() => {
      throw new Error('backup failed');
    });

    expect(() => store.saveClusters({ source: makeCluster(), target: makeCluster() })).toThrow('backup failed');
    expect(fs.readFileSync(configPath, 'utf8')).toBe(v1Text);
    expect(fs.existsSync(`${configPath}.tmp`)).toBe(false);
  });

  test('cleans up temp file when rename fails', () => {
    jest.spyOn(fs, 'renameSync').mockImplementation(() => {
      throw new Error('rename failed');
    });

    expect(() => store.saveClusters({ source: makeCluster(), target: makeCluster() })).toThrow('rename failed');
    expect(fs.existsSync(`${configPath}.tmp`)).toBe(false);
  });

  test('writes config file with mode 0600 on non-win32 platforms', () => {
    store.saveClusters({ source: makeCluster(), target: makeCluster() });
    if (process.platform !== 'win32') {
      const mode = fs.statSync(configPath).mode & 0o777;
      expect(mode).toBe(0o600);
    }
  });
});

describe('JobStore jobs CRUD and validation', () => {
  test('creates job with UUID, defaults, and strict booleans', () => {
    const job = store.createJob({
      sourceTopic: ' orders.v1 ',
      targetTopic: ' orders_out ',
      startFrom: 'unknown',
      preserveTimestamp: 'true',
      preservePartition: 1,
      autoStart: true
    });

    expect(job.id).toMatch(/^[0-9a-f-]{36}$/);
    expect(job).toEqual({
      id: job.id,
      name: 'orders.v1 → orders_out',
      sourceTopic: 'orders.v1',
      targetTopic: 'orders_out',
      groupId: 'kafka-bridge-orders.v1',
      startFrom: 'resume',
      preserveTimestamp: false,
      preservePartition: false,
      autoStart: true,
      catchUpLimit: 1000
    });
  });

  test('validates topic names, lengths, and non-object inputs', () => {
    expect(() => store.createJob(null)).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.createJob({ sourceTopic: '.', targetTopic: 'b' })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.createJob({ sourceTopic: '..', targetTopic: 'b' })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.createJob({ sourceTopic: 'bad topic', targetTopic: 'b' })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.createJob({ sourceTopic: 'a'.repeat(250), targetTopic: 'b' })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.createJob({ sourceTopic: 'a', targetTopic: 'b', name: 'n'.repeat(101) })).toThrow(expect.objectContaining({ status: 400 }));
    expect(() => store.createJob({ sourceTopic: 'a', targetTopic: 'b', groupId: 'g'.repeat(256) })).toThrow(expect.objectContaining({ status: 400 }));
  });

  test('validates catchUpLimit on create and update and allows partial updates', () => {
    const zeroJob = store.createJob({
      sourceTopic: 'catchup-zero',
      targetTopic: 'catchup-zero-out',
      catchUpLimit: 0
    });
    expect(zeroJob.catchUpLimit).toBe(0);

    const customJob = store.createJob({
      sourceTopic: 'catchup-custom',
      targetTopic: 'catchup-custom-out',
      groupId: 'catchup-grp',
      startFrom: 'latest',
      preserveTimestamp: true,
      preservePartition: true,
      autoStart: false,
      catchUpLimit: 500
    });
    expect(customJob.catchUpLimit).toBe(500);

    for (const invalid of [-1, 1.5, '10', 1000001, null]) {
      expect(() =>
        store.createJob({
          sourceTopic: 'catchup-bad',
          targetTopic: 'catchup-bad-out',
          catchUpLimit: invalid
        })
      ).toThrow(expect.objectContaining({ status: 400 }));

      expect(() => store.updateJob(customJob.id, { catchUpLimit: invalid })).toThrow(
        expect.objectContaining({ status: 400 })
      );
    }

    const updated = store.updateJob(customJob.id, { catchUpLimit: 0 });
    expect(updated).toEqual({
      ...customJob,
      catchUpLimit: 0
    });
  });

  test('rejects duplicate explicit groupId with 409 and suffixes auto-generated groupId on create and update', () => {
    const first = store.createJob({ sourceTopic: 'a', targetTopic: 'b' });
    const second = store.createJob({ sourceTopic: 'a', targetTopic: 'c' });
    const third = store.createJob({ sourceTopic: 'a', targetTopic: 'd' });
    expect(first.groupId).toBe('kafka-bridge-a');
    expect(second.groupId).toBe('kafka-bridge-a-2');
    expect(third.groupId).toBe('kafka-bridge-a-3');

    const other = store.createJob({ sourceTopic: 'x', targetTopic: 'y', groupId: 'custom-grp' });
    const cleared = store.updateJob(other.id, { sourceTopic: 'a', groupId: '' });
    expect(cleared.groupId).toBe('kafka-bridge-a-4');

    let caught;
    try {
      store.createJob({ sourceTopic: 'c', targetTopic: 'd', groupId: 'kafka-bridge-a-2' });
    } catch (err) {
      caught = err;
    }
    expect(caught.status).toBe(409);
    expect(caught.message).toContain('kafka-bridge-a-2');

    expect(() => store.updateJob(third.id, { groupId: 'kafka-bridge-a' })).toThrow(
      expect.objectContaining({ status: 409 })
    );

    const nearMaxTopic = 't'.repeat(242);
    store.createJob({ sourceTopic: nearMaxTopic, targetTopic: 'out1' });
    expect(() => store.createJob({ sourceTopic: nearMaxTopic, targetTopic: 'out2' })).toThrow(
      expect.objectContaining({ status: 400 })
    );
  });

  test('자동 이름은 100자를 넘겨도 그대로 저장되고 직접 쓴 이름은 100자를 넘으면 400이다', () => {
    const src = 'a'.repeat(120);
    const dst = 'b'.repeat(120);
    const created = store.createJob({ sourceTopic: src, targetTopic: dst });
    expect(created.name).toBe(`${src} → ${dst}`);
    expect(() => store.createJob({ name: 'n'.repeat(101), sourceTopic: 'in1', targetTopic: 'out1' })).toThrow(
      expect.objectContaining({ status: 400 })
    );
  });

  test('updates job preserving id and omitted fields, allows keeping own groupId', () => {
    const created = store.createJob({
      sourceTopic: 'a',
      targetTopic: 'b',
      name: 'First',
      groupId: 'grp-1',
      startFrom: 'latest',
      preserveTimestamp: true,
      preservePartition: false,
      autoStart: true
    });

    const updated = store.updateJob(created.id, {
      id: 'hacked-id',
      name: 'Renamed',
      preservePartition: true
    });

    expect(updated).toEqual({
      id: created.id,
      name: 'Renamed',
      sourceTopic: 'a',
      targetTopic: 'b',
      groupId: 'grp-1',
      startFrom: 'latest',
      preserveTimestamp: true,
      preservePartition: true,
      autoStart: true,
      catchUpLimit: 1000
    });
  });

  test('updates auto-generated name when topics change, but keeps custom user name', () => {
    const autoNamed = store.createJob({
      sourceTopic: 'orders-v1',
      targetTopic: 'orders-v2',
      groupId: 'grp-auto'
    });
    expect(autoNamed.name).not.toBe('');

    const autoUpdated = store.updateJob(autoNamed.id, {
      sourceTopic: 'payments-v1',
      targetTopic: 'payments-v2'
    });
    expect(autoUpdated.name).toContain('payments-v1');
    expect(autoUpdated.name).toContain('payments-v2');
    expect(autoUpdated.name).not.toBe(autoNamed.name);

    const customNamed = store.createJob({
      name: 'My Custom Job',
      sourceTopic: 'alpha',
      targetTopic: 'beta',
      groupId: 'grp-custom'
    });
    const customUpdated = store.updateJob(customNamed.id, {
      sourceTopic: 'gamma',
      targetTopic: 'delta'
    });
    expect(customUpdated.name).toBe('My Custom Job');
  });

  test('throws 404 for unknown job id on get, update, delete', () => {
    expect(() => store.getJob('missing')).toThrow(expect.objectContaining({ status: 404 }));
    expect(() => store.updateJob('missing', { name: 'x' })).toThrow(expect.objectContaining({ status: 404 }));
    expect(() => store.deleteJob('missing')).toThrow(expect.objectContaining({ status: 404 }));
  });

  test('deletes existing job', () => {
    const job = store.createJob({ sourceTopic: 'a', targetTopic: 'b' });
    store.deleteJob(job.id);
    expect(store.listJobs()).toEqual([]);
  });
});
