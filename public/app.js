(function () {
  'use strict';

  const STATUS_LABELS = {
    stopped: '멈춤',
    starting: '시작 중',
    running: '실행 중',
    stopping: '중지 중',
    error: '오류',
  };

  const MSG_STATUS_LABELS = {
    forwarded: '전달됨',
    error: '오류',
    consumed: '받음',
  };

  const SVG_NS = 'http://www.w3.org/2000/svg';

  const CLUSTER_INPUT_IDS = [
    'src-brokers',
    'src-ssl',
    'src-sasl-mechanism',
    'src-sasl-username',
    'src-sasl-password',
    'tgt-brokers',
    'tgt-ssl',
    'tgt-sasl-mechanism',
    'tgt-sasl-username',
    'tgt-sasl-password',
  ];

  function el(id) {
    return document.getElementById(id);
  }

  function formatMessageTime(raw) {
    if (raw === null || raw === undefined) return raw;
    const d = new Date(raw);
    if (Number.isNaN(d.getTime())) return raw;
    const p2 = (n) => String(n).padStart(2, '0');
    const p3 = (n) => String(n).padStart(3, '0');
    const time = `${p2(d.getHours())}:${p2(d.getMinutes())}:${p2(d.getSeconds())}.${p3(d.getMilliseconds())}`;
    const now = new Date();
    const isToday =
      d.getFullYear() === now.getFullYear() &&
      d.getMonth() === now.getMonth() &&
      d.getDate() === now.getDate();
    if (isToday) return time;
    return `${d.getFullYear()}-${p2(d.getMonth() + 1)}-${p2(d.getDate())} ${time}`;
  }

  function formatInt(n) {
    if (typeof n !== 'number' || !Number.isFinite(n)) return '0';
    return Math.round(n).toLocaleString('ko-KR');
  }

  function formatRate(n) {
    if (typeof n !== 'number' || !Number.isFinite(n)) return '0';
    return n.toLocaleString('ko-KR', { maximumFractionDigits: 1 });
  }

  function formatKafkaError(msg) {
    const str = String(msg ?? '');
    if (str.trim() === 'Connection error:') {
      return 'Kafka에 연결할 수 없습니다. 브로커 주소와 실행 상태를 확인하세요.';
    }
    return str;
  }

  let jobs = [];
  let selectedJobId = null;
  let dashboardJobId = undefined;

  // Per-job in-flight start/stop: Map<id, { mode: 'starting' | 'stopping', seq: number }>
  const pendingActions = new Map();
  // Per-job in-flight option/edit/delete: Set<id>
  const savingJobs = new Set();
  let actionSeq = 0;
  const rowMap = new Map();

  let addInFlight = false;
  let bulkStartRun = null;
  let pendingStartAll = null;
  let jobsPollInFlight = false;
  let jobsMutationEpoch = 0;
  let logsPollEpoch = null;
  let logsEpoch = 0;

  let clusterSaveInFlight = false;
  let clusterLoadInFlight = false;
  let clusterLoadEpoch = 0;
  let clusterLoadReady = false;
  let loadedClusters = { source: null, target: null };

  let msgTimer = null;

  function setDashboardJob(idOrNull) {
    const next = idOrNull || null;
    if (dashboardJobId === next) return;
    dashboardJobId = next;
    if (window.JobDashboard && typeof window.JobDashboard.setJob === 'function') {
      window.JobDashboard.setJob(next);
    }
  }

  function showMsg(text, isError) {
    const box = el('msg');
    if (!box) return;
    if (msgTimer) {
      clearTimeout(msgTimer);
      msgTimer = null;
    }
    box.textContent = text || '';
    if (text) {
      box.className = isError ? 'msg error' : 'msg ok';
      msgTimer = setTimeout(() => {
        box.textContent = '';
        box.className = 'msg';
        msgTimer = null;
      }, isError ? 8000 : 4000);
    } else {
      box.className = 'msg';
    }
  }

  function setNotice(text) {
    const notice = el('metricsNotice');
    if (!notice) return;
    if (text) {
      notice.textContent = text;
      notice.hidden = false;
    } else {
      notice.textContent = '';
      notice.hidden = true;
    }
  }

  async function apiRequest(url, options) {
    let res;
    try {
      res = await fetch(url, options);
    } catch (_err) {
      const netErr = new Error('서버에 연결할 수 없습니다.');
      netErr.isNetwork = true;
      throw netErr;
    }
    let data = null;
    try {
      data = await res.json();
    } catch (_err) {
      data = null;
    }
    if (!res.ok) {
      const msg = data && typeof data.error === 'string' && data.error
        ? data.error
        : `요청 실패 (${res.status})`;
      const httpErr = new Error(msg);
      httpErr.status = res.status;
      httpErr.hasServerError = Boolean(data && typeof data.error === 'string');
      throw httpErr;
    }
    return data;
  }

  function getEffectiveStatus(job) {
    const pending = pendingActions.get(job.id);
    if (pending && pending.mode === 'starting') return 'starting';
    if (pending && pending.mode === 'stopping') return 'stopping';
    return job.status || 'stopped';
  }

  function isJobEditable(job) {
    if (!job) return false;
    if (pendingActions.has(job.id)) return false;
    if (savingJobs.has(job.id)) return false;
    const st = job.status || 'stopped';
    return st === 'stopped' || st === 'error';
  }

  function hasAnyRunningJob() {
    for (const j of jobs) {
      const st = getEffectiveStatus(j);
      if (st !== 'stopped' && st !== 'error') return true;
    }
    return false;
  }

  function hasConnectionError(job) {
    const c = job && job.connections;
    if (!c) return false;
    return c.source === 'error' || c.target === 'error';
  }

  function shouldShowRowError(job, effectiveStatus) {
    if (!job.lastError) return false;
    if (effectiveStatus === 'error') return true;
    if (effectiveStatus === 'stopped') return true;
    if ((effectiveStatus === 'running' || effectiveStatus === 'starting') && hasConnectionError(job)) {
      return true;
    }
    return false;
  }

  function autoJobName(sourceTopic, targetTopic) {
    return `${sourceTopic || ''} → ${targetTopic || ''}`;
  }

  function mergeJobRecord(prev, next) {
    if (!prev) return Object.assign({}, next);
    return Object.assign({}, prev, next);
  }

  function renderSummary() {
    const runEl = el('sum-running');
    const rateEl = el('sum-rate');
    const lagEl = el('sum-lag');

    let runningCount = 0;
    let rateSum = 0;
    let lagSum = 0;
    let hasKnownLag = false;
    let runningHasConnErr = false;

    for (const j of jobs) {
      if (j.status === 'running') {
        runningCount += 1;
        if (hasConnectionError(j)) {
          runningHasConnErr = true;
        }
      }
      if (typeof j.ratePerSec === 'number' && Number.isFinite(j.ratePerSec)) {
        rateSum += j.ratePerSec;
      }
      if (typeof j.lag === 'number' && Number.isFinite(j.lag)) {
        hasKnownLag = true;
        lagSum += j.lag;
      }
    }

    if (runEl) runEl.textContent = formatInt(runningCount);
    if (rateEl) rateEl.textContent = formatRate(rateSum);
    if (lagEl) {
      if (!hasKnownLag) {
        lagEl.textContent = '—';
      } else if (runningHasConnErr) {
        lagEl.textContent = `최소 ${formatInt(lagSum)}`;
      } else {
        lagEl.textContent = formatInt(lagSum);
      }
    }
  }

  function renderSparkline(container, recentRates) {
    const rates = Array.isArray(recentRates)
      ? recentRates.filter((v) => typeof v === 'number' && Number.isFinite(v))
      : [];
    let maxVal = 0;
    for (const v of rates) {
      if (v > maxVal) maxVal = v;
    }
    if (rates.length === 0 || maxVal <= 0) {
      container.textContent = '';
      return;
    }

    const width = 110;
    const height = 24;
    const top = 2;
    const bottom = 22;
    const drawH = bottom - top;

    const yFor = (val) => {
      const clamped = Math.max(0, val);
      const ratio = clamped / maxVal;
      return (bottom - ratio * drawH).toFixed(1);
    };

    let points;
    if (rates.length === 1) {
      const y = yFor(rates[0]);
      points = `45,${y} 65,${y}`;
    } else {
      const step = width / (rates.length - 1);
      points = rates
        .map((v, i) => `${(i * step).toFixed(1)},${yFor(v)}`)
        .join(' ');
    }

    let svg = container.querySelector('svg');
    let polyline = svg ? svg.querySelector('polyline') : null;
    if (!svg || !polyline) {
      container.textContent = '';
      svg = document.createElementNS(SVG_NS, 'svg');
      svg.setAttribute('width', String(width));
      svg.setAttribute('height', String(height));
      svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
      svg.setAttribute('role', 'img');
      svg.setAttribute('aria-label', '최근 2분 속도');
      polyline = document.createElementNS(SVG_NS, 'polyline');
      polyline.setAttribute('fill', 'none');
      polyline.setAttribute('stroke', 'var(--series-rate)');
      polyline.setAttribute('stroke-width', '2');
      polyline.setAttribute('stroke-linecap', 'round');
      polyline.setAttribute('stroke-linejoin', 'round');
      svg.appendChild(polyline);
      container.appendChild(svg);
    }
    polyline.setAttribute('points', points);
  }

  function buildOptHintText(job, editable, startVal, tsChecked, partChecked) {
    if (!editable) {
      return '실행 중에는 바꿀 수 없습니다.';
    }
    const parts = [];
    if (startVal === 'resume') {
      parts.push("처음 시작하는 작업은 그때부터 새로 들어오는 메시지만 전달하고, 이미 쌓인 것도 보내려면 '처음부터'를 고르세요. 멈춘 사이 A에서 메시지가 지워졌으면 남은 것부터, 밀린 메시지가 많으면(초당 최대 건수의 10배 초과) 따라잡을 때까지 속도를 제한합니다. 0은 제한 없음입니다.");
    } else if (startVal === 'earliest') {
      parts.push('시작할 때마다 이미 보낸 메시지도 다시 보냅니다. 쌓인 메시지를 따라잡을 때까지만 속도를 제한합니다. 0은 제한 없음입니다.');
    } else if (startVal === 'latest') {
      parts.push('멈춘 동안 쌓인 메시지는 건너뜁니다.');
    }
    if (tsChecked) {
      parts.push('오래된 메시지는 B의 보존 기간에 걸려 지워질 수 있습니다.');
    }
    if (partChecked) {
      parts.push('B의 파티션 수가 A 이상이어야 합니다.');
    }
    return parts.join(' ');
  }

  function updateEntryHint(entry, job) {
    const st = getEffectiveStatus(job);
    const notRunning = st === 'stopped' || st === 'error';
    const text = buildOptHintText(
      job,
      notRunning,
      entry.optStart.value,
      entry.optTimestamp.checked,
      entry.optPartition.checked
    );
    if (text) {
      entry.optHint.textContent = text;
      entry.optHint.hidden = false;
    } else {
      entry.optHint.textContent = '';
      entry.optHint.hidden = true;
    }
  }

  function createLabeledControl(labelText, control, checkboxFirst) {
    const label = document.createElement('label');
    if (checkboxFirst) {
      label.append(control, document.createTextNode(` ${labelText}`));
    } else {
      label.append(document.createTextNode(`${labelText} `), control);
    }
    return label;
  }

  function createRowElements(jobId) {
    const li = document.createElement('li');
    li.className = 'job-row';

    const main = document.createElement('div');
    main.className = 'job-main';

    const titleDiv = document.createElement('div');
    titleDiv.className = 'job-title';

    const nameBtn = document.createElement('button');
    nameBtn.type = 'button';
    nameBtn.className = 'job-name-btn';

    const tagSpan = document.createElement('span');
    tagSpan.className = 'job-tag';
    tagSpan.hidden = true;

    const topicsDiv = document.createElement('div');
    topicsDiv.className = 'job-topics';

    const groupDiv = document.createElement('div');
    groupDiv.className = 'job-group';

    const errorDiv = document.createElement('div');
    errorDiv.className = 'job-error';
    errorDiv.hidden = true;

    titleDiv.append(nameBtn, tagSpan, topicsDiv, groupDiv, errorDiv);

    const badge = document.createElement('span');
    badge.className = 'badge st-stopped';

    const sparkSpan = document.createElement('span');
    sparkSpan.className = 'job-spark';

    const rateSpan = document.createElement('span');
    rateSpan.className = 'job-rate';

    const lagSpan = document.createElement('span');
    lagSpan.className = 'job-lag';

    const actionBtn = document.createElement('button');
    actionBtn.type = 'button';
    actionBtn.className = 'job-action btn-start';

    const gearBtn = document.createElement('button');
    gearBtn.type = 'button';
    gearBtn.className = 'job-gear btn-plain';
    gearBtn.textContent = '⚙';
    gearBtn.setAttribute('aria-expanded', 'false');

    main.append(titleDiv, badge, sparkSpan, rateSpan, lagSpan, actionBtn, gearBtn);

    const optionsDiv = document.createElement('div');
    optionsDiv.className = 'job-options';
    optionsDiv.hidden = true;

    const optLine = document.createElement('div');
    optLine.className = 'opt-line';

    const optStart = document.createElement('select');
    optStart.className = 'opt-start';
    const startChoices = [
      ['resume', '이어서'],
      ['latest', '최신부터'],
      ['earliest', '처음부터'],
    ];
    for (const [val, text] of startChoices) {
      const opt = document.createElement('option');
      opt.value = val;
      opt.textContent = text;
      optStart.appendChild(opt);
    }
    const startLabel = createLabeledControl('시작 위치', optStart, false);

    const optLimit = document.createElement('input');
    optLimit.type = 'number';
    optLimit.className = 'opt-limit';
    optLimit.min = '0';
    optLimit.max = '1000000';
    optLimit.step = '1';
    const limitLabel = document.createElement('label');
    limitLabel.append(document.createTextNode('초당 최대 '), optLimit, document.createTextNode(' 건'));

    const optTimestamp = document.createElement('input');
    optTimestamp.type = 'checkbox';
    optTimestamp.className = 'opt-timestamp';
    const tsLabel = createLabeledControl('원본 시각', optTimestamp, true);

    const optPartition = document.createElement('input');
    optPartition.type = 'checkbox';
    optPartition.className = 'opt-partition';
    const partLabel = createLabeledControl('원본 파티션', optPartition, true);

    const optEditBtn = document.createElement('button');
    optEditBtn.type = 'button';
    optEditBtn.className = 'opt-edit btn-plain';
    optEditBtn.textContent = '이름·토픽·그룹 ID 바꾸기';

    const optDeleteBtn = document.createElement('button');
    optDeleteBtn.type = 'button';
    optDeleteBtn.className = 'opt-delete btn-plain';
    optDeleteBtn.textContent = '삭제';

    optLine.append(startLabel, limitLabel, tsLabel, partLabel, optEditBtn, optDeleteBtn);

    const optHint = document.createElement('p');
    optHint.className = 'opt-hint';
    optHint.hidden = true;

    const optForm = document.createElement('form');
    optForm.className = 'opt-form';
    optForm.hidden = true;

    const optName = document.createElement('input');
    optName.type = 'text';
    optName.className = 'opt-name';
    const nameLabel = createLabeledControl('이름', optName, false);

    const optSource = document.createElement('input');
    optSource.type = 'text';
    optSource.className = 'opt-source';
    const srcLabel = createLabeledControl('보내는 토픽', optSource, false);

    const optTarget = document.createElement('input');
    optTarget.type = 'text';
    optTarget.className = 'opt-target';
    const tgtLabel = createLabeledControl('받는 토픽', optTarget, false);

    const optGroup = document.createElement('input');
    optGroup.type = 'text';
    optGroup.className = 'opt-group';
    const grpLabel = createLabeledControl('그룹 ID', optGroup, false);

    const optSaveBtn = document.createElement('button');
    optSaveBtn.type = 'submit';
    optSaveBtn.className = 'btn-primary';
    optSaveBtn.textContent = '저장';

    const optCancelBtn = document.createElement('button');
    optCancelBtn.type = 'button';
    optCancelBtn.className = 'opt-cancel btn-plain';
    optCancelBtn.textContent = '취소';

    optForm.append(nameLabel, srcLabel, tgtLabel, grpLabel, optSaveBtn, optCancelBtn);

    const optConfirm = document.createElement('div');
    optConfirm.className = 'opt-confirm';
    optConfirm.hidden = true;

    const confirmSpan = document.createElement('span');
    const confirmDeleteBtn = document.createElement('button');
    confirmDeleteBtn.type = 'button';
    confirmDeleteBtn.className = 'btn-danger';
    confirmDeleteBtn.textContent = '삭제';

    const confirmCancelBtn = document.createElement('button');
    confirmCancelBtn.type = 'button';
    confirmCancelBtn.className = 'btn-plain';
    confirmCancelBtn.textContent = '취소';

    optConfirm.append(confirmSpan, confirmDeleteBtn, confirmCancelBtn);

    const optMsg = document.createElement('p');
    optMsg.className = 'opt-msg';
    optMsg.setAttribute('role', 'alert');

    const startConfirmDiv = document.createElement('div');
    startConfirmDiv.className = 'job-start-confirm';
    startConfirmDiv.hidden = true;

    const startConfirmSpan = document.createElement('span');
    const startConfirmOkBtn = document.createElement('button');
    startConfirmOkBtn.type = 'button';
    startConfirmOkBtn.className = 'btn-primary';
    startConfirmOkBtn.textContent = '처음부터 시작';

    const startConfirmCancelBtn = document.createElement('button');
    startConfirmCancelBtn.type = 'button';
    startConfirmCancelBtn.className = 'btn-plain';
    startConfirmCancelBtn.textContent = '취소';

    startConfirmDiv.append(startConfirmSpan, startConfirmOkBtn, startConfirmCancelBtn);

    optionsDiv.append(optLine, optHint, optForm, optConfirm, optMsg);
    li.append(main, startConfirmDiv, optionsDiv);

    const entry = {
      id: jobId,
      li,
      nameBtn,
      tagSpan,
      topicsDiv,
      groupDiv,
      errorDiv,
      badge,
      sparkSpan,
      rateSpan,
      lagSpan,
      actionBtn,
      gearBtn,
      startConfirmDiv,
      startConfirmSpan,
      startConfirmOkBtn,
      startConfirmCancelBtn,
      optionsDiv,
      optStart,
      optLimit,
      limitLabel,
      optTimestamp,
      optPartition,
      optEditBtn,
      optDeleteBtn,
      optHint,
      optForm,
      optName,
      optSource,
      optTarget,
      optGroup,
      optSaveBtn,
      optCancelBtn,
      optConfirm,
      confirmSpan,
      confirmDeleteBtn,
      confirmCancelBtn,
      optMsg,
      actionMode: null,
      modeChangedAt: 0,
      editOrigName: '',
      editWasAutoName: false,
    };

    nameBtn.addEventListener('click', () => {
      openDetailView(jobId);
    });

    actionBtn.addEventListener('click', () => {
      handleRowActionClick(entry);
    });

    gearBtn.addEventListener('click', () => {
      const willOpen = entry.optionsDiv.hidden;
      entry.optionsDiv.hidden = !willOpen;
      entry.gearBtn.setAttribute('aria-expanded', willOpen ? 'true' : 'false');
      if (!willOpen) {
        entry.optForm.hidden = true;
        entry.optConfirm.hidden = true;
        entry.optMsg.textContent = '';
      }
    });

    startConfirmCancelBtn.addEventListener('click', () => {
      entry.startConfirmDiv.hidden = true;
    });

    startConfirmOkBtn.addEventListener('click', () => {
      const job = jobs.find((j) => j.id === entry.id);
      if (!job) {
        entry.startConfirmDiv.hidden = true;
        return;
      }
      const st = getEffectiveStatus(job);
      if ((st !== 'stopped' && st !== 'error') || savingJobs.has(job.id)) {
        return;
      }
      const currentPending = pendingActions.get(job.id);
      if (currentPending && currentPending.mode === 'starting') {
        return;
      }
      if (!checkClusterGuardBeforeStart()) {
        return;
      }
      entry.startConfirmDiv.hidden = true;
      startJobByUser(job);
    });

    optStart.addEventListener('change', () => {
      updateLimitLabelVisibility(entry, entry.optStart.value);
      handleQuickOptionChange(entry, 'startFrom', entry.optStart.value).catch(() => {});
    });

    optLimit.addEventListener('change', () => {
      const job = jobs.find((j) => j.id === entry.id);
      if (!job) return;
      const prevLimit = getJobCatchUpLimit(job);
      if (!isJobEditable(job)) {
        entry.optLimit.value = String(prevLimit);
        return;
      }
      const raw = entry.optLimit.value.trim();
      if (!/^\d+$/.test(raw)) {
        entry.optLimit.value = String(prevLimit);
        entry.optMsg.textContent = '0에서 1000000 사이의 정수를 넣으세요. 0은 제한 없음입니다.';
        return;
      }
      const parsed = Number(raw);
      if (!Number.isSafeInteger(parsed) || parsed < 0 || parsed > 1000000) {
        entry.optLimit.value = String(prevLimit);
        entry.optMsg.textContent = '0에서 1000000 사이의 정수를 넣으세요. 0은 제한 없음입니다.';
        return;
      }
      handleQuickOptionChange(entry, 'catchUpLimit', parsed).catch(() => {});
    });

    optTimestamp.addEventListener('change', () => {
      handleQuickOptionChange(entry, 'preserveTimestamp', entry.optTimestamp.checked).catch(() => {});
    });

    optPartition.addEventListener('change', () => {
      handleQuickOptionChange(entry, 'preservePartition', entry.optPartition.checked).catch(() => {});
    });

    optEditBtn.addEventListener('click', () => {
      openOptEditForm(entry);
    });

    optCancelBtn.addEventListener('click', () => {
      entry.optForm.hidden = true;
      entry.optMsg.textContent = '';
    });

    optForm.addEventListener('submit', (e) => {
      handleSubmitOptEditForm(e, entry).catch(() => {});
    });

    optDeleteBtn.addEventListener('click', () => {
      openOptDeleteConfirm(entry);
    });

    confirmCancelBtn.addEventListener('click', () => {
      entry.optConfirm.hidden = true;
    });

    confirmDeleteBtn.addEventListener('click', () => {
      handleConfirmRowDelete(entry).catch(() => {});
    });

    return entry;
  }

  function updateLimitLabelVisibility(entry, startFrom) {
    entry.limitLabel.hidden = startFrom === 'latest';
  }

  function getJobCatchUpLimit(job) {
    return typeof job.catchUpLimit === 'number' && Number.isFinite(job.catchUpLimit)
      ? job.catchUpLimit
      : 1000;
  }

  function buildStartConfirmText(job) {
    const limit = getJobCatchUpLimit(job);
    if (limit === 0) {
      return 'A에 쌓인 메시지를 처음부터 모두 다시 보냅니다. 속도 제한이 없습니다. 운영에 부담이 될 수 있습니다.';
    }
    return `A에 쌓인 메시지를 처음부터 모두 다시 보냅니다. 초당 ${formatInt(limit)}건으로 제한합니다.`;
  }

  function updateRowLockState(entry, job) {
    const locked = !isJobEditable(job);
    entry.optStart.disabled = locked;
    entry.optLimit.disabled = locked;
    entry.optTimestamp.disabled = locked;
    entry.optPartition.disabled = locked;
    entry.optEditBtn.disabled = locked;
    entry.optDeleteBtn.disabled = locked;
    entry.optName.disabled = locked;
    entry.optSource.disabled = locked;
    entry.optTarget.disabled = locked;
    entry.optGroup.disabled = locked;
    entry.optSaveBtn.disabled = locked;
    entry.confirmDeleteBtn.disabled = locked;
    if (locked && !entry.optConfirm.hidden) {
      entry.optConfirm.hidden = true;
    }
  }

  function updateRowElements(entry, job) {
    const isSelected = selectedJobId === job.id;
    entry.li.classList.toggle('selected', isSelected);
    if (isSelected) {
      entry.nameBtn.setAttribute('aria-current', 'true');
    } else {
      entry.nameBtn.removeAttribute('aria-current');
    }

    const displayName = job.name || autoJobName(job.sourceTopic, job.targetTopic) || job.id;
    entry.nameBtn.textContent = displayName;
    entry.gearBtn.setAttribute('aria-label', `${displayName} 옵션`);

    const topicsText = autoJobName(job.sourceTopic, job.targetTopic);
    entry.topicsDiv.textContent = topicsText;
    entry.topicsDiv.hidden = displayName === topicsText;

    entry.groupDiv.textContent = `그룹 ID: ${job.groupId ?? ''}`;

    const startFrom = job.startFrom || 'resume';
    const catchUpLimit = getJobCatchUpLimit(job);
    if (job.catchUpActive) {
      entry.tagSpan.textContent = startFrom === 'earliest'
        ? `처음부터 · 초당 ${formatInt(catchUpLimit)}건 제한 중`
        : `초당 ${formatInt(catchUpLimit)}건 제한 중`;
      entry.tagSpan.hidden = false;
    } else if (startFrom === 'latest') {
      entry.tagSpan.textContent = '최신부터';
      entry.tagSpan.hidden = false;
    } else if (startFrom === 'earliest') {
      entry.tagSpan.textContent = '처음부터';
      entry.tagSpan.hidden = false;
    } else {
      entry.tagSpan.textContent = '';
      entry.tagSpan.hidden = true;
    }

    const effectiveStatus = getEffectiveStatus(job);
    if (shouldShowRowError(job, effectiveStatus)) {
      entry.errorDiv.textContent = formatKafkaError(job.lastError);
      entry.errorDiv.hidden = false;
    } else {
      entry.errorDiv.textContent = '';
      entry.errorDiv.hidden = true;
    }

    entry.badge.className = `badge st-${effectiveStatus}`;
    entry.badge.textContent = STATUS_LABELS[effectiveStatus] || effectiveStatus;

    renderSparkline(entry.sparkSpan, job.recentRates);

    if (effectiveStatus === 'stopped') {
      entry.rateSpan.textContent = '—';
    } else {
      entry.rateSpan.textContent = `${formatRate(job.ratePerSec || 0)}/초`;
    }

    if (job.lag === null || job.lag === undefined || typeof job.lag !== 'number' || !Number.isFinite(job.lag)) {
      entry.lagSpan.textContent = '';
    } else if (hasConnectionError(job)) {
      entry.lagSpan.textContent = `밀림 최소 ${formatInt(job.lag)}`;
    } else {
      entry.lagSpan.textContent = `밀림 ${formatInt(job.lag)}`;
    }

    let nextMode;
    if (effectiveStatus === 'stopped' || effectiveStatus === 'error') {
      nextMode = 'start';
    } else if (effectiveStatus === 'starting' || effectiveStatus === 'running') {
      nextMode = 'stop';
    } else {
      nextMode = 'stopping';
    }

    if (entry.actionMode !== null && entry.actionMode !== nextMode) {
      entry.modeChangedAt = Date.now();
    }
    entry.actionMode = nextMode;

    if (nextMode === 'start') {
      entry.actionBtn.className = 'job-action btn-start';
      entry.actionBtn.textContent = '시작';
      entry.actionBtn.disabled = false;
      entry.actionBtn.setAttribute('aria-label', `${displayName} 시작`);
    } else if (nextMode === 'stop') {
      entry.actionBtn.className = 'job-action btn-stop';
      entry.actionBtn.textContent = '중지';
      entry.actionBtn.disabled = false;
      entry.actionBtn.setAttribute('aria-label', `${displayName} 중지`);
    } else {
      entry.actionBtn.className = 'job-action btn-plain';
      entry.actionBtn.textContent = '중지 중';
      entry.actionBtn.disabled = true;
      entry.actionBtn.setAttribute('aria-label', `${displayName} 중지 중`);
    }

    if (!savingJobs.has(job.id)) {
      const active = document.activeElement;
      if (active !== entry.optStart) {
        entry.optStart.value = startFrom;
      }
      if (active !== entry.optLimit) {
        entry.optLimit.value = String(catchUpLimit);
      }
      if (active !== entry.optTimestamp) {
        entry.optTimestamp.checked = Boolean(job.preserveTimestamp);
      }
      if (active !== entry.optPartition) {
        entry.optPartition.checked = Boolean(job.preservePartition);
      }
    }

    updateLimitLabelVisibility(entry, entry.optStart.value);

    const canStartConfirm = (effectiveStatus === 'stopped' || effectiveStatus === 'error') && startFrom === 'earliest';
    if (!canStartConfirm) {
      entry.startConfirmDiv.hidden = true;
    } else if (!entry.startConfirmDiv.hidden) {
      entry.startConfirmSpan.textContent = buildStartConfirmText(job);
    }

    updateRowLockState(entry, job);
    updateEntryHint(entry, job);
  }

  function renderJobsList() {
    syncAddGroupAuto();
    const listEl = el('jobsList');
    const emptyEl = el('jobsEmpty');
    if (!listEl) return;

    if (jobs.length === 0) {
      listEl.textContent = '';
      rowMap.clear();
      if (emptyEl) {
        emptyEl.textContent = '아직 작업이 없습니다. 위에 "보내는 토픽 > 받는 토픽"을 쓰고 Enter를 누르세요.';
        emptyEl.hidden = false;
      }
      return;
    }

    if (emptyEl) emptyEl.hidden = true;

    const seenIds = new Set();
    jobs.forEach((job, idx) => {
      seenIds.add(job.id);
      let entry = rowMap.get(job.id);
      if (!entry) {
        entry = createRowElements(job.id);
        rowMap.set(job.id, entry);
      }
      updateRowElements(entry, job);
      const currentChild = listEl.children[idx];
      if (currentChild !== entry.li) {
        listEl.insertBefore(entry.li, currentChild || null);
      }
    });

    for (const [id, entry] of rowMap.entries()) {
      if (!seenIds.has(id)) {
        entry.li.remove();
        rowMap.delete(id);
      }
    }
  }

  async function handleQuickOptionChange(entry, field, newValue) {
    const job = jobs.find((j) => j.id === entry.id);
    if (!job) return;

    const prevStart = job.startFrom || 'resume';
    const prevLimit = getJobCatchUpLimit(job);
    const prevTs = Boolean(job.preserveTimestamp);
    const prevPart = Boolean(job.preservePartition);

    if (!isJobEditable(job)) {
      entry.optStart.value = prevStart;
      entry.optLimit.value = String(prevLimit);
      updateLimitLabelVisibility(entry, prevStart);
      entry.optTimestamp.checked = prevTs;
      entry.optPartition.checked = prevPart;
      updateEntryHint(entry, job);
      return;
    }

    entry.optMsg.textContent = '';
    savingJobs.add(job.id);
    updateRowLockState(entry, job);
    updateEntryHint(entry, job);

    try {
      jobsMutationEpoch += 1;
      const data = await apiRequest(`/api/jobs/${encodeURIComponent(job.id)}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ [field]: newValue }),
      });
      jobsMutationEpoch += 1;
      const updated = data && data.job;
      const idx = jobs.findIndex((j) => j.id === job.id);
      if (idx >= 0) {
        if (updated) {
          jobs[idx] = mergeJobRecord(jobs[idx], updated);
        } else {
          jobs[idx] = Object.assign({}, jobs[idx], { [field]: newValue });
        }
      }
      savingJobs.delete(job.id);
      renderAllState();
      refreshJobsAfterMutation();
    } catch (err) {
      savingJobs.delete(job.id);
      const cur = jobs.find((j) => j.id === entry.id);
      if (cur) {
        const curStart = cur.startFrom || 'resume';
        entry.optStart.value = curStart;
        entry.optLimit.value = String(getJobCatchUpLimit(cur));
        updateLimitLabelVisibility(entry, curStart);
        entry.optTimestamp.checked = Boolean(cur.preserveTimestamp);
        entry.optPartition.checked = Boolean(cur.preservePartition);
        updateRowLockState(entry, cur);
        updateEntryHint(entry, cur);
      }
      entry.optMsg.textContent = err.message;
    }
  }

  function openOptEditForm(entry) {
    const job = jobs.find((j) => j.id === entry.id);
    if (!job || !isJobEditable(job)) return;
    entry.optConfirm.hidden = true;
    entry.optMsg.textContent = '';

    const currentName = job.name ?? '';
    const autoName = autoJobName(job.sourceTopic, job.targetTopic);
    entry.editOrigName = currentName;
    entry.editWasAutoName = currentName === autoName;

    entry.optName.value = currentName;
    entry.optSource.value = job.sourceTopic ?? '';
    entry.optTarget.value = job.targetTopic ?? '';
    entry.optGroup.value = job.groupId ?? '';
    entry.optForm.hidden = false;
    entry.optName.focus();
  }

  async function handleSubmitOptEditForm(e, entry) {
    e.preventDefault();
    const job = jobs.find((j) => j.id === entry.id);
    if (!job || !isJobEditable(job)) return;

    entry.optMsg.textContent = '';
    const typedName = entry.optName.value.trim();
    const sourceTopic = entry.optSource.value.trim();
    const targetTopic = entry.optTarget.value.trim();
    const groupId = entry.optGroup.value.trim();

    let nameToSend = typedName;
    if (entry.editWasAutoName && typedName === entry.editOrigName.trim()) {
      nameToSend = '';
    }

    savingJobs.add(job.id);
    updateRowLockState(entry, job);

    try {
      jobsMutationEpoch += 1;
      const data = await apiRequest(`/api/jobs/${encodeURIComponent(job.id)}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name: nameToSend,
          sourceTopic,
          targetTopic,
          groupId,
        }),
      });
      jobsMutationEpoch += 1;
      const updated = data && data.job;
      const idx = jobs.findIndex((j) => j.id === job.id);
      if (idx >= 0 && updated) {
        jobs[idx] = mergeJobRecord(jobs[idx], updated);
      }
      savingJobs.delete(job.id);
      entry.optForm.hidden = true;
      renderAllState();
      showMsg('저장했습니다.', false);
      refreshJobsAfterMutation();
    } catch (err) {
      savingJobs.delete(job.id);
      const cur = jobs.find((j) => j.id === entry.id);
      if (cur) updateRowLockState(entry, cur);
      entry.optMsg.textContent = err.message;
    }
  }

  function openOptDeleteConfirm(entry) {
    const job = jobs.find((j) => j.id === entry.id);
    if (!job || !isJobEditable(job)) return;
    entry.optForm.hidden = true;
    entry.optMsg.textContent = '';
    const displayName = job.name || autoJobName(job.sourceTopic, job.targetTopic) || job.id;
    entry.confirmSpan.textContent = `'${displayName}' 작업을 삭제할까요? Kafka의 메시지는 지워지지 않습니다.`;
    entry.optConfirm.hidden = false;
  }

  async function handleConfirmRowDelete(entry) {
    const job = jobs.find((j) => j.id === entry.id);
    if (!job || !isJobEditable(job)) return;
    const targetJobId = job.id;

    entry.optMsg.textContent = '';
    savingJobs.add(targetJobId);
    updateRowLockState(entry, job);

    try {
      jobsMutationEpoch += 1;
      await apiRequest(`/api/jobs/${encodeURIComponent(targetJobId)}`, {
        method: 'DELETE',
      });
      jobsMutationEpoch += 1;
      savingJobs.delete(targetJobId);
      pendingActions.delete(targetJobId);
      jobs = jobs.filter((j) => j.id !== targetJobId);
      if (selectedJobId === targetJobId) {
        exitDetailToList(false);
      }
      renderAllState();
      showMsg('삭제했습니다.', false);
      refreshJobsAfterMutation();
    } catch (err) {
      savingJobs.delete(targetJobId);
      const cur = jobs.find((j) => j.id === targetJobId);
      if (cur) updateRowLockState(entry, cur);
      entry.optMsg.textContent = err.message;
    }
  }

  function isClustersNeverSaved() {
    return !loadedClusters.source && !loadedClusters.target;
  }

  function normalizeBrokersText(raw) {
    if (Array.isArray(raw)) {
      return raw.map((s) => String(s).trim()).filter(Boolean).join(', ');
    }
    if (typeof raw === 'string') {
      return raw.split(',').map((s) => s.trim()).filter(Boolean).join(', ');
    }
    return '';
  }

  function isClusterSideDirty(prefix, cluster) {
    const brokersVal = normalizeBrokersText(el(`${prefix}-brokers`)?.value || '');
    const sslVal = Boolean(el(`${prefix}-ssl`)?.checked);
    const mechVal = el(`${prefix}-sasl-mechanism`)?.value || 'none';
    const userVal = (el(`${prefix}-sasl-username`)?.value || '').trim();
    const passVal = el(`${prefix}-sasl-password`)?.value || '';

    const loadedBrokers = normalizeBrokersText(cluster && cluster.brokers);
    const loadedSsl = Boolean(cluster && cluster.ssl);
    const sasl = (cluster && cluster.sasl) || {};
    const loadedMech = sasl.mechanism || 'none';
    const loadedUser = (sasl.username || '').trim();

    if (brokersVal !== loadedBrokers) return true;
    if (sslVal !== loadedSsl) return true;
    if (mechVal !== loadedMech) return true;
    if (userVal !== loadedUser) return true;
    if (passVal.length > 0) return true;
    return false;
  }

  function isClustersDirty() {
    if (!clusterLoadReady) return false;
    return (
      isClusterSideDirty('src', loadedClusters.source) ||
      isClusterSideDirty('tgt', loadedClusters.target)
    );
  }

  function checkClusterGuardBeforeStart() {
    if (!clusterLoadReady) {
      showMsg('저장된 주소를 아직 불러오지 못했습니다. 잠시 뒤 다시 눌러 주세요.', true);
      return false;
    }
    if (isClustersNeverSaved() && !isClustersDirty()) {
      showMsg('A와 B 주소를 먼저 저장하세요.', true);
      el('src-brokers')?.focus();
      return false;
    }
    if (isClustersNeverSaved()) {
      const srcVal = (el('src-brokers')?.value || '').trim();
      const tgtVal = (el('tgt-brokers')?.value || '').trim();
      if (!srcVal && !tgtVal && !isClustersDirty()) {
        showMsg('A와 B 주소를 먼저 저장하세요.', true);
        el('src-brokers')?.focus();
        return false;
      }
      showMsg('바꾼 주소를 먼저 저장하세요.', true);
      const saveBtn = el('saveClustersBtn');
      if (saveBtn && !saveBtn.hidden) {
        saveBtn.focus();
      } else {
        el('src-brokers')?.focus();
      }
      return false;
    }
    if (isClustersDirty()) {
      showMsg('바꾼 주소를 먼저 저장하세요.', true);
      el('saveClustersBtn')?.focus();
      return false;
    }
    return true;
  }

  function handleRowActionClick(entry) {
    const job = jobs.find((j) => j.id === entry.id);
    if (!job) return;
    // Use the button meaning the user saw at click time.
    const intendedMode = entry.actionMode;
    if (
      (intendedMode === 'start' || intendedMode === 'stop') &&
      entry.modeChangedAt > 0 &&
      Date.now() - entry.modeChangedAt < 600
    ) {
      return;
    }
    const currentPending = pendingActions.get(job.id);
    if (intendedMode === 'start') {
      if (currentPending && currentPending.mode === 'starting') {
        return;
      }
      if ((job.startFrom || 'resume') === 'earliest') {
        entry.startConfirmSpan.textContent = buildStartConfirmText(job);
        entry.startConfirmDiv.hidden = false;
        entry.startConfirmCancelBtn.focus();
        return;
      }
      if (!checkClusterGuardBeforeStart()) {
        return;
      }
      startJobByUser(job);
    } else if (intendedMode === 'stop') {
      if (currentPending && currentPending.mode === 'stopping') {
        return;
      }
      stopJobByUser(job);
    }
  }

  function extractResponseStatus(res) {
    const st = res && res.status;
    if (typeof st === 'string') return st;
    if (st && typeof st.status === 'string') return st.status;
    return null;
  }

  function getJobDisplayName(job) {
    return job.name || autoJobName(job.sourceTopic, job.targetTopic) || job.id;
  }

  function isStartAllTarget(job) {
    const st = getEffectiveStatus(job);
    return st === 'stopped' || st === 'error';
  }

  function isStopAllTarget(job) {
    const st = getEffectiveStatus(job);
    return st === 'starting' || st === 'running';
  }

  function snapshotStartAll() {
    const targets = [];
    let activeCount = 0;
    for (const j of jobs) {
      if (isStartAllTarget(j)) {
        targets.push({
          id: j.id,
          name: getJobDisplayName(j),
          startFrom: j.startFrom || 'resume',
          catchUpLimit: getJobCatchUpLimit(j),
        });
      } else if (isStopAllTarget(j)) {
        activeCount += 1;
      }
    }
    return { targets, activeCount };
  }

  function isSameStartAllSnapshot(prev, next) {
    if (!prev || !next) return false;
    if (prev.activeCount !== next.activeCount) return false;
    if (prev.targets.length !== next.targets.length) return false;
    for (let i = 0; i < prev.targets.length; i += 1) {
      const a = prev.targets[i];
      const b = next.targets[i];
      if (
        a.id !== b.id ||
        a.name !== b.name ||
        a.startFrom !== b.startFrom ||
        a.catchUpLimit !== b.catchUpLimit
      ) {
        return false;
      }
    }
    return true;
  }

  function updateBulkButtons() {
    const box = el('bulkActions');
    const startBtn = el('startAllBtn');
    const stopBtn = el('stopAllBtn');
    if (!box || !startBtn || !stopBtn) return;
    if (jobs.length === 0) {
      box.hidden = true;
      return;
    }
    box.hidden = false;
    let startCount = 0;
    let stopCount = 0;
    for (const j of jobs) {
      if (isStartAllTarget(j)) startCount += 1;
      if (isStopAllTarget(j)) stopCount += 1;
    }
    startBtn.disabled = startCount === 0 || bulkStartRun !== null;
    stopBtn.disabled = stopCount === 0 && bulkStartRun === null;
  }

  function renderStartAllConfirm(snapshot) {
    pendingStartAll = snapshot;
    const box = el('startAllConfirm');
    const textEl = el('startAllConfirmText');
    const okBtn = el('startAllOkBtn');
    if (!box || !textEl || !okBtn) return;
    textEl.textContent = '';

    const appendLine = (text) => {
      const div = document.createElement('div');
      div.textContent = text;
      textEl.appendChild(div);
    };

    let firstLine = `멈췄거나 오류가 난 작업 ${snapshot.targets.length}개를 모두 시작합니다.`;
    if (snapshot.activeCount > 0) {
      firstLine += ` 이미 켜진 ${snapshot.activeCount}개는 그대로 둡니다.`;
    }
    appendLine(firstLine);

    const resume = snapshot.targets.filter((t) => t.startFrom === 'resume');
    if (resume.length > 0) {
      const desc = resume
        .map((t) => (t.catchUpLimit === 0 ? `${t.name} (속도 제한 없음)` : t.name))
        .join(', ');
      const hasLimited = resume.some((t) => t.catchUpLimit !== 0);
      const limitNote = hasLimited ? ' 밀린 메시지가 많으면 속도를 제한합니다.' : '';
      appendLine(`이어서 ${resume.length}개: ${desc} — 멈춘 곳부터 보냅니다. 처음 켜는 작업은 지금부터 들어오는 메시지만 보냅니다.${limitNote}`);
    }

    const earliest = snapshot.targets.filter((t) => t.startFrom === 'earliest');
    if (earliest.length > 0) {
      const desc = earliest
        .map((t) => (t.catchUpLimit === 0 ? `${t.name} (속도 제한 없음)` : `${t.name} (초당 ${formatInt(t.catchUpLimit)}건 제한)`))
        .join(', ');
      appendLine(`처음부터 ${earliest.length}개: ${desc} — A에 쌓인 메시지를 모두 다시 보냅니다.`);
    }

    const latest = snapshot.targets.filter((t) => t.startFrom === 'latest');
    if (latest.length > 0) {
      const desc = latest.map((t) => t.name).join(', ');
      appendLine(`최신부터 ${latest.length}개: ${desc} — 멈춘 동안 들어온 메시지는 건너뜁니다.`);
    }

    okBtn.textContent = `${snapshot.targets.length}개 전체 시작`;
    box.hidden = false;
  }

  function closeStartAllConfirm() {
    pendingStartAll = null;
    const box = el('startAllConfirm');
    if (box) box.hidden = true;
  }

  function handleStartAllClick() {
    if (bulkStartRun) return;
    if (savingJobs.size > 0) {
      showMsg('저장이 끝난 뒤 다시 눌러 주세요.', true);
      return;
    }
    if (!checkClusterGuardBeforeStart()) {
      return;
    }
    const snapshot = snapshotStartAll();
    if (snapshot.targets.length === 0) return;
    renderStartAllConfirm(snapshot);
    el('startAllCancelBtn')?.focus();
  }

  async function handleStartAllConfirmOk() {
    if (bulkStartRun) return;
    if (!pendingStartAll) {
      closeStartAllConfirm();
      return;
    }
    if (savingJobs.size > 0) {
      showMsg('저장이 끝난 뒤 다시 눌러 주세요.', true);
      return;
    }
    if (!checkClusterGuardBeforeStart()) {
      return;
    }
    const current = snapshotStartAll();
    if (!isSameStartAllSnapshot(pendingStartAll, current)) {
      if (current.targets.length === 0) {
        closeStartAllConfirm();
      } else {
        renderStartAllConfirm(current);
      }
      showMsg('작업 상태가 바뀌었습니다. 다시 확인해 주세요.', true);
      return;
    }

    const targets = current.targets;
    closeStartAllConfirm();
    const run = { cancelled: false };
    bulkStartRun = run;
    const startBtn = el('startAllBtn');
    let started = 0;
    let skipped = 0;
    const failed = [];

    try {
      renderAllState();
      for (let i = 0; i < targets.length; i += 1) {
        if (run.cancelled) break;
        if (startBtn) {
          startBtn.textContent = `전체 시작 중 ${i + 1}/${targets.length}`;
        }
        const item = targets[i];
        const job = jobs.find((j) => j.id === item.id);
        if (
          !job ||
          !isStartAllTarget(job) ||
          (job.startFrom || 'resume') !== item.startFrom ||
          getJobCatchUpLimit(job) !== item.catchUpLimit ||
          savingJobs.has(item.id)
        ) {
          skipped += 1;
          continue;
        }
        const result = await startJobByUser(job, { quiet: true });
        if (run.cancelled) break;
        if (result === 'running') {
          started += 1;
        } else if (result === 'failed') {
          failed.push(item.name);
        } else {
          skipped += 1;
        }
      }
    } finally {
      if (bulkStartRun === run) {
        bulkStartRun = null;
      }
      if (startBtn) {
        startBtn.textContent = '전체 시작';
      }
      renderAllState();
    }

    if (run.cancelled) return;
    if (failed.length > 0) {
      let msg = `전체 시작: ${started}개 시작, ${failed.length}개 실패 (${failed.join(', ')})`;
      if (skipped > 0) msg += `, ${skipped}개 건너뜀`;
      showMsg(msg, true);
    } else if (skipped > 0) {
      showMsg(`전체 시작: ${started}개 시작, ${skipped}개 건너뜀`, false);
    } else {
      showMsg(`전체 시작: ${started}개를 시작했습니다.`, false);
    }
  }

  async function handleStopAllClick() {
    closeStartAllConfirm();
    let cancelledStart = false;
    if (bulkStartRun && !bulkStartRun.cancelled) {
      bulkStartRun.cancelled = true;
      cancelledStart = true;
    }
    const targets = jobs.filter((j) => isStopAllTarget(j));
    if (targets.length === 0) {
      renderAllState();
      if (cancelledStart) {
        showMsg('남은 전체 시작을 취소했습니다.', false);
      }
      return;
    }
    const names = targets.map((j) => getJobDisplayName(j));
    const results = await Promise.all(targets.map((j) => stopJobByUser(j, { quiet: true })));
    let stopped = 0;
    const failed = [];
    for (let i = 0; i < results.length; i += 1) {
      if (results[i] === 'stopped') {
        stopped += 1;
      } else if (results[i] === 'failed') {
        failed.push(names[i]);
      }
    }
    if (failed.length > 0) {
      showMsg(`전체 중단: ${stopped}개 멈춤, ${failed.length}개 실패 (${failed.join(', ')}) — 작업 줄에서 다시 중지하세요.`, true);
    } else {
      showMsg(`전체 중단: ${stopped}개를 멈췄습니다.`, false);
    }
  }

  async function startJobByUser(job, { quiet = false } = {}) {
    const jobId = job.id;
    const jobName = getJobDisplayName(job);
    const mySeq = ++actionSeq;
    pendingActions.set(jobId, { mode: 'starting', seq: mySeq });
    jobsMutationEpoch += 1;
    renderAllState();

    try {
      const res = await apiRequest(`/api/jobs/${encodeURIComponent(jobId)}/start`, {
        method: 'POST',
      });
      const cur = pendingActions.get(jobId);
      const isLatest = Boolean(cur && cur.seq === mySeq);
      const statusStr = extractResponseStatus(res);
      if (isLatest) {
        pendingActions.delete(jobId);
        const target = jobs.find((j) => j.id === jobId);
        if (target && statusStr) {
          target.status = statusStr;
        }
        if (statusStr === 'running') {
          if (!quiet) showMsg(`${jobName}: 시작했습니다.`, false);
          return 'running';
        }
      }
      return 'cancelled';
    } catch (err) {
      const cur = pendingActions.get(jobId);
      const isLatest = Boolean(cur && cur.seq === mySeq);
      if (isLatest) {
        pendingActions.delete(jobId);
        if (!quiet) showMsg(`${jobName}: 시작 실패: ${formatKafkaError(err.message)}`, true);
        return 'failed';
      }
      return 'cancelled';
    } finally {
      jobsMutationEpoch += 1;
      renderAllState();
      refreshJobsAfterMutation();
    }
  }

  async function stopJobByUser(job, { quiet = false } = {}) {
    const jobId = job.id;
    const jobName = getJobDisplayName(job);
    const mySeq = ++actionSeq;
    pendingActions.set(jobId, { mode: 'stopping', seq: mySeq });
    jobsMutationEpoch += 1;
    renderAllState();

    try {
      const res = await apiRequest(`/api/jobs/${encodeURIComponent(jobId)}/stop`, {
        method: 'POST',
      });
      const cur = pendingActions.get(jobId);
      const isLatest = Boolean(cur && cur.seq === mySeq);
      const statusStr = extractResponseStatus(res);
      if (isLatest) {
        pendingActions.delete(jobId);
        const target = jobs.find((j) => j.id === jobId);
        if (target && statusStr) {
          target.status = statusStr;
        }
        if (!quiet) showMsg(`${jobName}: 중지했습니다.`, false);
        return 'stopped';
      }
      return 'cancelled';
    } catch (err) {
      const cur = pendingActions.get(jobId);
      const isLatest = Boolean(cur && cur.seq === mySeq);
      if (isLatest) {
        pendingActions.delete(jobId);
        if (!quiet) showMsg(`${jobName}: 중지 실패: ${err.message}`, true);
        return 'failed';
      }
      return 'cancelled';
    } finally {
      jobsMutationEpoch += 1;
      renderAllState();
      refreshJobsAfterMutation();
    }
  }

  // Add job one-line form
  function parseTopicPair(raw) {
    const text = String(raw || '').trim();
    if (!text) return null;
    let sep = null;
    if (text.includes('->')) {
      sep = '->';
    } else if (text.includes('→')) {
      sep = '→';
    } else if (text.includes('>')) {
      sep = '>';
    }
    if (!sep) return null;
    const parts = text.split(sep);
    if (parts.length !== 2) return null;
    const sourceTopic = parts[0].trim();
    const targetTopic = parts[1].trim();
    if (!sourceTopic || !targetTopic) return null;
    if (
      sourceTopic.includes('>') || sourceTopic.includes('→') ||
      targetTopic.includes('>') || targetTopic.includes('→')
    ) {
      return null;
    }
    return { sourceTopic, targetTopic };
  }

  let addGroupManual = false;

  function computeAutoGroupId(sourceTopic) {
    const base = `kafka-bridge-${sourceTopic}`;
    const used = new Set(jobs.map((j) => j.groupId).filter(Boolean));
    if (!used.has(base)) return base;
    let n = 2;
    while (used.has(`${base}-${n}`)) {
      n += 1;
    }
    return `${base}-${n}`;
  }

  function syncAddGroupAuto() {
    const input = el('addInput');
    const groupInput = el('addGroup');
    const hint = el('addGroupHint');
    if (!input || !groupInput) return;
    if (hint) hint.hidden = !addGroupManual;
    if (addGroupManual) return;
    if (document.activeElement === groupInput && groupInput.value === '') return;
    const parsed = parseTopicPair(input.value);
    groupInput.value = parsed ? computeAutoGroupId(parsed.sourceTopic) : '';
  }

  async function handleAddSubmit(e) {
    e.preventDefault();
    if (addInFlight) return;
    const input = el('addInput');
    const groupInput = el('addGroup');
    const addMsg = el('addMsg');
    const addBtn = el('addBtn');
    if (!input) return;

    const parsed = parseTopicPair(input.value);
    if (!parsed) {
      if (addMsg) addMsg.textContent = '"orders > orders-mirror"처럼 써 주세요.';
      input.focus();
      return;
    }

    const payload = { sourceTopic: parsed.sourceTopic, targetTopic: parsed.targetTopic };
    if (addGroupManual && groupInput) {
      payload.groupId = groupInput.value.trim();
    }

    if (addMsg) addMsg.textContent = '';
    addInFlight = true;
    if (addBtn) addBtn.disabled = true;

    try {
      jobsMutationEpoch += 1;
      const data = await apiRequest('/api/jobs', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      jobsMutationEpoch += 1;
      const created = data && data.job;
      if (created && created.id) {
        const idx = jobs.findIndex((j) => j.id === created.id);
        if (idx >= 0) {
          jobs[idx] = mergeJobRecord(jobs[idx], created);
        } else {
          jobs.push(created);
        }
      }
      input.value = '';
      addGroupManual = false;
      if (groupInput) groupInput.value = '';
      syncAddGroupAuto();
      renderAllState();
      input.focus();
      showMsg('추가했습니다. "시작"을 누르면 그때부터 들어오는 메시지만 보냅니다.', false);
      refreshJobsAfterMutation();
    } catch (err) {
      if (addMsg) addMsg.textContent = err.message;
      input.focus();
    } finally {
      addInFlight = false;
      if (addBtn) addBtn.disabled = false;
    }
  }

  // View switching (view-list / view-detail)
  function isDetailView() {
    return document.body.classList.contains('view-detail');
  }

  function applyViewState() {
    const detailSection = el('jobDetail');
    const inDetail = Boolean(selectedJobId && jobs.some((j) => j.id === selectedJobId));
    if (inDetail) {
      document.body.classList.remove('view-list');
      document.body.classList.add('view-detail');
      if (detailSection) detailSection.hidden = false;
    } else {
      document.body.classList.remove('view-detail');
      document.body.classList.add('view-list');
      if (detailSection) detailSection.hidden = true;
    }
  }

  function openDetailView(jobId) {
    const target = jobs.find((j) => j.id === jobId);
    if (!target) return;
    const changed = selectedJobId !== target.id;
    selectedJobId = target.id;
    applyViewState();
    if (changed) {
      clearLogsPanel();
      setDashboardJob(target.id);
      const logsDetails = el('logsDetails');
      if (logsDetails && logsDetails.open) {
        pollLogsNow().catch(() => {});
      }
    }
    renderAllState();
    el('backBtn')?.focus();
  }

  function exitDetailToList(restoreFocus) {
    const prevId = selectedJobId;
    selectedJobId = null;
    clearLogsPanel();
    setDashboardJob(null);
    applyViewState();
    renderAllState();
    if (restoreFocus && prevId) {
      const entry = rowMap.get(prevId);
      if (entry && entry.nameBtn) {
        entry.nameBtn.focus();
      }
    }
  }

  function handleGlobalKeydown(e) {
    if (e.key !== 'Escape') return;
    if (!isDetailView()) return;
    const active = document.activeElement;
    if (active) {
      const tag = active.tagName;
      if (tag === 'INPUT' || tag === 'SELECT' || tag === 'TEXTAREA' || active.isContentEditable) {
        return;
      }
    }
    e.preventDefault();
    exitDetailToList(true);
  }

  // Cluster bar & auth panel
  function isClusterFormFocused() {
    const form = el('clusterForm');
    const active = document.activeElement;
    if (!form || !active) return false;
    if (!form.contains(active)) return false;
    const tag = active.tagName;
    return tag === 'INPUT' || tag === 'SELECT' || tag === 'TEXTAREA';
  }

  function updateAuthButtonLabel() {
    const authBtn = el('authBtn');
    if (!authBtn) return;
    const srcSsl = Boolean(el('src-ssl')?.checked);
    const tgtSsl = Boolean(el('tgt-ssl')?.checked);
    const srcMech = el('src-sasl-mechanism')?.value || 'none';
    const tgtMech = el('tgt-sasl-mechanism')?.value || 'none';
    const noAuth = !srcSsl && !tgtSsl && srcMech === 'none' && tgtMech === 'none';
    authBtn.textContent = noAuth ? '로그인 없음' : '로그인 사용';
  }

  function updateClusterButtonsAndLock() {
    const runningLocked = hasAnyRunningJob();
    const inputsDisabled = runningLocked || clusterSaveInFlight || !clusterLoadReady;

    for (const id of CLUSTER_INPUT_IDS) {
      const input = el(id);
      if (input) input.disabled = inputsDisabled;
    }

    const note = el('clusterLockNote');
    if (note) {
      note.textContent = '주소를 바꾸려면 작업을 모두 중지하세요';
      note.hidden = !runningLocked;
    }

    const saveBtn = el('saveClustersBtn');
    const resetBtn = el('resetClustersBtn');
    if (!clusterLoadReady) {
      if (saveBtn) {
        saveBtn.hidden = true;
        saveBtn.disabled = true;
      }
      if (resetBtn) {
        resetBtn.hidden = true;
        resetBtn.disabled = true;
      }
      updateAuthButtonLabel();
      return;
    }

    const neverSaved = isClustersNeverSaved();
    const dirty = isClustersDirty();

    if (saveBtn) {
      const showSave = !runningLocked && (neverSaved || dirty);
      saveBtn.hidden = !showSave;
      saveBtn.disabled = inputsDisabled;
    }
    if (resetBtn) {
      const showReset = !runningLocked && !neverSaved && dirty;
      resetBtn.hidden = !showReset;
      resetBtn.disabled = inputsDisabled;
    }
    updateAuthButtonLabel();
  }

  function fillClusterSide(prefix, cluster) {
    const brokersEl = el(`${prefix}-brokers`);
    const sslEl = el(`${prefix}-ssl`);
    const mechEl = el(`${prefix}-sasl-mechanism`);
    const userEl = el(`${prefix}-sasl-username`);
    const passEl = el(`${prefix}-sasl-password`);

    const brokers = cluster ? normalizeBrokersText(cluster.brokers) : '';
    const ssl = Boolean(cluster && cluster.ssl);
    const sasl = (cluster && cluster.sasl) || {};
    const mech = sasl.mechanism || 'none';
    const username = sasl.username || '';
    const hasPassword = Boolean(sasl.hasPassword);

    if (brokersEl) brokersEl.value = brokers;
    if (sslEl) sslEl.checked = ssl;
    if (mechEl) mechEl.value = mech;
    if (userEl) userEl.value = username;
    if (passEl) {
      passEl.value = '';
      passEl.placeholder = hasPassword ? '저장됨' : '비밀번호';
    }
  }

  function fillClustersFromLoaded() {
    fillClusterSide('src', loadedClusters.source);
    fillClusterSide('tgt', loadedClusters.target);
    updateClusterButtonsAndLock();
  }

  function readClusterSide(prefix, prevCluster) {
    const brokers = (el(`${prefix}-brokers`)?.value || '').trim();
    const ssl = Boolean(el(`${prefix}-ssl`)?.checked);
    const mechanism = el(`${prefix}-sasl-mechanism`)?.value || 'none';
    const username = (el(`${prefix}-sasl-username`)?.value || '').trim();
    const password = el(`${prefix}-sasl-password`)?.value || '';
    const out = {
      brokers,
      ssl,
      sasl: {
        mechanism,
        username,
        password,
      },
    };
    if (prevCluster && prevCluster.clientId !== undefined) {
      out.clientId = prevCluster.clientId;
    }
    return out;
  }

  async function loadClusters(isRetry) {
    if (clusterLoadInFlight) return;
    clusterLoadInFlight = true;
    const myEpoch = ++clusterLoadEpoch;
    if (!isRetry) {
      clusterLoadReady = false;
      updateClusterButtonsAndLock();
    }
    const msgEl = el('clusterFormMsg');

    try {
      const data = await apiRequest('/api/clusters');
      if (myEpoch !== clusterLoadEpoch) return;
      const source = (data && data.source) || null;
      const target = (data && data.target) || null;
      loadedClusters = { source, target };
      if (msgEl) msgEl.textContent = '';
      if (!isClusterFormFocused() && !isClustersDirty()) {
        fillClusterSide('src', source);
        fillClusterSide('tgt', target);
      }
      clusterLoadReady = true;
      updateClusterButtonsAndLock();
    } catch (err) {
      if (myEpoch !== clusterLoadEpoch) return;
      clusterLoadReady = false;
      updateClusterButtonsAndLock();
      if (msgEl) msgEl.textContent = err.message;
    } finally {
      clusterLoadInFlight = false;
    }
  }

  function handleToggleAuthPanel() {
    const panel = el('authPanel');
    const btn = el('authBtn');
    if (!panel) return;
    const willOpen = panel.hidden;
    panel.hidden = !willOpen;
    if (btn) {
      btn.setAttribute('aria-expanded', willOpen ? 'true' : 'false');
    }
  }

  function handleResetClusters() {
    if (!clusterLoadReady || clusterSaveInFlight) return;
    const msgEl = el('clusterFormMsg');
    if (msgEl) msgEl.textContent = '';
    fillClustersFromLoaded();
  }

  async function handleSaveClusters(e) {
    e.preventDefault();
    if (clusterSaveInFlight || !clusterLoadReady || hasAnyRunningJob()) return;
    const msgEl = el('clusterFormMsg');
    if (msgEl) msgEl.textContent = '';

    const payload = {
      source: readClusterSide('src', loadedClusters.source),
      target: readClusterSide('tgt', loadedClusters.target),
    };

    clusterSaveInFlight = true;
    updateClusterButtonsAndLock();

    try {
      const data = await apiRequest('/api/clusters', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      const source = (data && data.source) || null;
      const target = (data && data.target) || null;
      clusterLoadEpoch += 1;
      loadedClusters = { source, target };
      fillClusterSide('src', source);
      fillClusterSide('tgt', target);
      clusterLoadReady = true;
      showMsg('주소를 저장했습니다.', false);
    } catch (err) {
      if (msgEl) msgEl.textContent = err.message;
    } finally {
      clusterSaveInFlight = false;
      updateClusterButtonsAndLock();
    }
  }

  // Logs & messages
  function clearLogsPanel() {
    logsEpoch += 1;
    logsPollEpoch = null;
    const tbody = el('msgTableBody');
    const emptyEl = el('msgEmpty');
    const tableEl = el('msgTable');
    const logBox = el('logBox');
    if (tbody) tbody.textContent = '';
    if (tableEl) tableEl.hidden = true;
    if (emptyEl) emptyEl.hidden = false;
    if (logBox) logBox.textContent = '';
  }

  function renderMessages(messages) {
    const tbody = el('msgTableBody');
    const tableEl = el('msgTable');
    const emptyEl = el('msgEmpty');
    if (!tbody) return;

    tbody.textContent = '';
    if (!Array.isArray(messages) || messages.length === 0) {
      if (tableEl) tableEl.hidden = true;
      if (emptyEl) emptyEl.hidden = false;
      return;
    }

    if (tableEl) tableEl.hidden = false;
    if (emptyEl) emptyEl.hidden = true;

    const ordered = messages.slice().reverse();
    for (const m of ordered) {
      const tr = document.createElement('tr');

      const tdTime = document.createElement('td');
      const formatted = formatMessageTime(m.timestamp);
      tdTime.textContent = formatted === null || formatted === undefined ? '' : String(formatted);

      const tdStatus = document.createElement('td');
      const stKey = m.status || 'consumed';
      tdStatus.className = `status-${stKey}`;
      const baseLabel = MSG_STATUS_LABELS[stKey] || stKey;
      tdStatus.textContent = stKey === 'error' && m.error
        ? `${baseLabel}: ${m.error}`
        : baseLabel;

      const tdPartOff = document.createElement('td');
      const part = m.partition ?? '';
      const off = m.offset ?? '';
      tdPartOff.textContent = `${part}/${off}`;

      const tdKey = document.createElement('td');
      tdKey.className = 'key';
      const keyStr = m.key === null || m.key === undefined ? 'null' : String(m.key);
      tdKey.textContent = keyStr;
      tdKey.title = keyStr;

      const tdVal = document.createElement('td');
      tdVal.className = 'val';
      const valStr = m.value === null || m.value === undefined ? 'null' : String(m.value);
      tdVal.textContent = valStr;
      tdVal.title = valStr;

      tr.append(tdTime, tdStatus, tdPartOff, tdKey, tdVal);
      tbody.appendChild(tr);
    }
  }

  function renderLogs(lines) {
    const logBox = el('logBox');
    if (!logBox) return;
    const wasAtBottom =
      logBox.scrollHeight - logBox.scrollTop - logBox.clientHeight <= 8;
    const text = Array.isArray(lines) ? lines.join('\n') : '';
    logBox.textContent = text;
    if (wasAtBottom) {
      logBox.scrollTop = logBox.scrollHeight;
    }
  }

  async function pollLogsNow() {
    const logsDetails = el('logsDetails');
    if (!isDetailView() || !selectedJobId || !logsDetails || !logsDetails.open) {
      return;
    }
    if (logsPollEpoch === logsEpoch) return;

    const targetJobId = selectedJobId;
    const myEpoch = logsEpoch;
    logsPollEpoch = myEpoch;

    try {
      const enc = encodeURIComponent(targetJobId);
      const [msgRes, logRes] = await Promise.all([
        apiRequest(`/api/jobs/${enc}/messages`),
        apiRequest(`/api/jobs/${enc}/logs`),
      ]);
      if (myEpoch !== logsEpoch || selectedJobId !== targetJobId || !isDetailView()) {
        return;
      }
      renderMessages(msgRes && msgRes.messages);
      renderLogs(logRes && logRes.logs);
    } catch (_err) {
      // Main status notice handles connectivity errors.
    } finally {
      if (logsPollEpoch === myEpoch) {
        logsPollEpoch = null;
      }
    }
  }

  function renderAllState() {
    renderSummary();
    renderJobsList();
    applyViewState();
    updateClusterButtonsAndLock();
    updateBulkButtons();
  }

  function reconcileSelectionAfterFetch() {
    if (!selectedJobId) {
      setDashboardJob(null);
      return;
    }
    const stillExists = jobs.some((j) => j.id === selectedJobId);
    if (!stillExists) {
      selectedJobId = null;
      clearLogsPanel();
      setDashboardJob(null);
      applyViewState();
      return;
    }
    setDashboardJob(selectedJobId);
  }

  async function fetchJobs(force) {
    if (jobsPollInFlight && !force) return;
    jobsPollInFlight = true;
    const reqEpoch = jobsMutationEpoch;

    try {
      const data = await apiRequest('/api/jobs');
      if (reqEpoch !== jobsMutationEpoch) return;
      setNotice('');
      if (!clusterLoadReady && !clusterLoadInFlight) {
        loadClusters(true).catch(() => {});
      }
      const list = Array.isArray(data && data.jobs) ? data.jobs : [];
      jobs = list;
      reconcileSelectionAfterFetch();
      renderAllState();
    } catch (err) {
      if (reqEpoch !== jobsMutationEpoch) return;
      if (err && err.hasServerError) {
        setNotice(err.message);
      } else {
        setNotice('서버와 연결이 끊겼습니다. 아래는 마지막으로 받은 값입니다.');
      }
    } finally {
      jobsPollInFlight = false;
    }
  }

  function refreshJobsAfterMutation() {
    fetchJobs(true).catch(() => {});
  }

  function bindEvents() {
    el('authBtn')?.addEventListener('click', handleToggleAuthPanel);
    el('resetClustersBtn')?.addEventListener('click', handleResetClusters);
    el('startAllBtn')?.addEventListener('click', handleStartAllClick);
    el('stopAllBtn')?.addEventListener('click', handleStopAllClick);
    el('startAllOkBtn')?.addEventListener('click', handleStartAllConfirmOk);
    el('startAllCancelBtn')?.addEventListener('click', closeStartAllConfirm);
    el('clusterForm')?.addEventListener('submit', (e) => {
      handleSaveClusters(e).catch(() => {});
    });

    for (const id of CLUSTER_INPUT_IDS) {
      const input = el(id);
      if (!input) continue;
      const evt = input.tagName === 'SELECT' || input.type === 'checkbox' ? 'change' : 'input';
      input.addEventListener(evt, () => {
        const msgEl = el('clusterFormMsg');
        if (msgEl) msgEl.textContent = '';
        updateClusterButtonsAndLock();
      });
    }

    el('addForm')?.addEventListener('submit', (e) => {
      handleAddSubmit(e).catch(() => {});
    });
    el('addInput')?.addEventListener('input', () => {
      const addMsg = el('addMsg');
      if (addMsg) addMsg.textContent = '';
      syncAddGroupAuto();
    });
    el('addGroup')?.addEventListener('input', () => {
      const addMsg = el('addMsg');
      if (addMsg) addMsg.textContent = '';
      const groupInput = el('addGroup');
      if (groupInput && groupInput.value === '') {
        addGroupManual = false;
      } else {
        addGroupManual = true;
      }
      syncAddGroupAuto();
    });
    el('addGroup')?.addEventListener('blur', () => {
      const groupInput = el('addGroup');
      if (groupInput && groupInput.value === '') {
        addGroupManual = false;
        syncAddGroupAuto();
      }
    });

    el('backBtn')?.addEventListener('click', () => {
      exitDetailToList(true);
    });

    el('logsDetails')?.addEventListener('toggle', () => {
      const logsDetails = el('logsDetails');
      if (logsDetails && logsDetails.open) {
        pollLogsNow().catch(() => {});
      }
    });

    document.addEventListener('keydown', handleGlobalKeydown);
  }

  function init() {
    document.body.classList.remove('view-detail');
    document.body.classList.add('view-list');
    setDashboardJob(null);
    updateAuthButtonLabel();
    updateClusterButtonsAndLock();
    bindEvents();

    loadClusters(false).catch(() => {});
    fetchJobs(false).catch(() => {});

    setInterval(() => {
      fetchJobs(false).catch(() => {});
    }, 3000);

    setInterval(() => {
      pollLogsNow().catch(() => {});
    }, 3000);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
