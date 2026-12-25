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

  const TABS = ['status', 'settings', 'logs'];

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

  function el(id) {
    return document.getElementById(id);
  }

  let jobs = [];
  let jobsLoadedOnce = false;
  let selectedJobId = null;
  let isAddMode = false;
  let prevSelectedJobId = null;
  let activeTab = 'status';
  let dashboardJobId = undefined;

  // Per-job in-flight control action: Map<id, { mode: 'starting' | 'stopping', seq: number }>
  const pendingActions = new Map();
  let actionSeq = 0;
  const rowMap = new Map();

  let jobsPollInFlight = false;
  let jobsMutationEpoch = 0;
  let logsPollEpoch = null;
  let logsEpoch = 0;

  let jobSaveInFlight = false;
  let jobDeleteInFlight = false;
  let clusterSaveInFlight = false;
  let clusterLoadEpoch = 0;
  let clusterLoadReady = false;
  let loadedClusters = { source: null, target: null };

  function formatKafkaError(msg) {
    const str = String(msg ?? '');
    if (str.trim() === 'Connection error:') {
      return 'Kafka에 연결할 수 없습니다. 브로커 주소와 실행 상태를 확인하세요.';
    }
    return str;
  }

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
    return job.status === 'stopped' || job.status === 'error';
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

  function createRowElements(jobId) {
    const tr = document.createElement('tr');
    tr.className = 'job-row';

    const tdName = document.createElement('td');
    const nameBtn = document.createElement('button');
    nameBtn.type = 'button';
    nameBtn.className = 'job-name-btn';
    nameBtn.addEventListener('click', () => {
      selectJob(jobId);
    });
    const topicsDiv = document.createElement('div');
    topicsDiv.className = 'job-topics';
    const errorDiv = document.createElement('div');
    errorDiv.className = 'job-error';
    errorDiv.hidden = true;
    tdName.append(nameBtn, topicsDiv, errorDiv);

    const tdStatus = document.createElement('td');
    const badge = document.createElement('span');
    badge.className = 'badge st-stopped';
    tdStatus.appendChild(badge);

    const tdRate = document.createElement('td');
    tdRate.className = 'num';
    tdRate.dataset.label = '건/초';

    const tdLag = document.createElement('td');
    tdLag.className = 'num';
    tdLag.dataset.label = '밀림';

    const tdActions = document.createElement('td');
    tdActions.className = 'row-actions';
    const actionBtn = document.createElement('button');
    actionBtn.type = 'button';
    const settingsBtn = document.createElement('button');
    settingsBtn.type = 'button';
    settingsBtn.className = 'btn-plain';
    settingsBtn.textContent = '설정';
    settingsBtn.addEventListener('click', () => {
      selectJob(jobId);
      activateTab('settings', false);
    });
    tdActions.append(actionBtn, settingsBtn);

    const entry = {
      id: jobId,
      tr,
      nameBtn,
      topicsDiv,
      errorDiv,
      badge,
      tdRate,
      tdLag,
      actionBtn,
      settingsBtn,
      actionMode: null,
      modeChangedAt: 0,
    };

    actionBtn.addEventListener('click', () => {
      handleRowActionClick(entry);
    });

    tr.append(tdName, tdStatus, tdRate, tdLag, tdActions);
    return entry;
  }

  function updateRowElements(entry, job) {
    const isSelected = !isAddMode && selectedJobId === job.id;
    entry.tr.classList.toggle('selected', isSelected);
    if (isSelected) {
      entry.nameBtn.setAttribute('aria-current', 'true');
    } else {
      entry.nameBtn.removeAttribute('aria-current');
    }

    const displayName = job.name || job.id;
    entry.nameBtn.textContent = displayName;
    entry.topicsDiv.textContent = `${job.sourceTopic || ''} → ${job.targetTopic || ''}`;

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

    entry.tdRate.textContent = formatRate(job.ratePerSec || 0);

    if (job.lag === null || job.lag === undefined) {
      entry.tdLag.textContent = '—';
    } else if (hasConnectionError(job)) {
      entry.tdLag.textContent = `최소 ${formatInt(job.lag)}`;
    } else {
      entry.tdLag.textContent = formatInt(job.lag);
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
      entry.actionBtn.className = 'btn-start';
      entry.actionBtn.textContent = '시작';
      entry.actionBtn.disabled = false;
      entry.actionBtn.setAttribute('aria-label', `${displayName} 시작`);
    } else if (nextMode === 'stop') {
      entry.actionBtn.className = 'btn-stop';
      entry.actionBtn.textContent = '중지';
      entry.actionBtn.disabled = false;
      entry.actionBtn.setAttribute('aria-label', `${displayName} 중지`);
    } else {
      entry.actionBtn.className = 'btn-plain';
      entry.actionBtn.textContent = '중지 중';
      entry.actionBtn.disabled = true;
      entry.actionBtn.setAttribute('aria-label', `${displayName} 중지 중`);
    }
  }

  function renderJobsTable() {
    const tbody = el('jobsBody');
    const emptyEl = el('jobsEmpty');
    const tableEl = el('jobTable');
    if (!tbody) return;

    if (jobs.length === 0) {
      tbody.textContent = '';
      rowMap.clear();
      if (tableEl) tableEl.hidden = true;
      if (emptyEl) {
        emptyEl.textContent = "아직 작업이 없습니다. '작업 추가'를 눌러 만드세요.";
        emptyEl.hidden = false;
      }
      return;
    }

    if (tableEl) tableEl.hidden = false;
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
      const currentChild = tbody.children[idx];
      if (currentChild !== entry.tr) {
        tbody.insertBefore(entry.tr, currentChild || null);
      }
    });

    for (const [id, entry] of rowMap.entries()) {
      if (!seenIds.has(id)) {
        entry.tr.remove();
        rowMap.delete(id);
      }
    }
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

  async function startJobByUser(job) {
    const jobId = job.id;
    const jobName = job.name || job.id;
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
          showMsg(`${jobName}: 시작했습니다.`, false);
        }
      }
    } catch (err) {
      const cur = pendingActions.get(jobId);
      const isLatest = Boolean(cur && cur.seq === mySeq);
      if (isLatest) {
        pendingActions.delete(jobId);
        showMsg(`${jobName}: 시작 실패: ${formatKafkaError(err.message)}`, true);
      }
    } finally {
      jobsMutationEpoch += 1;
      renderAllState();
      refreshJobsAfterMutation();
    }
  }

  async function stopJobByUser(job) {
    const jobId = job.id;
    const jobName = job.name || job.id;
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
        showMsg(`${jobName}: 중지했습니다.`, false);
      }
    } catch (err) {
      const cur = pendingActions.get(jobId);
      const isLatest = Boolean(cur && cur.seq === mySeq);
      if (isLatest) {
        pendingActions.delete(jobId);
        showMsg(`${jobName}: 중지 실패: ${err.message}`, true);
      }
    } finally {
      jobsMutationEpoch += 1;
      renderAllState();
      refreshJobsAfterMutation();
    }
  }

  function getSelectedJob() {
    if (isAddMode || !selectedJobId) return null;
    return jobs.find((j) => j.id === selectedJobId) || null;
  }

  function updateDetailHeader() {
    const section = el('jobDetail');
    const titleEl = el('detailName');
    const topicsEl = el('detailTopics');
    if (!section) return;

    if (isAddMode) {
      section.hidden = false;
      if (titleEl) titleEl.textContent = '새 작업';
      if (topicsEl) topicsEl.textContent = '';
      return;
    }

    const job = getSelectedJob();
    if (!job) {
      section.hidden = true;
      if (titleEl) titleEl.textContent = '';
      if (topicsEl) topicsEl.textContent = '';
      return;
    }

    section.hidden = false;
    if (titleEl) titleEl.textContent = job.name || job.id;
    if (topicsEl) topicsEl.textContent = `${job.sourceTopic || ''} → ${job.targetTopic || ''}`;
  }

  function updateTabsUI() {
    TABS.forEach((tab) => {
      const btn = el(`tab-${tab}`);
      const panel = el(`panel-${tab}`);
      const isSelected = activeTab === tab;
      const isDisabled = isAddMode && tab !== 'settings';
      if (btn) {
        btn.disabled = isDisabled;
        btn.setAttribute('aria-selected', isSelected ? 'true' : 'false');
        btn.tabIndex = isSelected ? 0 : -1;
      }
      if (panel) {
        panel.hidden = !isSelected;
      }
    });
  }

  function activateTab(tab, focusTab) {
    if (!TABS.includes(tab)) return;
    if (isAddMode && tab !== 'settings') return;
    const changed = activeTab !== tab;
    activeTab = tab;
    updateTabsUI();
    if (focusTab) {
      const btn = el(`tab-${tab}`);
      if (btn) btn.focus();
    }
    if (tab === 'logs' && changed && !isAddMode && selectedJobId) {
      pollLogsNow();
    }
  }

  function handleTabKeydown(e) {
    const enabledTabs = isAddMode ? ['settings'] : TABS;
    const idx = enabledTabs.indexOf(activeTab);
    if (idx === -1) return;

    let nextIdx = null;
    if (e.key === 'ArrowRight') {
      nextIdx = (idx + 1) % enabledTabs.length;
    } else if (e.key === 'ArrowLeft') {
      nextIdx = (idx - 1 + enabledTabs.length) % enabledTabs.length;
    } else if (e.key === 'Home') {
      nextIdx = 0;
    } else if (e.key === 'End') {
      nextIdx = enabledTabs.length - 1;
    }

    if (nextIdx !== null) {
      e.preventDefault();
      activateTab(enabledTabs[nextIdx], true);
    }
  }

  function hideDeleteConfirm() {
    const box = el('deleteConfirm');
    if (box) box.hidden = true;
  }

  function clearJobFormMsg() {
    const msg = el('jobFormMsg');
    if (msg) msg.textContent = '';
  }

  function fillJobForm(job) {
    const nameInput = el('job-name');
    const srcInput = el('job-source-topic');
    const tgtInput = el('job-target-topic');
    const grpInput = el('job-group');
    const startFromInput = el('job-start-from');
    const tsInput = el('job-preserve-timestamp');
    const partInput = el('job-preserve-partition');
    const delBtn = el('deleteJobBtn');

    if (!job) {
      if (nameInput) nameInput.value = '';
      if (srcInput) srcInput.value = '';
      if (tgtInput) tgtInput.value = '';
      if (grpInput) grpInput.value = '';
      if (startFromInput) startFromInput.value = 'resume';
      if (tsInput) tsInput.checked = false;
      if (partInput) partInput.checked = false;
      if (delBtn) delBtn.hidden = true;
    } else {
      if (nameInput) nameInput.value = job.name ?? '';
      if (srcInput) srcInput.value = job.sourceTopic ?? '';
      if (tgtInput) tgtInput.value = job.targetTopic ?? '';
      if (grpInput) grpInput.value = job.groupId ?? '';
      if (startFromInput) startFromInput.value = job.startFrom || 'resume';
      if (tsInput) tsInput.checked = Boolean(job.preserveTimestamp);
      if (partInput) partInput.checked = Boolean(job.preservePartition);
      if (delBtn) delBtn.hidden = false;
    }
    clearJobFormMsg();
    hideDeleteConfirm();
    updateJobFormLockState();
  }

  function updateJobFormLockState() {
    const fields = el('jobFields');
    const note = el('jobLockNote');
    const delBtn = el('deleteJobBtn');
    if (!fields) return;

    if (isAddMode) {
      fields.disabled = jobSaveInFlight;
      if (note) {
        note.textContent = '';
        note.hidden = true;
      }
      if (delBtn) delBtn.hidden = true;
      return;
    }

    const job = getSelectedJob();
    const editable = isJobEditable(job);
    fields.disabled = !editable || jobSaveInFlight || jobDeleteInFlight;
    if (note) {
      if (job && !editable) {
        note.textContent = '실행 중에는 바꿀 수 없습니다. 먼저 중지하세요.';
        note.hidden = false;
      } else {
        note.textContent = '';
        note.hidden = true;
      }
    }
    if (delBtn) delBtn.hidden = false;
    if (job && !editable) {
      hideDeleteConfirm();
    }
  }

  function updateClusterLockState() {
    const fields = el('clusterFields');
    const note = el('clusterLockNote');
    if (!fields) return;
    const locked = hasAnyRunningJob();
    fields.disabled = locked || clusterSaveInFlight || !clusterLoadReady;
    if (note) {
      if (locked) {
        note.textContent = '실행 중인 작업을 모두 중지해야 바꿀 수 있습니다.';
        note.hidden = false;
      } else {
        note.textContent = '';
        note.hidden = true;
      }
    }
  }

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

  function selectJob(jobId, options) {
    const opts = options || {};
    const target = jobs.find((j) => j.id === jobId) || null;
    if (!target) {
      isAddMode = false;
      selectedJobId = null;
      hideDeleteConfirm();
      clearLogsPanel();
      setDashboardJob(null);
      renderAllState();
      return;
    }

    const wasAddMode = isAddMode;
    const prevId = selectedJobId;
    isAddMode = false;
    selectedJobId = target.id;

    const selectionChanged = wasAddMode || prevId !== target.id;
    if (selectionChanged || opts.refillForm) {
      fillJobForm(target);
    }
    if (selectionChanged) {
      clearLogsPanel();
      setDashboardJob(target.id);
      if (activeTab === 'logs') {
        pollLogsNow();
      }
    }
    if (opts.keepTab) {
      activeTab = opts.keepTab;
    }
    renderAllState();
  }

  function enterAddJobMode() {
    if (!isAddMode) {
      prevSelectedJobId = selectedJobId;
    }
    isAddMode = true;
    selectedJobId = null;
    activeTab = 'settings';
    clearLogsPanel();
    setDashboardJob(null);
    fillJobForm(null);
    renderAllState();
    const nameInput = el('job-name');
    if (nameInput) nameInput.focus();
  }

  function handleCancelJobForm() {
    if (isAddMode) {
      isAddMode = false;
      const fallback =
        (prevSelectedJobId && jobs.find((j) => j.id === prevSelectedJobId)) ||
        jobs[0] ||
        null;
      prevSelectedJobId = null;
      if (fallback) {
        activeTab = 'status';
        selectJob(fallback.id, { refillForm: true });
      } else {
        selectedJobId = null;
        setDashboardJob(null);
        clearLogsPanel();
        renderAllState();
      }
      return;
    }
    const job = getSelectedJob();
    if (job) {
      fillJobForm(job);
    }
  }

  function readJobFormPayload() {
    return {
      name: (el('job-name')?.value || '').trim(),
      sourceTopic: (el('job-source-topic')?.value || '').trim(),
      targetTopic: (el('job-target-topic')?.value || '').trim(),
      groupId: (el('job-group')?.value || '').trim(),
      startFrom: el('job-start-from')?.value || 'resume',
      preserveTimestamp: Boolean(el('job-preserve-timestamp')?.checked),
      preservePartition: Boolean(el('job-preserve-partition')?.checked),
    };
  }

  async function handleSaveJobForm(e) {
    e.preventDefault();
    if (jobSaveInFlight || jobDeleteInFlight) return;

    clearJobFormMsg();
    const payload = readJobFormPayload();
    const formMsg = el('jobFormMsg');
    const wasAdd = isAddMode;
    const targetJob = wasAdd ? null : getSelectedJob();
    if (!wasAdd && !targetJob) return;
    const targetJobId = targetJob ? targetJob.id : null;
    const targetJobName = targetJob
      ? (payload.name || targetJob.name || targetJob.id)
      : (payload.name || '새 작업');

    jobSaveInFlight = true;
    updateJobFormLockState();

    try {
      if (wasAdd) {
        jobsMutationEpoch += 1;
        const data = await apiRequest('/api/jobs', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        const created = data && data.job;
        jobsMutationEpoch += 1;
        if (created && created.id) {
          const existingIdx = jobs.findIndex((j) => j.id === created.id);
          if (existingIdx >= 0) {
            jobs[existingIdx] = created;
          } else {
            jobs.push(created);
          }
        }
        if (isAddMode) {
          if (created && created.id) {
            prevSelectedJobId = null;
            isAddMode = false;
            selectedJobId = null;
            activeTab = 'settings';
            selectJob(created.id, { refillForm: true, keepTab: 'settings' });
          }
          showMsg('추가했습니다. 전달하려면 시작을 누르세요.', false);
        } else {
          renderAllState();
          const createdName = (created && (created.name || created.id)) || targetJobName;
          showMsg(`${createdName}: 추가했습니다. 전달하려면 시작을 누르세요.`, false);
        }
        refreshJobsAfterMutation();
      } else {
        jobsMutationEpoch += 1;
        const data = await apiRequest(`/api/jobs/${encodeURIComponent(targetJobId)}`, {
          method: 'PUT',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        const updated = data && data.job;
        jobsMutationEpoch += 1;
        if (updated && updated.id) {
          const idx = jobs.findIndex((j) => j.id === updated.id);
          if (idx >= 0) jobs[idx] = updated;
        }
        const stillOnSameJob = !isAddMode && selectedJobId === targetJobId;
        if (stillOnSameJob) {
          if (updated && updated.id) {
            fillJobForm(updated);
          }
          renderAllState();
          showMsg('저장했습니다.', false);
        } else {
          renderAllState();
          const savedName = (updated && (updated.name || updated.id)) || targetJobName;
          showMsg(`${savedName}: 저장했습니다.`, false);
        }
        refreshJobsAfterMutation();
      }
    } catch (err) {
      if (wasAdd) {
        if (isAddMode && formMsg) {
          formMsg.textContent = err.message;
        } else {
          showMsg(`${targetJobName}: 추가 실패: ${err.message}`, true);
        }
      } else {
        const stillOnSameJob = !isAddMode && selectedJobId === targetJobId;
        if (stillOnSameJob && formMsg) {
          formMsg.textContent = err.message;
        } else {
          showMsg(`${targetJobName}: 저장 실패: ${err.message}`, true);
        }
      }
    } finally {
      jobSaveInFlight = false;
      updateJobFormLockState();
    }
  }

  function handleOpenDeleteConfirm() {
    if (isAddMode) return;
    const job = getSelectedJob();
    if (!job || !isJobEditable(job)) return;
    const box = el('deleteConfirm');
    const textEl = el('deleteConfirmText');
    const displayName = job.name || job.id;
    if (textEl) {
      textEl.textContent = `'${displayName}' 작업을 삭제할까요? Kafka의 메시지는 지워지지 않습니다.`;
    }
    if (box) box.hidden = false;
  }

  async function handleConfirmDelete() {
    if (jobDeleteInFlight || jobSaveInFlight || isAddMode) return;
    const job = getSelectedJob();
    if (!job) return;
    const targetJobId = job.id;
    const targetJobName = job.name || job.id;

    const formMsg = el('jobFormMsg');
    clearJobFormMsg();
    jobDeleteInFlight = true;
    updateJobFormLockState();

    try {
      jobsMutationEpoch += 1;
      await apiRequest(`/api/jobs/${encodeURIComponent(targetJobId)}`, {
        method: 'DELETE',
      });
      jobsMutationEpoch += 1;
      pendingActions.delete(targetJobId);
      jobs = jobs.filter((j) => j.id !== targetJobId);
      const stillOnDeletedJob = !isAddMode && selectedJobId === targetJobId;
      if (stillOnDeletedJob) {
        hideDeleteConfirm();
        if (jobs.length > 0) {
          selectJob(jobs[0].id, { refillForm: true });
        } else {
          selectedJobId = null;
          clearLogsPanel();
          setDashboardJob(null);
          renderAllState();
        }
        showMsg('삭제했습니다.', false);
      } else {
        if (prevSelectedJobId === targetJobId) {
          prevSelectedJobId = null;
        }
        renderAllState();
        showMsg(`${targetJobName}: 삭제했습니다.`, false);
      }
      refreshJobsAfterMutation();
    } catch (err) {
      const stillOnSameJob = !isAddMode && selectedJobId === targetJobId;
      if (stillOnSameJob && formMsg) {
        formMsg.textContent = err.message;
      } else {
        showMsg(`${targetJobName}: 삭제 실패: ${err.message}`, true);
      }
    } finally {
      jobDeleteInFlight = false;
      updateJobFormLockState();
    }
  }

  function renderAllState() {
    renderJobsTable();
    updateDetailHeader();
    updateTabsUI();
    updateJobFormLockState();
    updateClusterLockState();
  }

  function reconcileSelectionAfterFetch(firstLoad) {
    if (isAddMode) {
      setDashboardJob(null);
      return;
    }

    if (jobs.length === 0) {
      selectedJobId = null;
      hideDeleteConfirm();
      clearLogsPanel();
      setDashboardJob(null);
      return;
    }

    if (firstLoad && !selectedJobId) {
      selectJob(jobs[0].id, { refillForm: true });
      return;
    }

    const stillExists = selectedJobId && jobs.some((j) => j.id === selectedJobId);
    if (!stillExists) {
      selectJob(jobs[0].id, { refillForm: true });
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
      // Discard stale response if a mutation began after this fetch started.
      if (reqEpoch !== jobsMutationEpoch) return;
      setNotice('');
      const list = Array.isArray(data && data.jobs) ? data.jobs : [];
      const isFirst = !jobsLoadedOnce;
      jobsLoadedOnce = true;
      jobs = list;
      reconcileSelectionAfterFetch(isFirst);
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

  // Cluster panel
  function setClusterPanelOpen(open) {
    const panel = el('clusterPanel');
    const btn = el('clustersBtn');
    if (!panel) return;
    panel.hidden = !open;
    if (btn) {
      btn.setAttribute('aria-expanded', open ? 'true' : 'false');
    }
  }

  function fillClusterSide(prefix, cluster) {
    const brokersEl = el(`${prefix}-brokers`);
    const sslEl = el(`${prefix}-ssl`);
    const mechEl = el(`${prefix}-sasl-mechanism`);
    const userEl = el(`${prefix}-sasl-username`);
    const passEl = el(`${prefix}-sasl-password`);

    const brokers = cluster && Array.isArray(cluster.brokers)
      ? cluster.brokers.join(', ')
      : (cluster && typeof cluster.brokers === 'string' ? cluster.brokers : '');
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
      passEl.placeholder = hasPassword ? '저장됨 (변경할 때만 입력)' : '';
    }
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

  async function loadClusters(autoOpenIfMissing) {
    const myEpoch = ++clusterLoadEpoch;
    clusterLoadReady = false;
    updateClusterLockState();
    const msgEl = el('clusterFormMsg');
    if (msgEl) msgEl.textContent = '';

    try {
      const data = await apiRequest('/api/clusters');
      if (myEpoch !== clusterLoadEpoch) return;
      const source = (data && data.source) || null;
      const target = (data && data.target) || null;
      loadedClusters = { source, target };
      fillClusterSide('src', source);
      fillClusterSide('tgt', target);
      clusterLoadReady = true;
      updateClusterLockState();
      if (autoOpenIfMissing && (!source || !target)) {
        setClusterPanelOpen(true);
      }
    } catch (err) {
      if (myEpoch !== clusterLoadEpoch) return;
      clusterLoadReady = false;
      updateClusterLockState();
      if (msgEl) msgEl.textContent = err.message;
    }
  }

  function handleToggleClusterPanel() {
    const panel = el('clusterPanel');
    if (!panel) return;
    const willOpen = panel.hidden;
    if (willOpen) {
      setClusterPanelOpen(true);
      loadClusters(false);
    } else {
      setClusterPanelOpen(false);
    }
  }

  async function handleSaveClusters(e) {
    e.preventDefault();
    if (clusterSaveInFlight || !clusterLoadReady) return;
    const msgEl = el('clusterFormMsg');
    if (msgEl) msgEl.textContent = '';

    const payload = {
      source: readClusterSide('src', loadedClusters.source),
      target: readClusterSide('tgt', loadedClusters.target),
    };

    clusterSaveInFlight = true;
    updateClusterLockState();

    try {
      const data = await apiRequest('/api/clusters', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      });
      const source = (data && data.source) || null;
      const target = (data && data.target) || null;
      if (source || target) {
        clusterLoadEpoch += 1;
        loadedClusters = { source, target };
        fillClusterSide('src', source);
        fillClusterSide('tgt', target);
        clusterLoadReady = true;
      } else {
        await loadClusters(false);
      }
      showMsg('연결 설정을 저장했습니다.', false);
    } catch (err) {
      if (msgEl) msgEl.textContent = err.message;
    } finally {
      clusterSaveInFlight = false;
      updateClusterLockState();
    }
  }

  // Logs & messages panel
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

    // Show newest first.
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
    if (activeTab !== 'logs' || isAddMode || !selectedJobId) return;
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
      if (myEpoch !== logsEpoch || selectedJobId !== targetJobId || isAddMode) {
        return;
      }
      renderMessages(msgRes && msgRes.messages);
      renderLogs(logRes && logRes.logs);
    } catch (_err) {
      // Ignore transient log polling failures; main status notice handles connectivity.
    } finally {
      if (logsPollEpoch === myEpoch) {
        logsPollEpoch = null;
      }
    }
  }

  function bindEvents() {
    el('clustersBtn')?.addEventListener('click', handleToggleClusterPanel);
    el('closeClustersBtn')?.addEventListener('click', () => setClusterPanelOpen(false));
    el('clusterForm')?.addEventListener('submit', (e) => {
      handleSaveClusters(e).catch(() => {});
    });

    el('addJobBtn')?.addEventListener('click', enterAddJobMode);

    TABS.forEach((tab) => {
      const btn = el(`tab-${tab}`);
      if (!btn) return;
      btn.addEventListener('click', () => activateTab(tab, false));
      btn.addEventListener('keydown', handleTabKeydown);
    });

    el('jobForm')?.addEventListener('submit', (e) => {
      handleSaveJobForm(e).catch(() => {});
    });
    el('cancelJobBtn')?.addEventListener('click', handleCancelJobForm);
    el('deleteJobBtn')?.addEventListener('click', handleOpenDeleteConfirm);
    el('confirmDeleteBtn')?.addEventListener('click', () => {
      handleConfirmDelete().catch(() => {});
    });
    el('cancelDeleteBtn')?.addEventListener('click', hideDeleteConfirm);
  }

  function init() {
    bindEvents();
    updateTabsUI();
    loadClusters(true).catch(() => {});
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
