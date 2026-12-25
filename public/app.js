const $ = (id) => document.getElementById(id);

function readForm() {
  return {
    source: {
      brokers: $('src-brokers').value,
      topic: $('src-topic').value,
      groupId: $('src-group').value,
      startFrom: $('src-start-from').value,
      ssl: $('src-ssl').checked,
      sasl: {
        mechanism: $('src-sasl-mechanism').value,
        username: $('src-sasl-username').value,
        password: $('src-sasl-password').value,
      },
    },
    target: {
      brokers: $('tgt-brokers').value,
      topic: $('tgt-topic').value,
      ssl: $('tgt-ssl').checked,
      preserveTimestamp: $('tgt-preserve-timestamp').checked,
      preservePartition: $('tgt-preserve-partition').checked,
      sasl: {
        mechanism: $('tgt-sasl-mechanism').value,
        username: $('tgt-sasl-username').value,
        password: $('tgt-sasl-password').value,
      },
    },
  };
}

function fillForm(config) {
  if (!config) return;
  const s = config.source || {};
  const t = config.target || {};
  $('src-brokers').value = (s.brokers || []).join(',');
  $('src-topic').value = s.topic || '';
  $('src-group').value = s.groupId || '';
  $('src-start-from').value = s.startFrom || 'resume';
  $('src-ssl').checked = !!s.ssl;
  $('src-sasl-mechanism').value = (s.sasl && s.sasl.mechanism) || 'none';
  $('src-sasl-username').value = (s.sasl && s.sasl.username) || '';
  $('src-sasl-password').value = '';
  $('src-sasl-password').placeholder = s.sasl && s.sasl.hasPassword ? '저장됨 (변경할 때만 입력)' : '';

  $('tgt-brokers').value = (t.brokers || []).join(',');
  $('tgt-topic').value = t.topic || '';
  $('tgt-ssl').checked = !!t.ssl;
  $('tgt-preserve-timestamp').checked = !!t.preserveTimestamp;
  $('tgt-preserve-partition').checked = !!t.preservePartition;
  $('tgt-sasl-mechanism').value = (t.sasl && t.sasl.mechanism) || 'none';
  $('tgt-sasl-username').value = (t.sasl && t.sasl.username) || '';
  $('tgt-sasl-password').value = '';
  $('tgt-sasl-password').placeholder = t.sasl && t.sasl.hasPassword ? '저장됨 (변경할 때만 입력)' : '';
}

function showMsg(text, isError) {
  const el = $('msg');
  el.textContent = text;
  el.className = 'msg ' + (isError ? 'error' : 'ok');
  setTimeout(() => { el.textContent = ''; }, 4000);
}

async function loadConfig() {
  const res = await fetch('/api/config');
  const config = await res.json();
  fillForm(config);
  const panel = $('configPanel');
  if (panel) {
    const brokers = config && config.source && config.source.brokers;
    panel.open = !(Array.isArray(brokers) && brokers.some((b) => String(b).trim() !== ''));
  }
}

async function saveConfig() {
  const res = await fetch('/api/config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(readForm()),
  });
  const data = await res.json();
  if (!res.ok) {
    showMsg('저장 실패: ' + data.error, true);
  } else {
    showMsg('설정이 저장되었습니다.', false);
    fillForm(data.config);
  }
}

const STATUS_LABELS = {
  stopped: '멈춤',
  starting: '시작 중',
  running: '실행 중',
  stopping: '중지 중',
  error: '오류',
};

let isStarting = false;

async function startBridge() {
  if (isStarting) return;
  isStarting = true;
  $('startBtn').disabled = true;
  $('stopBtn').disabled = false;
  const startPromise = fetch('/api/start', { method: 'POST' });
  refreshStatus();
  try {
    const res = await startPromise;
    const data = await res.json();
    if (!res.ok) showMsg('시작 실패: ' + data.error, true);
    else showMsg('브릿지를 시작했습니다.', false);
  } catch {
    showMsg('시작 실패: 서버에 연결할 수 없습니다.', true);
  } finally {
    isStarting = false;
    refreshStatus();
  }
}

async function stopBridge() {
  try {
    const res = await fetch('/api/stop', { method: 'POST' });
    if (!res.ok) showMsg('중지 실패: 서버 오류가 났습니다.', true);
  } catch {
    showMsg('중지 실패: 서버에 연결할 수 없습니다.', true);
  } finally {
    refreshStatus();
  }
}

let lastShownError = null;

async function refreshStatus() {
  let data;
  try {
    const res = await fetch('/api/status');
    data = await res.json();
  } catch {
    return;
  }
  const status = data.status;
  const badge = $('statusBadge');
  badge.textContent = STATUS_LABELS[status] || status;
  badge.className = 'st-' + status;

  $('startBtn').disabled = isStarting || (status !== 'stopped' && status !== 'error');
  $('stopBtn').disabled = !(isStarting || status === 'starting' || status === 'running' || status === 'error');

  // Only pop the error once per distinct message instead of every poll.
  if (data.lastError && data.lastError !== lastShownError) {
    showMsg('마지막 오류: ' + data.lastError, true);
  }
  lastShownError = data.lastError;
}

function escapeHtml(str) {
  if (str === null || str === undefined) return '<i>null</i>';
  return String(str).replace(/[&<>"']/g, (c) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));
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

async function refreshMessages() {
  let data;
  try {
    const res = await fetch('/api/messages');
    data = await res.json();
  } catch {
    return;
  }
  const body = $('msgTableBody');
  body.innerHTML = data.messages
    .slice()
    .reverse()
    .map((m) => `<tr>
        <td>${escapeHtml(formatMessageTime(m.timestamp))}</td>
        <td class="status-${m.status}">${escapeHtml(m.status)}${m.error ? ': ' + escapeHtml(m.error) : ''}</td>
        <td>${escapeHtml(m.partition)}/${escapeHtml(m.offset)}</td>
        <td class="key" title="${escapeHtml(m.key)}">${escapeHtml(m.key)}</td>
        <td class="val" title="${escapeHtml(m.value)}">${escapeHtml(m.value)}</td>
      </tr>`)
    .join('');
}

async function refreshLogs() {
  let data;
  try {
    const res = await fetch('/api/logs');
    data = await res.json();
  } catch {
    return;
  }
  const box = $('logBox');
  const atBottom = box.scrollTop + box.clientHeight >= box.scrollHeight - 10;
  box.textContent = data.logs.join('\n');
  if (atBottom) box.scrollTop = box.scrollHeight;
}

$('saveBtn').addEventListener('click', saveConfig);
$('startBtn').addEventListener('click', startBridge);
$('stopBtn').addEventListener('click', stopBridge);

loadConfig();
refreshStatus();
refreshLogs();
refreshMessages();
setInterval(refreshStatus, 3000);
setInterval(refreshLogs, 3000);
setInterval(refreshMessages, 3000);
