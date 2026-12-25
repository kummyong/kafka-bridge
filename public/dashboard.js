const $ = (id) => document.getElementById(id);
const POLL_MS = 5000;
const MAX_EVENTS = 30;
const STATUS_LABELS = {
  stopped: '중지됨', starting: '시작 중', running: '실행 중', stopping: '중지 중', error: '오류로 멈춤',
};

const full = new Intl.NumberFormat('ko-KR', { maximumFractionDigits: 1 });
const compact = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
const fmt = (n) => (n === null || n === undefined ? '–' : full.format(n));
const clock = (t, seconds = true) =>
  new Date(t).toLocaleTimeString('ko-KR', {
    hour12: false, hour: '2-digit', minute: '2-digit', ...(seconds && { second: '2-digit' }),
  });

let minutes = 15;
let data = null;

// Kafka errors, topics and log lines are untrusted text: only ever insert them via textContent.
function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function svg(tag, attrs, text) {
  const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
  Object.entries(attrs).forEach(([k, v]) => node.setAttribute(k, v));
  if (text !== undefined) node.textContent = text;
  return node;
}

function row(cells) {
  const tr = el('tr');
  cells.forEach((c) => tr.append(el('td', c)));
  return tr;
}

// Smallest "round" step (1/2/5 x 10^n, whole numbers only) giving at most 4 intervals.
function niceStep(max) {
  const raw = max / 4;
  const pow = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].find((m) => m * pow >= raw) * pow;
  return Math.max(1, step);
}

const PAD = { top: 10, right: 12, bottom: 22, left: 48 };

class Chart {
  constructor(id, { field, unit, type, name }) {
    Object.assign(this, { root: $(id), field, unit, type, name, hover: null });
    this.svg = svg('svg', { tabindex: 0, role: 'img' });
    this.tip = el('div', undefined, 'tip');
    this.empty = el('div', undefined, 'empty');
    this.tip.hidden = true;
    this.root.append(this.svg, this.empty, this.tip);
    this.svg.addEventListener('pointermove', (e) => {
      const px = e.clientX - this.svg.getBoundingClientRect().left;
      this.setHover(this.nearest(this.timeAt(px)));
    });
    this.svg.addEventListener('pointerleave', () => this.setHover(null));
    this.svg.addEventListener('blur', () => this.setHover(null));
    this.svg.addEventListener('focus', () => {
      if (this.points.length && this.hover === null) this.setHover(this.points[this.points.length - 1].t);
    });
    this.svg.addEventListener('keydown', (e) => {
      const step = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
      if (!step || !this.points.length) return;
      e.preventDefault();
      const i = this.points.findIndex((p) => p.t === this.hover);
      const next = i < 0 ? this.points.length - 1 : i + step;
      this.setHover(this.points[Math.min(this.points.length - 1, Math.max(0, next))].t);
    });
    this.points = [];
    new ResizeObserver(() => this.render()).observe(this.root);
  }

  timeAt(px) {
    return this.from + ((px - PAD.left) / this.plotWidth) * (this.to - this.from);
  }

  nearest(t) {
    let best = null;
    this.points.forEach((p) => {
      if (best === null || Math.abs(p.t - t) < Math.abs(best - t)) best = p.t;
    });
    return best;
  }

  setHover(t) {
    this.hover = t;
    this.renderHover();
  }

  render() {
    if (!data) return;
    const { width, height } = this.root.getBoundingClientRect();
    if (!width) return;
    this.to = data.now;
    this.from = data.now - minutes * 60000;
    this.plotWidth = width - PAD.left - PAD.right;
    this.bottom = height - PAD.bottom;
    this.points = data.samples.filter((s) => s[this.field] !== null);
    const max = this.points.reduce((m, p) => Math.max(m, p[this.field]), 0);
    const step = niceStep(Math.max(max, 4));
    const top = Math.ceil(Math.max(max, 4) / step) * step;
    this.x = (t) => PAD.left + ((t - this.from) / (this.to - this.from)) * this.plotWidth;
    this.y = (v) => this.bottom - (v / top) * (this.bottom - PAD.top);

    this.svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
    const last = this.points[this.points.length - 1];
    this.svg.setAttribute('aria-label', `${this.name}, 최근 ${minutes}분. ` +
      (last ? `마지막 값 ${fmt(last[this.field])}${this.unit}, 최대 ${fmt(max)}${this.unit}.` : '데이터 없음.'));
    this.svg.replaceChildren();
    this.empty.textContent = last ? '' : '이 기간에 수집된 데이터가 없습니다';

    for (let v = 0; v <= top; v += step) {
      const y = this.y(v);
      this.svg.append(
        svg('line', { x1: PAD.left, x2: width - PAD.right, y1: y, y2: y, stroke: v ? 'var(--grid)' : 'var(--axis)' }),
        svg('text', { x: PAD.left - 8, y: y + 4, 'text-anchor': 'end' }, top >= 10000 ? compact.format(v) : full.format(v))
      );
    }
    // Ticks sit on whole minutes so they slide left with the data instead of being relabelled.
    const tick = { 5: 1, 15: 3, 60: 15 }[minutes] * 60000;
    for (let t = Math.ceil(this.from / tick) * tick; t <= this.to; t += tick) {
      const x = this.x(t);
      if (x < PAD.left + 14 || x > width - PAD.right - 14) continue;
      this.svg.append(svg('text', { x, y: height - 6, 'text-anchor': 'middle' }, clock(t, false)));
    }
    if (this.type === 'bar') this.drawBars();
    else this.drawLine();
    this.hoverLayer = svg('g', {});
    this.svg.append(this.hoverLayer, svg('rect', { width, height, fill: 'transparent' }));
    if (this.hover !== null && !this.points.some((p) => p.t === this.hover)) this.hover = null;
    this.renderHover();
  }

  drawLine() {
    // Split wherever samples are missing, so time spent stopped shows as a gap.
    const runs = [];
    this.points.forEach((p, i) => {
      const prev = this.points[i - 1];
      if (!prev || p.t - prev.t > data.intervalMs * 2.5) runs.push([]);
      runs[runs.length - 1].push(p);
    });
    runs.forEach((run) => {
      const pts = run.map((p) => `${this.x(p.t).toFixed(1)},${this.y(p[this.field]).toFixed(1)}`);
      if (run.length === 1) {
        const [cx, cy] = pts[0].split(',');
        this.svg.append(svg('circle', { cx, cy, r: 4, fill: 'var(--series)' }));
        return;
      }
      const x0 = this.x(run[0].t);
      const x1 = this.x(run[run.length - 1].t);
      this.svg.append(
        svg('path', { d: `M${x0},${this.bottom}L${pts.join('L')}L${x1},${this.bottom}Z`, fill: 'var(--series)', 'fill-opacity': 0.1 }),
        svg('path', { d: `M${pts.join('L')}`, fill: 'none', stroke: 'var(--series)', 'stroke-width': 2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round' })
      );
    });
  }

  drawBars() {
    const slot = (data.intervalMs / (this.to - this.from)) * this.plotWidth;
    const w = Math.min(24, Math.max(2, slot - 2));
    this.points.filter((p) => p[this.field] > 0).forEach((p) => {
      const h = Math.max(2, this.bottom - this.y(p[this.field]));
      const r = Math.min(4, w / 2, h);
      const x = Math.max(PAD.left, this.x(p.t) - w / 2);
      this.svg.append(svg('path', {
        d: `M${x},${this.bottom}v${-(h - r)}q0,${-r} ${r},${-r}h${w - 2 * r}q${r},0 ${r},${r}v${h - r}Z`,
        fill: 'var(--critical)',
      }));
    });
  }

  renderHover() {
    if (!this.hoverLayer) return;
    this.hoverLayer.replaceChildren();
    const p = this.points.find((s) => s.t === this.hover);
    this.tip.hidden = !p;
    if (!p) return;
    const x = this.x(p.t);
    this.hoverLayer.append(svg('line', { x1: x, x2: x, y1: PAD.top, y2: this.bottom, stroke: 'var(--axis)' }));
    if (this.type !== 'bar') {
      this.hoverLayer.append(svg('circle', { cx: x, cy: this.y(p[this.field]), r: 5, fill: 'var(--series)', stroke: '#fff', 'stroke-width': 2 }));
    }
    this.tip.replaceChildren(el('strong', fmt(p[this.field]) + this.unit), clock(p.t));
    const tipWidth = this.tip.offsetWidth;
    const right = x + 12 + tipWidth <= this.root.clientWidth;
    this.tip.style.left = `${right ? x + 12 : Math.max(0, x - 12 - tipWidth)}px`;
  }
}

const charts = [
  new Chart('c-rate', { field: 'rate', unit: '건/초', type: 'line', name: '처리량' }),
  new Chart('c-lag', { field: 'lag', unit: '건', type: 'line', name: '남은 메시지' }),
  new Chart('c-errors', { field: 'errors', unit: '건', type: 'bar', name: '전송 실패' }),
];

function uptime(startedAt, now) {
  const total = Math.max(0, Math.floor((now - Date.parse(startedAt)) / 60000));
  const d = Math.floor(total / 1440);
  const h = Math.floor((total % 1440) / 60);
  const m = total % 60;
  if (d) return `${d}일 ${h}시간`;
  if (h) return `${h}시간 ${m}분`;
  return m ? `${m}분` : '1분 미만';
}

function setNotice(id, text) {
  $(id).hidden = !text;
  $(id).textContent = text || '';
}

function renderSummary() {
  const { status, stats, lag, lagError, lastError, route, samples, now } = data;
  const running = status === 'running';
  $('statusBadge').textContent = STATUS_LABELS[status] || status;
  $('statusBadge').className = `st-${status}`;
  $('route').textContent = route ? `${route.source} → ${route.target} (그룹 ${route.groupId})` : '아직 시작한 적이 없습니다';
  setNotice('lastError', lastError && `마지막 오류: ${lastError}`);

  const latest = samples[samples.length - 1];
  $('t-rate').textContent = running && latest ? fmt(latest.rate) : '–';
  $('t-lag').textContent = lag ? fmt(lag.total) : '–';
  $('t-produced').textContent = route ? fmt(stats.produced) : '–';
  $('t-errors').textContent = route ? fmt(stats.errors) : '–';
  $('t-uptime').textContent = running && stats.startedAt ? uptime(stats.startedAt, now) : '–';

  if (lag) $('partNote').textContent = `${clock(lag.at)} 기준`;
  else if (lagError) $('partNote').textContent = `lag 조회 실패: ${lagError}`;
  else $('partNote').textContent = running ? 'lag을 조회하는 중입니다' : '브릿지가 실행 중일 때 표시됩니다';
  $('partBody').replaceChildren(
    ...(lag ? lag.partitions : []).map((p) => row([p.partition, p.committed ?? '–', p.end, fmt(p.lag)]))
  );
}

function renderTable() {
  if (!data || !$('tableView').open) return;
  $('sampleBody').replaceChildren(
    ...data.samples.slice().reverse().map((s) => row([clock(s.t), fmt(s.rate), fmt(s.lag), fmt(s.errors)]))
  );
}

function renderEvents(logs) {
  const items = logs.slice(-MAX_EVENTS).reverse().map((line) => {
    const match = /^\[([^\]]+)\] ([\s\S]*)$/.exec(line);
    const li = el('li');
    if (match) li.append(el('time', clock(match[1])));
    const text = match ? match[2] : line;
    li.append(el('span', text, /^ERROR|crashed/.test(text) ? 'err' : undefined));
    return li;
  });
  $('events').replaceChildren(...(items.length ? items : [el('li', '아직 이벤트가 없습니다')]));
}

async function getJson(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return res.json();
}

let latestRequest = 0;

async function refresh() {
  latestRequest += 1;
  const request = latestRequest;
  try {
    const [metrics, { logs }] = await Promise.all([getJson(`/api/metrics?minutes=${minutes}`), getJson('/api/logs')]);
    if (request !== latestRequest) return; // the range changed while this was loading
    data = metrics;
    setNotice('offline', null);
    $('content').classList.remove('stale');
    renderSummary();
    renderEvents(logs);
    renderTable();
    charts.forEach((chart) => chart.render());
  } catch (err) {
    if (request !== latestRequest) return;
    setNotice('offline', `브릿지 서버에서 데이터를 가져오지 못했습니다 (${err.message}). 계속 재시도합니다.`);
    $('content').classList.add('stale');
  }
}

const rangeButtons = [...document.querySelectorAll('.ranges button')];

function setRange(value) {
  minutes = value;
  rangeButtons.forEach((b) => b.setAttribute('aria-pressed', String(Number(b.dataset.minutes) === value)));
  refresh();
}

rangeButtons.forEach((b) => b.addEventListener('click', () => setRange(Number(b.dataset.minutes))));
$('tableView').addEventListener('toggle', renderTable);

setRange(minutes);
setInterval(refresh, POLL_MS);
