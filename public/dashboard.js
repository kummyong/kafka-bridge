(() => {
  'use strict';

  const SVG_NS = 'http://www.w3.org/2000/svg';
  const POLL_MS = 3000;
  const THREE_MIN_MS = 3 * 60 * 1000;
  const CHART_HEIGHT = 180;

  const byId = (id) => document.getElementById(id);

  const els = {
    idleNote: byId('idleNote'),
    liveArea: byId('liveArea'),
    rate: byId('m-rate'),
    total: byId('m-total'),
    lag: byId('m-lag'),
    lagNote: byId('m-lag-note'),
    errors: byId('m-errors'),
    connSource: byId('conn-source'),
    connTarget: byId('conn-target'),
    lastForwarded: byId('m-last-forwarded'),
    lastError: byId('m-last-error'),
    partitionBody: byId('partitionBody'),
    partitionEmpty: byId('partitionEmpty'),
    historyBody: byId('historyBody'),
    chartRate: byId('chart-rate'),
    chartLag: byId('chart-lag'),
  };

  const historyDetails = els.historyBody ? els.historyBody.closest('details') : null;

  let currentJobId = null;
  let jobGeneration = 0;
  let inFlightJobId = null;
  let lastData = null;
  let pollTimer = null;

  const charts = {
    rate: null,
    lag: null,
  };

  function svgEl(tag, attrs) {
    const node = document.createElementNS(SVG_NS, tag);
    if (attrs) {
      for (const [k, v] of Object.entries(attrs)) {
        node.setAttribute(k, String(v));
      }
    }
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function pad2(n) {
    return String(n).padStart(2, '0');
  }

  function isSameLocalDay(a, b) {
    return (
      a.getFullYear() === b.getFullYear() &&
      a.getMonth() === b.getMonth() &&
      a.getDate() === b.getDate()
    );
  }

  function formatTime(iso) {
    if (!iso) return '—';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '—';
    const hms = `${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`;
    if (isSameLocalDay(d, new Date())) return hms;
    return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${hms}`;
  }

  function formatAxisTime(iso, showSeconds) {
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return '';
    const hm = `${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
    return showSeconds ? `${hm}:${pad2(d.getSeconds())}` : hm;
  }

  function formatInt(value) {
    const n = Number(value);
    if (!Number.isFinite(n)) return '—';
    return Math.round(n).toLocaleString('ko-KR');
  }

  function formatRate(value) {
    const n = Number(value);
    if (!Number.isFinite(n)) return '—';
    if (Number.isInteger(n)) return n.toLocaleString('ko-KR');
    return n.toLocaleString('ko-KR', { maximumFractionDigits: 2 });
  }

  function formatValue(value, isRate) {
    if (value === null || value === undefined || !Number.isFinite(value)) return '—';
    return isRate ? formatRate(value) : formatInt(value);
  }

  function formatCompactTick(value) {
    const abs = Math.abs(value);
    if (abs >= 100000000) {
      const scaled = (value / 100000000).toFixed(1).replace(/\.0$/, '');
      return `${Number(scaled).toLocaleString('ko-KR')}억`;
    }
    if (abs >= 10000) {
      const scaled = (value / 10000).toFixed(1).replace(/\.0$/, '');
      return `${Number(scaled).toLocaleString('ko-KR')}만`;
    }
    if (Number.isInteger(value)) return value.toLocaleString('ko-KR');
    return value.toLocaleString('ko-KR', { maximumFractionDigits: 2 });
  }

  function computeNiceTicks(maxVal) {
    if (!Number.isFinite(maxVal) || maxVal <= 0) {
      return { max: 1, ticks: [0, 0.5, 1] };
    }
    const roughStep = maxVal / 4;
    const magnitude = Math.pow(10, Math.floor(Math.log10(roughStep)));
    const multipliers = [1, 2, 5, 10];
    let step = magnitude * 10;
    for (const m of multipliers) {
      const candidate = m * magnitude;
      if (Math.ceil(maxVal / candidate) <= 4) {
        step = candidate;
        break;
      }
    }
    const count = Math.max(2, Math.ceil(maxVal / step));
    const ticks = [];
    for (let i = 0; i <= count; i++) {
      ticks.push(Number((i * step).toPrecision(12)));
    }
    return { max: ticks[ticks.length - 1], ticks };
  }

  function updateConnection(el, state) {
    if (!el) return;
    const map = {
      connected: { cls: 'conn conn-connected', label: '연결됨' },
      error: { cls: 'conn conn-error', label: '오류' },
      disconnected: { cls: 'conn conn-disconnected', label: '연결 안 됨' },
    };
    const info = map[state] || map.disconnected;
    el.className = info.cls;
    el.textContent = info.label;
  }

  function formatKafkaError(msg) {
    const str = String(msg ?? '');
    if (str.trim() === 'Connection error:') {
      return 'Kafka에 연결할 수 없습니다. 브로커 주소와 실행 상태를 확인하세요.';
    }
    return str;
  }

  function updateCards(data) {
    const stats = data.stats || {};
    const conns = data.connections || {};
    const hasConnError = conns.source === 'error' || conns.target === 'error';

    if (els.rate) els.rate.textContent = formatRate(data.ratePerSec);
    if (els.total) els.total.textContent = formatInt(stats.produced ?? 0);
    if (els.errors) els.errors.textContent = formatInt(stats.errors ?? 0);

    if (els.lag) {
      if (data.lag === null || data.lag === undefined || !Number.isFinite(Number(data.lag))) {
        els.lag.textContent = '—';
        if (els.lagNote) {
          els.lagNote.textContent =
            data.status === 'running'
              ? '아직 받은 메시지가 없습니다'
              : '멈춘 동안에는 알 수 없습니다';
        }
      } else if (hasConnError) {
        els.lag.textContent = `최소 ${formatInt(data.lag)}`;
        if (els.lagNote) {
          els.lagNote.textContent = '장애 중이라 실제로는 더 많을 수 있습니다';
        }
      } else {
        els.lag.textContent = formatInt(data.lag);
        if (els.lagNote) {
          els.lagNote.textContent = '';
        }
      }
    }

    updateConnection(els.connSource, conns.source);
    updateConnection(els.connTarget, conns.target);

    if (els.lastForwarded) {
      els.lastForwarded.textContent = formatTime(data.lastForwardedAt);
    }
    if (els.lastError) {
      els.lastError.textContent = data.lastError ? formatKafkaError(data.lastError) : '없음';
    }
  }

  function renderPartitions(partitions) {
    if (!els.partitionBody) return;
    clearNode(els.partitionBody);
    const list = Array.isArray(partitions) ? partitions : [];
    if (list.length === 0) {
      if (els.partitionEmpty) els.partitionEmpty.hidden = false;
      return;
    }
    if (els.partitionEmpty) els.partitionEmpty.hidden = true;

    const frag = document.createDocumentFragment();
    for (const row of list) {
      const tr = document.createElement('tr');

      const tdPart = document.createElement('td');
      tdPart.textContent = row.partition === null || row.partition === undefined ? '—' : String(row.partition);
      tr.appendChild(tdPart);

      // Keep Kafka offsets as exact strings without converting to Number.
      const tdLast = document.createElement('td');
      tdLast.textContent = row.lastOffset === null || row.lastOffset === undefined ? '—' : String(row.lastOffset);
      tr.appendChild(tdLast);

      const tdHwm = document.createElement('td');
      tdHwm.textContent = row.highWatermark === null || row.highWatermark === undefined ? '—' : String(row.highWatermark);
      tr.appendChild(tdHwm);

      const tdLag = document.createElement('td');
      tdLag.textContent = row.lag === null || row.lag === undefined ? '—' : formatInt(row.lag);
      tr.appendChild(tdLag);

      const tdTime = document.createElement('td');
      tdTime.textContent = formatTime(row.lastForwardedAt);
      tr.appendChild(tdTime);

      frag.appendChild(tr);
    }
    els.partitionBody.appendChild(frag);
  }

  function renderHistoryTable(data) {
    if (!els.historyBody || !data) return;
    if (historyDetails && !historyDetails.open) return;

    clearNode(els.historyBody);
    const history = data.history || {};
    const points = Array.isArray(history.points) ? history.points : [];
    const intervalSec = Math.max(0.001, (Number(history.intervalMs) || 5000) / 1000);

    const frag = document.createDocumentFragment();
    // Latest point first.
    for (let i = points.length - 1; i >= 0; i--) {
      const pt = points[i];
      const isCurrentBucket = i === points.length - 1;
      const tr = document.createElement('tr');

      const tdTime = document.createElement('td');
      tdTime.textContent = formatTime(pt.time);
      tr.appendChild(tdTime);

      const tdRate = document.createElement('td');
      if (isCurrentBucket) {
        tdRate.textContent = '집계 중';
      } else if (pt.produced === null || pt.produced === undefined) {
        tdRate.textContent = '—';
      } else {
        tdRate.textContent = formatRate(Number(pt.produced) / intervalSec);
      }
      tr.appendChild(tdRate);

      const tdErr = document.createElement('td');
      tdErr.textContent = pt.errors === null || pt.errors === undefined ? '—' : formatInt(pt.errors);
      tr.appendChild(tdErr);

      const tdLag = document.createElement('td');
      tdLag.textContent = pt.lag === null || pt.lag === undefined ? '—' : formatInt(pt.lag);
      tr.appendChild(tdLag);

      frag.appendChild(tr);
    }
    els.historyBody.appendChild(frag);
  }

  function createChartState(container, opts) {
    const root = document.createElement('div');
    root.className = 'chart-stage';
    root.style.position = 'relative';
    root.style.width = '100%';

    const svg = svgEl('svg', {
      'aria-hidden': 'true',
      width: '100%',
      height: String(CHART_HEIGHT),
      style: 'display:block;width:100%;height:' + CHART_HEIGHT + 'px;overflow:visible;',
    });

    const tip = document.createElement('div');
    tip.className = 'chart-tip';
    tip.hidden = true;
    tip.style.position = 'absolute';
    tip.style.pointerEvents = 'none';

    root.appendChild(svg);
    root.appendChild(tip);
    container.appendChild(root);

    const state = {
      container,
      root,
      svg,
      tip,
      title: opts.title,
      color: opts.color,
      unit: opts.unit,
      isRate: opts.isRate,
      series: [],
      activeTime: null,
      lastWidth: 0,
      resizeRaf: 0,
      geom: null,
      guideLine: null,
      guideDot: null,
    };

    root.addEventListener('pointermove', (e) => handlePointerMove(state, e));
    root.addEventListener('pointerleave', () => clearTooltip(state));
    container.addEventListener('keydown', (e) => handleKeyDown(state, e));
    container.addEventListener('blur', () => clearTooltip(state));

    if (typeof ResizeObserver === 'function') {
      const ro = new ResizeObserver(() => {
        if (state.resizeRaf) cancelAnimationFrame(state.resizeRaf);
        state.resizeRaf = requestAnimationFrame(() => {
          state.resizeRaf = 0;
          const w = Math.floor(state.root.clientWidth || state.container.clientWidth || 0);
          if (w > 0 && Math.abs(w - state.lastWidth) >= 1) {
            renderChart(state);
          }
        });
      });
      ro.observe(root);
    }

    return state;
  }

  function setTooltipContent(tip, valueText, unit, timeText) {
    clearNode(tip);
    const valLine = document.createElement('div');
    const strong = document.createElement('strong');
    strong.textContent = unit && valueText !== '—' ? `${valueText} ${unit}` : valueText;
    valLine.appendChild(strong);
    tip.appendChild(valLine);

    const timeLine = document.createElement('div');
    timeLine.textContent = timeText;
    tip.appendChild(timeLine);
  }

  function showTooltipAtIndex(state, idx) {
    const geom = state.geom;
    if (!geom || idx < 0 || idx >= state.series.length) {
      clearTooltip(state);
      return;
    }
    const item = state.series[idx];
    state.activeTime = item.time;

    const x = geom.xFor(idx);
    if (state.guideLine) {
      state.guideLine.setAttribute('x1', String(x));
      state.guideLine.setAttribute('x2', String(x));
      state.guideLine.setAttribute('visibility', 'visible');
    }
    if (state.guideDot) {
      if (item.value !== null) {
        state.guideDot.setAttribute('cx', String(x));
        state.guideDot.setAttribute('cy', String(geom.yFor(item.value)));
        state.guideDot.setAttribute('visibility', 'visible');
      } else {
        state.guideDot.setAttribute('visibility', 'hidden');
      }
    }

    setTooltipContent(state.tip, formatValue(item.value, state.isRate), state.unit, formatTime(item.time));
    state.tip.hidden = false;

    // Clamp tooltip inside chart container.
    const rootW = state.root.clientWidth || geom.width;
    const tipW = state.tip.offsetWidth || 100;
    const tipH = state.tip.offsetHeight || 42;
    let left = x + 10;
    if (left + tipW > rootW - 4) {
      left = x - tipW - 10;
    }
    if (left < 4) left = 4;

    const anchorY = item.value !== null ? geom.yFor(item.value) : geom.padT + geom.plotH / 2;
    let top = anchorY - tipH / 2;
    if (top < 4) top = 4;
    if (top + tipH > CHART_HEIGHT - 4) top = CHART_HEIGHT - tipH - 4;

    state.tip.style.left = `${left}px`;
    state.tip.style.top = `${top}px`;
  }

  function clearTooltip(state) {
    state.activeTime = null;
    state.tip.hidden = true;
    if (state.guideLine) state.guideLine.setAttribute('visibility', 'hidden');
    if (state.guideDot) state.guideDot.setAttribute('visibility', 'hidden');
  }

  function handlePointerMove(state, e) {
    const geom = state.geom;
    if (!geom || state.series.length === 0) return;
    const rect = state.svg.getBoundingClientRect();
    const relX = e.clientX - rect.left;
    const n = state.series.length;
    if (n === 1) {
      showTooltipAtIndex(state, 0);
      return;
    }
    const ratio = (relX - geom.padL) / Math.max(1, geom.plotW);
    const idx = Math.max(0, Math.min(n - 1, Math.round(ratio * (n - 1))));
    showTooltipAtIndex(state, idx);
  }

  function handleKeyDown(state, e) {
    const n = state.series.length;
    if (e.key === 'Escape') {
      clearTooltip(state);
      return;
    }
    if (n === 0) return;
    if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
    e.preventDefault();
    let idx = state.series.findIndex((p) => p.time === state.activeTime);
    if (idx === -1) {
      idx = n - 1;
    } else if (e.key === 'ArrowLeft') {
      idx = Math.max(0, idx - 1);
    } else {
      idx = Math.min(n - 1, idx + 1);
    }
    showTooltipAtIndex(state, idx);
  }

  function renderChart(state) {
    if (!state) return;
    const width = Math.max(220, Math.floor(state.root.clientWidth || state.container.clientWidth || 320));
    state.lastWidth = width;

    const svg = state.svg;
    clearNode(svg);
    svg.setAttribute('viewBox', `0 0 ${width} ${CHART_HEIGHT}`);
    state.guideLine = null;
    state.guideDot = null;
    state.geom = null;

    const validItems = state.series.filter((p) => p.value !== null && Number.isFinite(p.value));
    if (validItems.length === 0) {
      state.container.setAttribute('aria-label', `${state.title}, 아직 기록이 없습니다`);
      const emptyText = svgEl('text', {
        x: String(width / 2),
        y: String(CHART_HEIGHT / 2),
        'text-anchor': 'middle',
        'dominant-baseline': 'middle',
        fill: 'var(--text-secondary, #666)',
        'font-size': '13',
      });
      emptyText.textContent = '아직 기록이 없습니다';
      svg.appendChild(emptyText);
      state.tip.hidden = true;
      return;
    }

    let maxVal = 0;
    for (const p of validItems) {
      if (p.value > maxVal) maxVal = p.value;
    }
    const latestItem = validItems[validItems.length - 1];
    const latestText = formatValue(latestItem.value, state.isRate);
    const maxText = formatValue(maxVal, state.isRate);
    state.container.setAttribute(
      'aria-label',
      `${state.title}, 최근 값 ${latestText}${state.unit ? ' ' + state.unit : ''}, 최댓값 ${maxText}${state.unit ? ' ' + state.unit : ''}`
    );

    const { max: yMax, ticks: yTicks } = computeNiceTicks(maxVal);
    const padL = 52;
    const padR = 16;
    const padT = 22;
    const padB = 30;
    const plotW = Math.max(10, width - padL - padR);
    const plotH = Math.max(10, CHART_HEIGHT - padT - padB);
    const n = state.series.length;

    const xFor = (idx) => (n === 1 ? padL + plotW / 2 : padL + (idx / (n - 1)) * plotW);
    const yFor = (val) => padT + plotH - (val / yMax) * plotH;
    const baseY = padT + plotH;

    // Horizontal grid lines and y-axis labels.
    for (const tick of yTicks) {
      const y = yFor(tick);
      svg.appendChild(
        svgEl('line', {
          x1: String(padL),
          x2: String(padL + plotW),
          y1: String(y),
          y2: String(y),
          stroke: 'var(--grid, #e6e6e6)',
          'stroke-width': '1',
        })
      );
      const label = svgEl('text', {
        x: String(padL - 8),
        y: String(y + 4),
        'text-anchor': 'end',
        fill: 'var(--text-secondary, #666)',
        'font-size': '11',
      });
      label.textContent = formatCompactTick(tick);
      svg.appendChild(label);
    }

    // X-axis tick labels (3-5 non-overlapping ticks).
    const firstMs = new Date(state.series[0].time).getTime();
    const lastMs = new Date(state.series[n - 1].time).getTime();
    const showSeconds = Number.isFinite(firstMs) && Number.isFinite(lastMs) && lastMs - firstMs < THREE_MIN_MS;
    const maxXTicks = Math.min(5, Math.max(3, Math.floor(plotW / 80)));
    const xIndices = [];
    if (n <= maxXTicks) {
      for (let i = 0; i < n; i++) xIndices.push(i);
    } else {
      for (let i = 0; i < maxXTicks; i++) {
        const idx = Math.round((i / (maxXTicks - 1)) * (n - 1));
        if (xIndices[xIndices.length - 1] !== idx) xIndices.push(idx);
      }
    }
    for (let k = 0; k < xIndices.length; k++) {
      const idx = xIndices[k];
      const x = xFor(idx);
      let anchor = 'middle';
      if (k === 0 && xIndices.length > 1) anchor = 'start';
      if (k === xIndices.length - 1 && xIndices.length > 1) anchor = 'end';
      const label = svgEl('text', {
        x: String(x),
        y: String(CHART_HEIGHT - 8),
        'text-anchor': anchor,
        fill: 'var(--text-secondary, #666)',
        'font-size': '11',
      });
      label.textContent = formatAxisTime(state.series[idx].time, showSeconds);
      svg.appendChild(label);
    }

    // Split into contiguous non-null segments so gaps break line and area.
    const segments = [];
    let current = [];
    for (let i = 0; i < n; i++) {
      const val = state.series[i].value;
      if (val !== null && Number.isFinite(val)) {
        current.push({ x: xFor(i), y: yFor(val), idx: i, value: val });
      } else if (current.length > 0) {
        segments.push(current);
        current = [];
      }
    }
    if (current.length > 0) segments.push(current);

    for (const seg of segments) {
      if (seg.length === 1) {
        svg.appendChild(
          svgEl('circle', {
            cx: String(seg[0].x),
            cy: String(seg[0].y),
            r: '2.5',
            fill: state.color,
          })
        );
        continue;
      }
      let lineD = `M ${seg[0].x} ${seg[0].y}`;
      for (let i = 1; i < seg.length; i++) {
        lineD += ` L ${seg[i].x} ${seg[i].y}`;
      }
      const areaD = `${lineD} L ${seg[seg.length - 1].x} ${baseY} L ${seg[0].x} ${baseY} Z`;
      svg.appendChild(
        svgEl('path', {
          d: areaD,
          fill: state.color,
          'fill-opacity': '0.1',
          stroke: 'none',
        })
      );
      svg.appendChild(
        svgEl('path', {
          d: lineD,
          fill: 'none',
          stroke: state.color,
          'stroke-width': '2',
          'stroke-linejoin': 'round',
          'stroke-linecap': 'round',
        })
      );
    }

    // Hover vertical guide line and dot.
    const guideLine = svgEl('line', {
      x1: '0',
      x2: '0',
      y1: String(padT),
      y2: String(baseY),
      stroke: 'var(--text-secondary, #666)',
      'stroke-width': '1',
      'stroke-dasharray': '3 3',
      visibility: 'hidden',
    });
    const guideDot = svgEl('circle', {
      cx: '0',
      cy: '0',
      r: '4',
      fill: state.color,
      stroke: 'var(--surface, #fff)',
      'stroke-width': '2',
      visibility: 'hidden',
    });
    svg.appendChild(guideLine);
    svg.appendChild(guideDot);
    state.guideLine = guideLine;
    state.guideDot = guideDot;

    // Highlight latest valid value with marker and clamped text label.
    let lastValidIdx = -1;
    for (let i = n - 1; i >= 0; i--) {
      if (state.series[i].value !== null && Number.isFinite(state.series[i].value)) {
        lastValidIdx = i;
        break;
      }
    }
    if (lastValidIdx >= 0) {
      const lx = xFor(lastValidIdx);
      const ly = yFor(state.series[lastValidIdx].value);
      svg.appendChild(
        svgEl('circle', {
          cx: String(lx),
          cy: String(ly),
          r: '4',
          fill: state.color,
          stroke: 'var(--surface, #fff)',
          'stroke-width': '2',
        })
      );
      const nearRight = lx > padL + plotW - 44;
      const nearTop = ly < padT + 14;
      const valLabel = svgEl('text', {
        x: String(nearRight ? lx - 8 : lx + 8),
        y: String(nearTop ? ly + 15 : ly - 8),
        'text-anchor': nearRight ? 'end' : 'start',
        fill: 'var(--text-primary, #1a1a1a)',
        'font-size': '11',
        'font-weight': '600',
      });
      valLabel.textContent = latestText;
      svg.appendChild(valLabel);
    }

    state.geom = { width, padL, padR, padT, padB, plotW, plotH, xFor, yFor };

    // Preserve open tooltip across periodic refreshes.
    if (state.activeTime !== null) {
      const idx = state.series.findIndex((p) => p.time === state.activeTime);
      if (idx >= 0) {
        showTooltipAtIndex(state, idx);
      } else {
        clearTooltip(state);
      }
    }
  }

  function updateCharts(data) {
    const history = data.history || {};
    const points = Array.isArray(history.points) ? history.points : [];
    const intervalSec = Math.max(0.001, (Number(history.intervalMs) || 5000) / 1000);

    if (charts.rate) {
      // Exclude the last point because it is still accumulating.
      const closedPoints = points.length > 0 ? points.slice(0, points.length - 1) : [];
      charts.rate.series = closedPoints.map((pt) => {
        const raw = pt.produced === null || pt.produced === undefined ? null : Number(pt.produced) / intervalSec;
        return { time: pt.time, value: raw !== null && Number.isFinite(raw) ? raw : null };
      });
      renderChart(charts.rate);
    }

    if (charts.lag) {
      charts.lag.series = points.map((pt) => {
        const raw = pt.lag === null || pt.lag === undefined ? null : Number(pt.lag);
        return { time: pt.time, value: raw !== null && Number.isFinite(raw) ? raw : null };
      });
      renderChart(charts.lag);
    }
  }

  function setIdleVisibility(mode) {
    if (els.idleNote) els.idleNote.hidden = mode !== 'idle';
    if (els.liveArea) els.liveArea.hidden = mode !== 'live';
  }

  function isIdleData(data) {
    const stats = data.stats || {};
    const stoppedOrError = data.status === 'stopped' || data.status === 'error';
    return stoppedOrError && Number(stats.produced ?? 0) === 0 && Number(stats.errors ?? 0) === 0;
  }

  function resetView() {
    lastData = null;
    setIdleVisibility('none');
    if (els.rate) els.rate.textContent = '—';
    if (els.total) els.total.textContent = '—';
    if (els.lag) els.lag.textContent = '—';
    if (els.lagNote) els.lagNote.textContent = '';
    if (els.errors) els.errors.textContent = '—';
    updateConnection(els.connSource, 'disconnected');
    updateConnection(els.connTarget, 'disconnected');
    if (els.lastForwarded) els.lastForwarded.textContent = '—';
    if (els.lastError) els.lastError.textContent = '—';
    if (els.partitionBody) els.partitionBody.replaceChildren();
    if (els.partitionEmpty) els.partitionEmpty.hidden = false;
    if (els.historyBody) els.historyBody.replaceChildren();
    if (charts.rate) clearTooltip(charts.rate);
    if (charts.lag) clearTooltip(charts.lag);
    updateCharts({ series: [] });
  }

  function applyMetrics(data) {
    lastData = data;
    const idle = isIdleData(data);
    setIdleVisibility(idle ? 'idle' : 'live');
    updateCards(data);
    renderPartitions(data.partitions);
    if (!idle) {
      updateCharts(data);
    }
    renderHistoryTable(data);
  }

  async function fetchMetrics() {
    const jobId = currentJobId;
    if (!jobId) return;
    if (inFlightJobId === jobId) return;
    const gen = jobGeneration;
    inFlightJobId = jobId;
    try {
      const url = `/api/jobs/${encodeURIComponent(jobId)}/metrics`;
      const res = await fetch(url, { method: 'GET', cache: 'no-store' });
      if (!res.ok) {
        throw new Error(`HTTP ${res.status}`);
      }
      const data = await res.json();
      if (gen !== jobGeneration || currentJobId !== jobId) return;
      applyMetrics(data);
    } catch (_err) {
      // Keep last displayed metrics on fetch failure
    } finally {
      if (gen === jobGeneration && inFlightJobId === jobId) {
        inFlightJobId = null;
      }
    }
  }

  function stopPolling() {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function startPolling() {
    stopPolling();
    if (!currentJobId) return;
    fetchMetrics();
    pollTimer = setInterval(fetchMetrics, POLL_MS);
  }

  function setJob(idOrNull) {
    const nextId = idOrNull === null || idOrNull === undefined || idOrNull === '' ? null : String(idOrNull);
    if (nextId === currentJobId) return;
    currentJobId = nextId;
    jobGeneration += 1;
    inFlightJobId = null;
    stopPolling();
    resetView();
    if (currentJobId && (charts.rate || charts.lag || (!els.chartRate && !els.chartLag))) {
      startPolling();
    }
  }

  window.JobDashboard = { setJob };

  function init() {
    if (els.chartRate) {
      charts.rate = createChartState(els.chartRate, {
        title: '전달 속도 (건/초)',
        color: 'var(--series-rate, #257de0)',
        unit: '건/초',
        isRate: true,
      });
    }
    if (els.chartLag) {
      charts.lag = createChartState(els.chartLag, {
        title: '밀린 메시지 (건)',
        color: 'var(--series-lag, #6a4ce2)',
        unit: '건',
        isRate: false,
      });
    }
    if (historyDetails) {
      historyDetails.addEventListener('toggle', () => {
        if (historyDetails.open && lastData) {
          renderHistoryTable(lastData);
        }
      });
    }

    if (currentJobId) {
      resetView();
      startPolling();
    }
    window.addEventListener('beforeunload', stopPolling);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
