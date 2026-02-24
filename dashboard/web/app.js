function drawLineChart(canvasId, labels, seriesMap) {
  const canvas = document.getElementById(canvasId);
  const ctx = canvas.getContext('2d');
  const W = canvas.width, H = canvas.height;
  const pad = 36;
  ctx.clearRect(0, 0, W, H);

  const all = Object.values(seriesMap).flat();
  const min = Math.min(...all);
  const maxRaw = Math.max(...all);
  const max = maxRaw === min ? min + 1 : maxRaw;

  ctx.strokeStyle = '#cbd5e1';
  ctx.beginPath();
  ctx.moveTo(pad, H - pad); ctx.lineTo(W - pad, H - pad);
  ctx.moveTo(pad, pad); ctx.lineTo(pad, H - pad); ctx.stroke();

  const colors = ['#0ea5e9','#10b981','#f59e0b','#ef4444','#8b5cf6','#334155'];
  let idx = 0;
  for (const [name, values] of Object.entries(seriesMap)) {
    ctx.strokeStyle = colors[idx % colors.length];
    ctx.beginPath();
    values.forEach((v, i) => {
      const x = pad + (i / Math.max(values.length - 1, 1)) * (W - 2 * pad);
      const y = pad + (1 - (v - min) / (max - min)) * (H - 2 * pad);
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.stroke();

    ctx.fillStyle = colors[idx % colors.length];
    ctx.fillText(name, pad + 8, pad + 14 + idx * 14);
    idx += 1;
  }
}

function drawBarChart(canvasId, pairs) {
  const canvas = document.getElementById(canvasId);
  const ctx = canvas.getContext('2d');
  const W = canvas.width, H = canvas.height;
  const pad = 36;
  ctx.clearRect(0, 0, W, H);

  const values = pairs.map(([_, v]) => v);
  const max = Math.max(...values, 1);
  const barW = (W - 2 * pad) / pairs.length;

  ctx.strokeStyle = '#cbd5e1';
  ctx.beginPath();
  ctx.moveTo(pad, H - pad); ctx.lineTo(W - pad, H - pad);
  ctx.stroke();

  pairs.forEach(([k, v], i) => {
    const h = (v / max) * (H - 2 * pad);
    const x = pad + i * barW + 8;
    const y = H - pad - h;
    ctx.fillStyle = '#0284c7';
    ctx.fillRect(x, y, Math.max(12, barW - 16), h);
    ctx.fillStyle = '#475569';
    ctx.fillText(k, x, H - pad + 13);
  });
}

async function init() {
  const res = await fetch('/api/forecast');
  const data = await res.json();
  const status = document.getElementById('status');

  if (!data.ready) {
    status.className = 'card warning';
    status.textContent = data.message;
    return;
  }

  status.className = 'card success';
  status.textContent = '数据已加载，可稳定展示环境数据与预测产量。';

  document.getElementById('latestDate').textContent = data.latest_date;
  document.getElementById('records').textContent = data.records;

  const summaryList = document.getElementById('summaryList');
  Object.entries(data.summary).forEach(([k, v]) => {
    const li = document.createElement('li');
    li.innerHTML = `<b>${k}</b>: ${v.toFixed(4)}`;
    summaryList.appendChild(li);
  });

  const featuresList = document.getElementById('featuresList');
  data.selected_features.forEach((f) => {
    const li = document.createElement('li'); li.textContent = f; featuresList.appendChild(li);
  });

  const forecastList = document.getElementById('forecastList');
  Object.entries(data.forecast).forEach(([k, v]) => {
    const li = document.createElement('li');
    li.innerHTML = `<b>${k}</b>: ${v.toFixed(4)}`;
    forecastList.appendChild(li);
  });

  drawLineChart('envChart', data.chart.dates, {
    nasa_t2m: data.chart.series.nasa_t2m,
    nasa_wind10m: data.chart.series.nasa_wind10m,
    nasa_precip: data.chart.series.nasa_precip,
    noaa_sst: data.chart.series.noaa_sst,
    esa_chl_surface: data.chart.series.esa_chl_surface,
  });
  drawLineChart('yieldChart', data.chart.dates, { tuna_yield: data.chart.series.tuna_yield });
  drawBarChart('forecastChart', Object.entries(data.forecast).sort((a,b)=>Number(a[0].split('_')[1])-Number(b[0].split('_')[1])));
}

init();
