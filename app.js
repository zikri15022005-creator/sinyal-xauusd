/* ==========================================================================
   XAUUSD PRO TERMINAL — Real-Time TradingView WebSocket Frontend
   ========================================================================== */

(() => {
  'use strict';

  // ---- Application State ----
  const state = {
    symbol: 'OANDA:XAUUSD',
    tf: '5',
    digits: 2,
    pipSize: 0.1,
    lastPrice: null,
    ws: null,
    reconnectTimer: null,
    ratingTimer: null,
    soundEnabled: true,
    chartMode: 'pro', // 'pro' | 'tv'
    lastSnapshot: null,
    lastAlertedSignalId: null,
    initialFitDone: false,
    riskSyncedOnce: false,
    overlays: {
      ema: true,
      signals: true,
      snr: true,
      smc: true,
      structure: true,
      patterns: true,
    },
    params: {
      fast_ema: 9,
      slow_ema: 21,
      trend_ema: 200,
      rsi_period: 14,
      atr_period: 14,
      sl_mult: 1.5,
      rr_ratio: 2.0,
      use_trend: true,
      use_rsi: true,
      require_engulfing: false,
      require_smc_bias: false,
    },
  };

  // ---- Lightweight Charts Instances ----
  let chart = null;
  let candleSeries = null;
  let emaFastSeries = null;
  let emaSlowSeries = null;
  let emaTrendSeries = null;
  let activePriceLines = [];

  // ---- DOM Helper ----
  const $ = (id) => document.getElementById(id);

  // ---- Formatters ----
  function fmtPrice(v, digits = state.digits) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return '--';
    return Number(v).toFixed(digits);
  }

  function detectContractSize(symbol) {
    const s = (symbol || '').toUpperCase();
    if (s.includes('XAU') || s.includes('GOLD')) return 100;
    if (s.includes('XAG') || s.includes('SILVER')) return 5000;
    if (s.includes('BTC') || s.includes('ETH') || s.includes('SOL') || s.includes('USDT')) return 1;
    return 100000;
  }

  // ---- Web Audio Chime for New Signals ----
  function playSignalChime(direction) {
    if (!state.soundEnabled) return;
    try {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      const ctx = new AudioCtx();
      const notes = direction === 'BUY' ? [587.33, 783.99, 1046.5] : [659.25, 523.25, 392.0];
      notes.forEach((freq, idx) => {
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = 'sine';
        osc.frequency.value = freq;
        const start = ctx.currentTime + idx * 0.11;
        gain.gain.setValueAtTime(0.001, start);
        gain.gain.exponentialRampToValueAtTime(0.14, start + 0.02);
        gain.gain.exponentialRampToValueAtTime(0.0001, start + 0.28);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(start);
        osc.stop(start + 0.3);
      });
    } catch (_) {
      // Ignore autoplay restriction until user interacts
    }
  }

  function showToast(title, body, type = '') {
    const container = $('toastContainer');
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    el.innerHTML = `<div style="font-weight:700;margin-bottom:3px;">${title}</div><div style="font-size:12px;color:#cbd5e1;">${body}</div>`;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = '0';
      el.style.transition = 'opacity 0.3s';
      setTimeout(() => el.remove(), 320);
    }, 6500);
  }

  // ---- Initialize Lightweight Charts ----
  function initChart() {
    const container = $('proChartContainer');
    chart = LightweightCharts.createChart(container, {
      layout: {
        background: { type: 'solid', color: '#070b14' },
        textColor: '#94a3b8',
        fontFamily: "'JetBrains Mono', monospace",
        fontSize: 11,
      },
      grid: {
        vertLines: { color: 'rgba(148, 163, 184, 0.07)' },
        horzLines: { color: 'rgba(148, 163, 184, 0.07)' },
      },
      crosshair: {
        mode: LightweightCharts.CrosshairMode.Normal,
        vertLine: { color: 'rgba(245, 197, 66, 0.4)', labelBackgroundColor: '#1e293b' },
        horzLine: { color: 'rgba(245, 197, 66, 0.4)', labelBackgroundColor: '#1e293b' },
      },
      rightPriceScale: {
        borderColor: 'rgba(148, 163, 184, 0.16)',
        scaleMargins: { top: 0.12, bottom: 0.12 },
      },
      timeScale: {
        borderColor: 'rgba(148, 163, 184, 0.16)',
        timeVisible: true,
        secondsVisible: false,
      },
      localization: {
        timeFormatter: (ts) => {
          const d = new Date(ts * 1000);
          return d.toLocaleString('id-ID', {
            timeZone: 'Asia/Jakarta',
            day: '2-digit',
            month: 'short',
            hour: '2-digit',
            minute: '2-digit',
          }) + ' WIB';
        },
      },
    });

    candleSeries = chart.addCandlestickSeries({
      upColor: '#10b981',
      downColor: '#ef4444',
      borderUpColor: '#10b981',
      borderDownColor: '#ef4444',
      wickUpColor: '#10b981',
      wickDownColor: '#ef4444',
    });

    emaFastSeries = chart.addLineSeries({
      color: '#f5c542',
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: false,
    });

    emaSlowSeries = chart.addLineSeries({
      color: '#fb923c',
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: false,
    });

    emaTrendSeries = chart.addLineSeries({
      color: '#94a3b8',
      lineWidth: 1,
      lineStyle: LightweightCharts.LineStyle.Dotted,
      priceLineVisible: false,
      lastValueVisible: false,
    });

    chart.subscribeCrosshairMove((param) => {
      if (!param || !param.seriesData) return;
      const bar = param.seriesData.get(candleSeries);
      if (bar) {
        $('legOhlc').textContent = `O:${fmtPrice(bar.open)} H:${fmtPrice(bar.high)} L:${fmtPrice(bar.low)} C:${fmtPrice(bar.close)}`;
      }
    });

    const ro = new ResizeObserver(() => {
      if (chart && container.clientWidth > 0 && container.clientHeight > 0) {
        chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
      }
    });
    ro.observe(container);
  }

  function clearPriceLines() {
    if (!candleSeries) return;
    activePriceLines.forEach((pl) => {
      try { candleSeries.removePriceLine(pl); } catch (_) {}
    });
    activePriceLines = [];
  }

  function addLine(price, color, title, style = LightweightCharts.LineStyle.Dashed, lineWidth = 1) {
    if (!candleSeries || price === null || price === undefined) return;
    const pl = candleSeries.createPriceLine({
      price: Number(price),
      color,
      lineWidth,
      lineStyle: style,
      axisLabelVisible: true,
      title,
    });
    activePriceLines.push(pl);
  }

  // ---- Render All Chart Overlays from Snapshot ----
  function renderChartOverlays(snap) {
    if (!snap || !candleSeries) return;

    // 1. EMA Visibility & Data
    emaFastSeries.applyOptions({ visible: state.overlays.ema });
    emaSlowSeries.applyOptions({ visible: state.overlays.ema });
    emaTrendSeries.applyOptions({ visible: state.overlays.ema });

    if (snap.ema_lines) {
      emaFastSeries.setData((snap.ema_lines.fast || []).filter((p) => p.value !== null));
      emaSlowSeries.setData((snap.ema_lines.slow || []).filter((p) => p.value !== null));
      emaTrendSeries.setData((snap.ema_lines.trend || []).filter((p) => p.value !== null));
    }

    // 2. Markers (Signals + Market Structure + Candlestick Patterns)
    const markers = [];

    if (state.overlays.signals && Array.isArray(snap.signals)) {
      snap.signals.forEach((s) => {
        markers.push({
          time: s.time,
          position: s.direction === 'BUY' ? 'belowBar' : 'aboveBar',
          color: s.direction === 'BUY' ? '#38bdf8' : '#ef4444',
          shape: s.direction === 'BUY' ? 'arrowUp' : 'arrowDown',
          text: `${s.direction} (${s.confluence}%)`,
        });
      });
    }

    if (state.overlays.structure && snap.structure) {
      (snap.structure.events || []).slice(-8).forEach((ev) => {
        markers.push({
          time: ev.time,
          position: ev.direction === 'BULLISH' ? 'aboveBar' : 'belowBar',
          color: ev.type === 'CHoCH' ? '#f5c542' : (ev.direction === 'BULLISH' ? '#10b981' : '#f87171'),
          shape: 'circle',
          text: ev.label,
        });
      });
    }

    if (state.overlays.patterns && Array.isArray(snap.patterns)) {
      snap.patterns.slice(-10).forEach((p) => {
        markers.push({
          time: p.time,
          position: p.direction === 'BULLISH' ? 'belowBar' : 'aboveBar',
          color: p.direction === 'BULLISH' ? '#34d399' : '#fb7185',
          shape: p.direction === 'BULLISH' ? 'arrowUp' : 'arrowDown',
          text: p.label,
        });
      });
    }

    // Lightweight Charts requires markers strictly sorted by time ascending
    markers.sort((a, b) => a.time - b.time);
    candleSeries.setMarkers(markers);

    // 3. Horizontal Price Lines (Active Signal SL/TP, SNR, SMC OB/FVG/EQ)
    clearPriceLines();

    if (state.overlays.signals && snap.latest_signal) {
      const s = snap.latest_signal;
      addLine(s.entry, '#f5c542', `ENTRY ${s.direction}`, LightweightCharts.LineStyle.Solid, 1);
      addLine(s.sl, '#ef4444', `SL (${s.sl_pips}p)`, LightweightCharts.LineStyle.Dashed, 2);
      addLine(s.tp, '#10b981', `TP 1:${s.rr} (${s.tp_pips}p)`, LightweightCharts.LineStyle.Dashed, 2);
    }

    if (state.overlays.snr && snap.snr && Array.isArray(snap.snr.levels)) {
      snap.snr.levels.slice(0, 6).forEach((lvl) => {
        const isRes = lvl.role === 'RESISTANCE';
        addLine(
          lvl.price,
          isRes ? 'rgba(248, 113, 113, 0.55)' : 'rgba(52, 211, 153, 0.55)',
          `${isRes ? 'R' : 'S'} (${lvl.touches}x)`,
          LightweightCharts.LineStyle.Dotted,
          1
        );
      });
    }

    if (state.overlays.smc && snap.smc) {
      if (snap.smc.dealing_range) {
        addLine(
          snap.smc.dealing_range.equilibrium,
          'rgba(148, 163, 184, 0.55)',
          'SMC EQ 50%',
          LightweightCharts.LineStyle.SparseDotted,
          1
        );
      }
      (snap.smc.order_blocks || []).slice(-3).forEach((ob) => {
        const isBull = ob.type === 'BULLISH_OB';
        addLine(
          ob.mid,
          isBull ? 'rgba(56, 189, 248, 0.7)' : 'rgba(244, 114, 182, 0.7)',
          `${isBull ? 'Bull OB' : 'Bear OB'} (${ob.status})`,
          LightweightCharts.LineStyle.LargeDashed,
          1
        );
      });
      (snap.smc.fvgs || []).slice(-2).forEach((fvg) => {
        const isBull = fvg.type === 'BULLISH_FVG';
        addLine(
          fvg.mid,
          isBull ? 'rgba(16, 185, 129, 0.5)' : 'rgba(239, 68, 68, 0.5)',
          isBull ? 'Bull FVG' : 'Bear FVG',
          LightweightCharts.LineStyle.Dotted,
          1
        );
      });
    }
  }

  // ---- Update Live Price Ticker ----
  function updateLivePriceUI(price, quote = null, fallbackChange = null, fallbackChangePct = null) {
    const el = $('livePrice');
    if (price === null || price === undefined) return;
    const pNum = Number(price);

    if (state.lastPrice !== null && pNum !== state.lastPrice) {
      el.classList.remove('flash-up', 'flash-down');
      void el.offsetWidth;
      el.classList.add(pNum > state.lastPrice ? 'flash-up' : 'flash-down');
    }
    state.lastPrice = pNum;
    el.textContent = fmtPrice(pNum);
    document.title = `${fmtPrice(pNum)} | ${state.symbol} — XAUUSD Pro`;

    const ch = quote && quote.ch !== undefined ? quote.ch : fallbackChange;
    const chp = quote && quote.chp !== undefined ? quote.chp : fallbackChangePct;
    const chEl = $('priceChange');
    if (ch !== null && ch !== undefined) {
      const sign = ch >= 0 ? '+' : '';
      chEl.textContent = `${sign}${fmtPrice(ch)} (${sign}${Number(chp || 0).toFixed(2)}%)`;
      chEl.className = `ticker-change ${ch >= 0 ? 'up' : 'down'}`;
    }

    if (quote && quote.bid !== undefined && quote.ask !== undefined) {
      const spread = ((quote.ask - quote.bid) / state.pipSize).toFixed(1);
      $('bidAskText').textContent = `BID ${fmtPrice(quote.bid)} • ASK ${fmtPrice(quote.ask)} (Sp: ${spread}p)`;
    } else {
      $('bidAskText').textContent = `SYNC: ${state.symbol} (${state.tf})`;
    }
  }

  // ---- Render Full Snapshot ----
  function handleSnapshot(snap) {
    state.lastSnapshot = snap;
    state.digits = snap.digits || 2;
    state.pipSize = snap.pip_size || 0.1;

    $('chartLoader').classList.add('hidden');
    updateLiveBadge(snap.tv_connected !== false);

    if (snap.server_ts_ms) {
      const lat = Math.max(1, Math.min(999, Date.now() - snap.server_ts_ms));
      $('latencyMs').textContent = `${lat} ms`;
    }

    // Candles & Price Scale precision
    if (candleSeries && Array.isArray(snap.candles) && snap.candles.length > 0) {
      candleSeries.applyOptions({
        priceFormat: {
          type: 'price',
          precision: state.digits,
          minMove: Number((1 / Math.pow(10, state.digits)).toFixed(state.digits)),
        },
      });
      candleSeries.setData(snap.candles);
      if (!state.initialFitDone) {
        chart.timeScale().fitContent();
        state.initialFitDone = true;
      }
      const lastBar = snap.candles[snap.candles.length - 1];
      $('legOhlc').textContent = `O:${fmtPrice(lastBar.open)} H:${fmtPrice(lastBar.high)} L:${fmtPrice(lastBar.low)} C:${fmtPrice(lastBar.close)}`;
    }

    renderChartOverlays(snap);

    // Live Price & Legend
    const lp = (snap.quote && snap.quote.lp) || (snap.price && snap.price.last);
    updateLivePriceUI(lp, snap.quote, snap.price?.change, snap.price?.change_pct);

    if (snap.indicators) {
      $('legFast').textContent = fmtPrice(snap.indicators.ema_fast);
      $('legSlow').textContent = fmtPrice(snap.indicators.ema_slow);
      $('legTrend').textContent = fmtPrice(snap.indicators.ema_trend);
      $('legRsi').textContent = snap.indicators.rsi !== null ? snap.indicators.rsi.toFixed(1) : '--';
      $('atrTopText').textContent = `ATR: ${fmtPrice(snap.indicators.atr)}`;
    }

    // Render Right Sidebar & Bottom Tabs
    renderSignalHero(snap.latest_signal);
    renderChecklist(snap.checklist, snap.structure);
    renderSmcAndSnr(snap.smc, snap.snr);
    renderHistory(snap.signals, snap.stats);

    // Auto-sync Risk Calculator once on initial load
    if (!state.riskSyncedOnce && snap.latest_signal) {
      syncRiskFromSignal(snap.latest_signal);
      state.riskSyncedOnce = true;
    }

    // Trigger Alert ONLY for brand-new closed-candle signal
    if (snap.latest_signal && snap.latest_signal.is_fresh && snap.latest_signal.id !== state.lastAlertedSignalId) {
      state.lastAlertedSignalId = snap.latest_signal.id;
      const s = snap.latest_signal;
      playSignalChime(s.direction);
      showToast(
        `🔔 SINYAL BARU ${s.direction} — ${state.symbol}`,
        `Entry: ${fmtPrice(s.entry)} | SL: ${fmtPrice(s.sl)} | TP: ${fmtPrice(s.tp)} (Confluence ${s.confluence}%)`,
        s.direction
      );
    } else if (snap.latest_signal && !state.lastAlertedSignalId) {
      state.lastAlertedSignalId = snap.latest_signal.id;
    }
  }

  // ---- Handle Ultra-Fast Intra-Bar Tick ----
  function handleTick(msg) {
    updateLiveBadge(msg.tv_connected !== false);
    if (msg.server_ts_ms) {
      const lat = Math.max(1, Math.min(999, Date.now() - msg.server_ts_ms));
      $('latencyMs').textContent = `${lat} ms`;
    }
    if (msg.bar && candleSeries) {
      candleSeries.update(msg.bar);
      $('legOhlc').textContent = `O:${fmtPrice(msg.bar.open)} H:${fmtPrice(msg.bar.high)} L:${fmtPrice(msg.bar.low)} C:${fmtPrice(msg.bar.close)}`;
    }
    const lp = (msg.quote && msg.quote.lp) || (msg.bar && msg.bar.close);
    updateLivePriceUI(lp, msg.quote);
  }

  // ---- Render Right Sidebar Signal Hero ----
  function renderSignalHero(sig) {
    const card = $('signalHeroCard');
    if (!sig) {
      card.className = 'card signal-hero neutral';
      $('heroDirection').textContent = 'MENUNGGU';
      $('heroConfluence').textContent = '--%';
      $('heroTime').textContent = 'Belum ada sinyal memenuhi semua filter';
      ['sigEntry', 'sigSl', 'sigTp1', 'sigTp', 'sigTp3'].forEach((id) => ($(id).textContent = '--'));
      $('heroReasons').innerHTML = '';
      return;
    }

    card.className = `card signal-hero ${sig.direction.toLowerCase()}`;
    $('heroDirection').textContent = sig.direction === 'BUY' ? '▲ BUY' : '▼ SELL';
    $('heroConfluence').textContent = `${sig.confluence}%`;
    $('heroTime').textContent = `Close Candle: ${sig.time_wib} • Status: ${sig.outcome}`;

    $('sigEntry').textContent = fmtPrice(sig.entry);
    $('sigSl').textContent = fmtPrice(sig.sl);
    $('sigSlPips').textContent = `-${sig.sl_pips} pips`;
    $('sigTp1').textContent = fmtPrice(sig.tp1);
    $('sigTp').textContent = fmtPrice(sig.tp);
    $('sigTpPips').textContent = `+${sig.tp_pips} pips (1:${sig.rr})`;
    $('sigTp3').textContent = fmtPrice(sig.tp3);

    $('heroReasons').innerHTML = (sig.reasons || [])
      .map((r) => `<span class="reason-tag">✓ ${r}</span>`)
      .join('');
  }

  // ---- Render 6-Pillar Confluence Checklist ----
  function renderChecklist(chk, structure) {
    if (!chk) return;
    const total = Math.max(1, (chk.bull_score || 0) + (chk.bear_score || 0));
    const bullPct = Math.round(((chk.bull_score || 0) / total) * 100);
    const bearPct = 100 - bullPct;
    $('bullPct').textContent = `${bullPct}%`;
    $('bearPct').textContent = `${bearPct}%`;
    $('bullBar').style.width = `${bullPct}%`;

    const bias = structure ? structure.bias : 'RANGING';
    const bp = $('biasPill');
    bp.textContent = bias;
    bp.className = `bias-pill ${bias === 'BULLISH' ? 'bull' : bias === 'BEARISH' ? 'bear' : ''}`;

    const map = [
      ['chkEmaCross', chk.ema_cross],
      ['chkEmaTrend', chk.ema_trend],
      ['chkRsi', chk.rsi],
      ['chkStructure', chk.market_structure],
      ['chkSmc', chk.smc],
      ['chkCandle', chk.candlestick],
    ];
    map.forEach(([id, item]) => {
      const row = $(id);
      if (!row || !item) return;
      row.className = `chk-row ${item.status === 'BULLISH' ? 'bull' : item.status === 'BEARISH' ? 'bear' : ''}`;
      row.querySelector('small').textContent = item.detail || '--';
    });
  }

  // ---- Render SMC & SNR Tab ----
  function renderSmcAndSnr(smc, snr) {
    if (smc && smc.dealing_range) {
      const dr = smc.dealing_range;
      const zb = $('drZoneBadge');
      zb.textContent = `${dr.zone} (${dr.position_pct}%)`;
      zb.className = `zone-pill ${dr.zone.toLowerCase()}`;
      $('drPointer').style.left = `${Math.max(2, Math.min(98, dr.position_pct))}%`;
      $('drLow').textContent = `Low: ${fmtPrice(dr.low)}`;
      $('drEq').textContent = `EQ 50%: ${fmtPrice(dr.equilibrium)}`;
      $('drOte').textContent = `OTE Buy: ${fmtPrice(dr.ote_buy_bottom)}–${fmtPrice(dr.ote_buy_top)}`;
      $('drHigh').textContent = `High: ${fmtPrice(dr.high)}`;
    }

    const obEl = $('obList');
    const obs = (smc && smc.order_blocks) || [];
    obEl.innerHTML = obs.length
      ? obs.slice().reverse().map((o) => `
          <div class="data-row">
            <span class="${o.type === 'BULLISH_OB' ? 'tag-bull' : 'tag-bear'}">${o.type === 'BULLISH_OB' ? 'Bull OB' : 'Bear OB'}</span>
            <span>${fmtPrice(o.bottom)} – ${fmtPrice(o.top)}</span>
            <span class="tag-fresh">${o.status}</span>
          </div>`).join('')
      : '<div style="color:#64748b;font-size:12px;">Belum ada Order Block aktif</div>';

    const fvgEl = $('fvgList');
    const fvgs = (smc && smc.fvgs) || [];
    fvgEl.innerHTML = fvgs.length
      ? fvgs.slice().reverse().map((f) => `
          <div class="data-row">
            <span class="${f.type === 'BULLISH_FVG' ? 'tag-bull' : 'tag-bear'}">${f.type === 'BULLISH_FVG' ? 'Bull FVG' : 'Bear FVG'}</span>
            <span>${fmtPrice(f.bottom)} – ${fmtPrice(f.top)}</span>
            <span class="tag-fresh">${f.status}</span>
          </div>`).join('')
      : '<div style="color:#64748b;font-size:12px;">Semua FVG sudah termitigasi</div>';

    const snrEl = $('snrList');
    const levels = (snr && snr.levels) || [];
    const liq = (smc && smc.liquidity_levels) || [];
    let html = levels.map((l) => `
      <div class="data-row">
        <span class="${l.role === 'SUPPORT' ? 'tag-bull' : 'tag-bear'}">${l.role === 'SUPPORT' ? 'SUP' : 'RES'} (${l.touches}x)</span>
        <span>${fmtPrice(l.price)}</span>
        <span style="color:#94a3b8;font-size:10.5px;">${l.strength}</span>
      </div>`).join('');
    if (liq.length) {
      html += liq.map((q) => `
        <div class="data-row">
          <span style="color:#f5c542;font-weight:700;">${q.type}</span>
          <span>${fmtPrice(q.price)}</span>
          <span class="tag-fresh">${q.swept ? 'SWEPT' : 'OPEN'}</span>
        </div>`).join('');
    }
    snrEl.innerHTML = html || '<div style="color:#64748b;font-size:12px;">Menunggu level S/R...</div>';
  }

  // ---- Render Signal History Table ----
  function renderHistory(signals, stats) {
    const list = signals || [];
    $('sigCountBadge').textContent = list.length;

    if (stats) {
      $('stTotal').textContent = stats.total;
      $('stWinRate').textContent = `${stats.win_rate}%`;
      $('stPf').textContent = Number(stats.profit_factor || 0).toFixed(2);
      $('stWl').textContent = `${stats.wins} W / ${stats.losses} L`;
    }

    const tbody = $('signalHistoryBody');
    if (!list.length) {
      tbody.innerHTML = '<tr><td colspan="8" class="empty-row">Belum ada sinyal pada rentang candle saat ini.</td></tr>';
      return;
    }

    tbody.innerHTML = list.slice().reverse().map((s) => `
      <tr>
        <td>${s.time_wib}</td>
        <td><span class="badge-dir ${s.direction}">${s.direction}</span></td>
        <td>${fmtPrice(s.entry)}</td>
        <td class="text-red">${fmtPrice(s.sl)}</td>
        <td class="text-green">${fmtPrice(s.tp)}</td>
        <td class="text-gold">${s.confluence}%</td>
        <td>${s.pattern}</td>
        <td><span class="badge-out ${s.outcome}">${s.outcome}</span></td>
      </tr>
    `).join('');
  }

  // ---- Risk Management Calculator ----
  function syncRiskFromSignal(sig) {
    if (!sig) return;
    $('rmContract').value = detectContractSize(state.symbol);
    $('rmEntry').value = fmtPrice(sig.entry);
    $('rmSl').value = fmtPrice(sig.sl);
    $('rmTp').value = fmtPrice(sig.tp);
    calculateRisk();
  }

  function calculateRisk() {
    const balance = parseFloat($('rmBalance').value) || 0;
    const riskPct = parseFloat($('rmRiskPct').value) || 0;
    const contract = parseFloat($('rmContract').value) || 100;
    const entry = parseFloat($('rmEntry').value);
    const sl = parseFloat($('rmSl').value);
    const tp = parseFloat($('rmTp').value);

    const riskUsd = balance * (riskPct / 100);
    const dailyLimit = balance * 0.03;
    $('rmOutRiskUsd').textContent = `$${riskUsd.toFixed(2)}`;
    $('rmOutDailyLimit').textContent = `$${dailyLimit.toFixed(2)}`;
    $('rmOutMaxTrades').textContent = riskPct > 0 ? `Maks ${Math.max(1, Math.floor(3 / riskPct))}x SL / hari` : '--';

    if (!entry || !sl || entry === sl) {
      $('rmOutLot').textContent = '0.00';
      $('rmOutSlDist').textContent = 'SL: -- pips';
      $('rmOutRewardUsd').textContent = '$0.00';
      return;
    }

    const slDist = Math.abs(entry - sl);
    const slPips = slDist / state.pipSize;
    const lotSize = riskUsd / (slDist * contract);
    const clampedLot = Math.max(0.01, Math.floor(lotSize * 100) / 100);

    $('rmOutLot').textContent = lotSize < 0.01 ? lotSize.toFixed(3) : clampedLot.toFixed(2);
    $('rmOutSlDist').textContent = `SL: ${slPips.toFixed(1)} pips (${fmtPrice(slDist)})`;

    if (tp && tp !== entry) {
      const tpDist = Math.abs(tp - entry);
      const rr = tpDist / slDist;
      const rewardUsd = riskUsd * rr;
      $('rmOutRewardUsd').textContent = `+$${rewardUsd.toFixed(2)}`;
      $('rmOutRr').textContent = `R:R = 1 : ${rr.toFixed(2)}`;
    }
  }

  // ---- TradingView Official Rating Fetcher ----
  async function fetchTvRating() {
    try {
      const res = await fetch(`/api/tv-rating?symbol=${encodeURIComponent(state.symbol)}&tf=${encodeURIComponent(state.tf)}`);
      const data = await res.json();
      if (data.status !== 'OK') return;

      const badge = $('tvRatingOverall');
      badge.textContent = data.overall;
      badge.className = `tv-badge ${data.overall.includes('BUY') ? 'bull' : data.overall.includes('SELL') ? 'bear' : ''}`;
      $('tvRatingMa').textContent = data.ma;
      $('tvRatingOsc').textContent = data.osc;
      $('tvRatingAdx').textContent = data.adx !== null ? data.adx : '--';
      $('tvRatingPivot').textContent = data.pivot_p !== null ? fmtPrice(data.pivot_p) : '--';
    } catch (_) {}
  }

  // ---- TradingView Official Widget Embed (Sync Verification Tab) ----
  let tvScriptLoaded = false;
  function loadTvEmbedWidget() {
    const container = $('tvEmbedContainer');
    container.innerHTML = '';
    const render = () => {
      if (!window.TradingView) return;
      new window.TradingView.widget({
        autosize: true,
        symbol: state.symbol,
        interval: state.tf,
        timezone: 'Asia/Jakarta',
        theme: 'dark',
        style: '1',
        locale: 'id',
        toolbar_bg: '#0c1220',
        enable_publishing: false,
        hide_side_toolbar: false,
        allow_symbol_change: false,
        studies: ['MASimple@tv-basicstudies', 'RSI@tv-basicstudies'],
        container_id: 'tvEmbedContainer',
      });
    };

    if (tvScriptLoaded) {
      render();
    } else {
      const s = document.createElement('script');
      s.src = 'https://s3.tradingview.com/tv.js';
      s.onload = () => {
        tvScriptLoaded = true;
        render();
      };
      document.head.appendChild(s);
    }
  }

  // ---- Real-Time Transport Manager (WebSocket Local + Fast HTTP Sync on Vercel) ----
  let pollTimer = null;
  let pollInFlight = false;
  let useHttpMode = !['localhost', '127.0.0.1'].includes(location.hostname);

  function updateLiveBadge(connected) {
    const b = $('liveBadge');
    const txt = $('liveBadgeText');
    if (connected) {
      b.className = 'live-badge connected';
      txt.textContent = 'TV LIVE • REAL-TIME';
    } else {
      b.className = 'live-badge connecting';
      txt.textContent = 'CONNECTING...';
    }
  }

  function buildSnapshotQuery() {
    const p = new URLSearchParams({
      symbol: state.symbol,
      tf: state.tf,
      fast_ema: String(state.params.fast_ema),
      slow_ema: String(state.params.slow_ema),
      trend_ema: String(state.params.trend_ema),
      rsi_period: String(state.params.rsi_period),
      atr_period: String(state.params.atr_period),
      sl_mult: String(state.params.sl_mult),
      rr_ratio: String(state.params.rr_ratio),
      use_trend: state.params.use_trend ? '1' : '0',
      use_rsi: state.params.use_rsi ? '1' : '0',
      require_engulfing: state.params.require_engulfing ? '1' : '0',
      require_smc_bias: state.params.require_smc_bias ? '1' : '0',
    });
    return `/api/snapshot?${p.toString()}`;
  }

  async function fetchSnapshotHttp() {
    if (pollInFlight) return;
    pollInFlight = true;
    const t0 = Date.now();
    try {
      const res = await fetch(buildSnapshotQuery(), { cache: 'no-store' });
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const data = await res.json();
      if (data && data.status === 'OK') {
        data.server_ts_ms = t0;
        handleSnapshot(data);
        $('latencyMs').textContent = `${Date.now() - t0} ms`;
      }
    } catch (_) {
      updateLiveBadge(false);
    } finally {
      pollInFlight = false;
    }
  }

  function startHttpLiveSync() {
    useHttpMode = true;
    clearInterval(pollTimer);
    fetchSnapshotHttp();
    pollTimer = setInterval(fetchSnapshotHttp, 2500);
  }

  function connectWebSocket() {
    if (useHttpMode) {
      startHttpLiveSync();
      return;
    }
    if (state.ws) {
      try { state.ws.close(); } catch (_) {}
    }
    const proto = location.protocol === 'https:' ? 'wss' : 'ws';
    const url = `${proto}://${location.host}/ws?symbol=${encodeURIComponent(state.symbol)}&tf=${encodeURIComponent(state.tf)}`;
    updateLiveBadge(false);

    let opened = false;
    const ws = new WebSocket(url);
    state.ws = ws;

    ws.onopen = () => {
      opened = true;
      ws.send(JSON.stringify({ type: 'update_params', params: state.params }));
    };

    ws.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === 'snapshot') {
          handleSnapshot(msg);
        } else if (msg.type === 'tick') {
          handleTick(msg);
        }
      } catch (_) {}
    };

    ws.onclose = () => {
      if (!opened) {
        startHttpLiveSync();
        return;
      }
      updateLiveBadge(false);
      clearTimeout(state.reconnectTimer);
      state.reconnectTimer = setTimeout(connectWebSocket, 2200);
    };

    ws.onerror = () => {
      try { ws.close(); } catch (_) {}
    };
  }

  function switchInstrument(symbol, tf) {
    state.symbol = symbol;
    state.tf = tf;
    state.lastPrice = null;
    state.initialFitDone = false;
    state.riskSyncedOnce = false;
    state.lastAlertedSignalId = null;
    $('chartLoader').classList.remove('hidden');
    $('rmContract').value = detectContractSize(symbol);

    if (useHttpMode) {
      fetchSnapshotHttp();
    } else if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify({ type: 'switch', symbol, tf, params: state.params }));
    } else {
      connectWebSocket();
    }
    fetchTvRating();
    if (state.chartMode === 'tv') {
      loadTvEmbedWidget();
    }
  }

  // ---- Wire UI Events ----
  function bindEvents() {
    // Symbol Select
    $('symbolSelect').addEventListener('change', (e) => {
      switchInstrument(e.target.value, state.tf);
    });

    // Custom Symbol Input
    $('customSymbolInput').addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        const val = e.target.value.trim().toUpperCase();
        if (!val) return;
        e.target.value = '';
        const sel = $('symbolSelect');
        if (![...sel.options].some((o) => o.value === val)) {
          const opt = document.createElement('option');
          opt.value = val;
          opt.textContent = val;
          sel.appendChild(opt);
        }
        sel.value = val;
        switchInstrument(val, state.tf);
      }
    });

    // Timeframe Pills
    $('tfPills').addEventListener('click', (e) => {
      const btn = e.target.closest('.tf-btn');
      if (!btn) return;
      document.querySelectorAll('.tf-btn').forEach((b) => b.classList.remove('active'));
      btn.classList.add('active');
      switchInstrument(state.symbol, btn.dataset.tf);
    });

    // Chart Mode Tabs
    $('modeProBtn').addEventListener('click', () => {
      state.chartMode = 'pro';
      $('modeProBtn').classList.add('active');
      $('modeTvBtn').classList.remove('active');
      $('proChartContainer').classList.remove('hidden');
      $('tvEmbedContainer').classList.add('hidden');
      $('overlayToggles').style.opacity = '1';
    });

    $('modeTvBtn').addEventListener('click', () => {
      state.chartMode = 'tv';
      $('modeTvBtn').classList.add('active');
      $('modeProBtn').classList.remove('active');
      $('proChartContainer').classList.add('hidden');
      $('tvEmbedContainer').classList.remove('hidden');
      $('overlayToggles').style.opacity = '0.35';
      loadTvEmbedWidget();
    });

    // Overlay Checkboxes
    const overlayMap = {
      togEma: 'ema',
      togSignals: 'signals',
      togSnr: 'snr',
      togSmc: 'smc',
      togStructure: 'structure',
      togPatterns: 'patterns',
    };
    Object.entries(overlayMap).forEach(([id, key]) => {
      const inp = $(id);
      inp.addEventListener('change', () => {
        state.overlays[key] = inp.checked;
        inp.closest('.chip').classList.toggle('active', inp.checked);
        if (state.lastSnapshot) renderChartOverlays(state.lastSnapshot);
      });
    });

    // Sound Alert Toggle
    $('soundToggle').addEventListener('click', () => {
      state.soundEnabled = !state.soundEnabled;
      const btn = $('soundToggle');
      btn.classList.toggle('active', state.soundEnabled);
      btn.textContent = state.soundEnabled ? '🔔' : '🔕';
      btn.title = state.soundEnabled ? 'Suara Alert Sinyal (Aktif)' : 'Suara Alert Sinyal (Nonaktif)';
    });

    // Bottom Tabs
    document.querySelectorAll('.tab-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        document.querySelectorAll('.tab-btn').forEach((b) => b.classList.remove('active'));
        document.querySelectorAll('.tab-pane').forEach((p) => p.classList.remove('active'));
        btn.classList.add('active');
        $(btn.dataset.tab).classList.add('active');
      });
    });

    // Risk Calculator Inputs
    ['rmBalance', 'rmRiskPct', 'rmContract', 'rmEntry', 'rmSl', 'rmTp'].forEach((id) => {
      $(id).addEventListener('input', calculateRisk);
    });

    document.querySelectorAll('.q-pill').forEach((pill) => {
      pill.addEventListener('click', () => {
        document.querySelectorAll('.q-pill').forEach((p) => p.classList.remove('active'));
        pill.classList.add('active');
        $('rmRiskPct').value = pill.dataset.risk;
        calculateRisk();
      });
    });

    $('syncSignalRiskBtn').addEventListener('click', () => {
      if (state.lastSnapshot && state.lastSnapshot.latest_signal) {
        syncRiskFromSignal(state.lastSnapshot.latest_signal);
        showToast('✓ Risk Calculator Tersinkronisasi', 'Entry, SL, dan TP diisi otomatis dari sinyal non-repaint terakhir.');
      }
    });

    // MQ5 Parameters Apply / Reset
    $('applyParamsBtn').addEventListener('click', () => {
      state.params = {
        fast_ema: parseInt($('pFast').value, 10) || 9,
        slow_ema: parseInt($('pSlow').value, 10) || 21,
        trend_ema: parseInt($('pTrend').value, 10) || 200,
        rsi_period: parseInt($('pRsi').value, 10) || 14,
        atr_period: parseInt($('pAtr').value, 10) || 14,
        sl_mult: parseFloat($('pSlMult').value) || 1.5,
        rr_ratio: parseFloat($('pRr').value) || 2.0,
        use_trend: $('pUseTrend').checked,
        use_rsi: $('pUseRsi').checked,
        require_engulfing: $('pReqEngulf').checked,
        require_smc_bias: $('pReqSmc').checked,
      };
      if (useHttpMode) {
        fetchSnapshotHttp();
      } else if (state.ws && state.ws.readyState === WebSocket.OPEN) {
        state.ws.send(JSON.stringify({ type: 'update_params', params: state.params }));
      }
      showToast('⚙️ Parameter Diterapkan', 'Sinyal & indikator dihitung ulang secara real-time.');
    });

    $('resetParamsBtn').addEventListener('click', () => {
      $('pFast').value = 9;
      $('pSlow').value = 21;
      $('pTrend').value = 200;
      $('pRsi').value = 14;
      $('pAtr').value = 14;
      $('pSlMult').value = 1.5;
      $('pRr').value = 2.0;
      $('pUseTrend').checked = true;
      $('pUseRsi').checked = true;
      $('pReqEngulf').checked = false;
      $('pReqSmc').checked = false;
      $('applyParamsBtn').click();
    });
  }

  // ---- WIB Clock ----
  function startWibClock() {
    const update = () => {
      const now = new Date();
      $('clockWib').textContent = now.toLocaleTimeString('id-ID', {
        timeZone: 'Asia/Jakarta',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        hour12: false,
      }) + ' WIB';
    };
    update();
    setInterval(update, 1000);
  }

  // ---- Boot ----
  window.addEventListener('DOMContentLoaded', () => {
    initChart();
    bindEvents();
    startWibClock();
    calculateRisk();
    connectWebSocket();
    fetchTvRating();
    state.ratingTimer = setInterval(fetchTvRating, 15000);
  });
})();
