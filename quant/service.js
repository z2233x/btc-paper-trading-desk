/**
 * 影子量化服務：抓公開 4h K 線 → 複製主引擎重播 → 歸因／風控影子／訊號過濾影子。
 * 只讀公開行情與 feed，不連交易所帳戶、不需要金鑰、永不下單。
 */
import {
  PARAMS,
  FILTER_RULE,
  RISK_RULE,
  computeIndicators,
  replay,
  ledger,
  signalQuality,
  volScale,
  streakScale,
  iso,
  round,
} from "./engine.js";

const BAR_MS = 4 * 3600 * 1000;
const CACHE_MS = 5 * 60 * 1000;
// 4h 主帳 engine_init 的 bar_open_utc（feed recent_events 有則以 feed 為準）
const DEFAULT_FORWARD_INIT_BAR = "2026-12-26T20:00:00Z";

const cache = { payload: null, atMs: 0, inflight: null };

// ---------------------------------------------------------------------------
// 新聞分／硬事件快照（伺服器記憶體，重啟或縮到 0 會清空；只作歸因參考）
// ---------------------------------------------------------------------------
const snapshots = [];
const SNAP_MAX = 7 * 24 * 12; // 約 7 天（5 分鐘一筆）

const isTwitterHard = (e) => {
  const src = String(e?.source || "").trim().toLowerCase();
  const url = String(e?.url || "").toLowerCase();
  return ["twitter", "x", "x.com", "twitter.com"].includes(src) || url.includes("://x.com/") || url.includes("://twitter.com/");
};
const isOldCaseHard = (e) =>
  /biggest stories|year in review|annual review|before (a |the )?(separate|another|different) group (stole|hacked|drained)|separate group stole|before (its|the|a) \$?[\d.,]+ ?(billion|million|b|m)? ?(hack|breach|theft)|回顧|年度盤點|調查報導|舊案/i.test(
    String(e?.title || "")
  );
const tpeDate = (ms) => new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Taipei" }).format(new Date(ms));

export function activeHardEvents(feed, atMs = Date.now()) {
  const list = Array.isArray(feed?.scores?.hard_events) ? feed.scores.hard_events : [];
  const today = tpeDate(atMs);
  return list.filter((e) => {
    const t = Date.parse(e.published_at_utc || e.published_at || e.detected_at_utc || e.detected_at || "");
    if (!Number.isFinite(t) || tpeDate(t) !== today) return false;
    if (isTwitterHard(e) || isOldCaseHard(e)) return false;
    const imp = String(e.importance || e.level || "high").toLowerCase();
    return imp === "high";
  });
}

export function recordFeedSnapshot(feed) {
  const gen = Date.parse(feed?.scores?.generated_at_utc || feed?.generated_at_utc || "");
  if (!Number.isFinite(gen)) return;
  if (snapshots.length && snapshots[snapshots.length - 1].t === gen) return;
  const hard = activeHardEvents(feed, gen);
  snapshots.push({
    t: gen,
    news: Number.isFinite(Number(feed?.scores?.news_smoothed)) ? Number(feed.scores.news_smoothed) : null,
    hard: hard.map((e) => ({ title: String(e.title || "").slice(0, 120), dir: e.hard_event_direction || e.direction || "bearish" })),
  });
  if (snapshots.length > SNAP_MAX) snapshots.splice(0, snapshots.length - SNAP_MAX);
}

function snapshotAt(ms, toleranceMs = 30 * 60 * 1000) {
  let best = null;
  for (const s of snapshots) {
    if (s.t <= ms && ms - s.t <= toleranceMs && (!best || s.t > best.t)) best = s;
  }
  return best;
}

// feed 事件若帶進場時新聞分（建議 Muse 於 entry 事件加 news_smoothed_at_signal），優先採用
function newsFromFeedEvents(feed, signalBarUtc) {
  const evs = Array.isArray(feed?.recent_events) ? feed.recent_events : [];
  const sigMs = Date.parse(signalBarUtc);
  for (const ev of evs) {
    if (!/entry/.test(String(ev.event || ""))) continue;
    const bar = Date.parse(ev.bar_open_utc || ev.signal_bar_utc || "");
    if (bar !== sigMs) continue;
    for (const k of ["news_smoothed_at_signal", "news_at_entry", "news_smoothed"]) {
      if (Number.isFinite(Number(ev[k])) && ev[k] !== null) return { value: Number(ev[k]), source: `feed.recent_events.${k}` };
    }
  }
  return null;
}

// ---------------------------------------------------------------------------
// K 線
// ---------------------------------------------------------------------------
async function fetchJson(url, ms = 10000) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), ms);
  try {
    const r = await fetch(url, { signal: ctl.signal, headers: { Accept: "application/json" } });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return await r.json();
  } finally {
    clearTimeout(timer);
  }
}

async function fetchBars() {
  const now = Date.now();
  try {
    const raw = await fetchJson("https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=4h&limit=1000");
    if (!Array.isArray(raw)) throw new Error("bad payload");
    const bars = raw.filter((r) => Number(r[6]) < now).map((r) => ({ t: Number(r[0]), o: +r[1], h: +r[2], l: +r[3], c: +r[4], v: +r[5] }));
    if (bars.length < 200) throw new Error("too few bars");
    return { bars, source: "binance_vision" };
  } catch (errBinance) {
    // OKX 4H 備援（與引擎相同順序）；量能單位不同，過濾統計僅供參考
    const out = [];
    let after = "";
    for (let page = 0; page < 10; page++) {
      const j = await fetchJson(`https://www.okx.com/api/v5/market/history-candles?instId=BTC-USDT&bar=4H&limit=100${after ? `&after=${after}` : ""}`);
      const rows = Array.isArray(j?.data) ? j.data : [];
      if (!rows.length) break;
      for (const r of rows) if (r[8] === "1") out.push({ t: Number(r[0]), o: +r[1], h: +r[2], l: +r[3], c: +r[4], v: +r[5] });
      after = rows[rows.length - 1][0];
    }
    out.sort((a, b) => a.t - b.t);
    if (out.length < 200) throw new Error(`binance: ${errBinance.message}; okx: too few bars`);
    return { bars: out, source: "okx_fallback" };
  }
}

// ---------------------------------------------------------------------------
// 彙整
// ---------------------------------------------------------------------------
function attribute(trades, ledgerMain, ledgerRisk, opts) {
  return trades.map((t, k) => {
    const stopDist = (PARAMS.hsAtr * t.atr_signal) / t.entry_px;
    const sigCloseMs = Date.parse(t.signal_bar_utc) + BAR_MS;
    let news = opts.feed ? newsFromFeedEvents(opts.feed, t.signal_bar_utc) : null;
    if (!news && opts.useSnapshots) {
      const s = snapshotAt(sigCloseMs);
      if (s && s.news != null) news = { value: s.news, source: "server_snapshot" };
    }
    const newsAligned = news ? (news.value * t.dir > 0.5 ? "same" : news.value * t.dir < -0.5 ? "against" : "neutral") : null;
    return {
      n: k + 1,
      dir: t.dir,
      signal_bar_utc: t.signal_bar_utc,
      entry_bar_utc: t.entry_bar_utc,
      exit_bar_utc: t.exit_bar_utc,
      entry_px: t.entry_px,
      exit_px: t.exit_px,
      exit_bar_utc: t.exit_bar_utc,
      hard_stop: t.hard_stop,
      atr_signal: t.atr_signal,
      exit_reason: t.exit_reason,
      bars_held: t.bars_held,
      notional_frac: t.notional_frac,
      gross_ret: round(t.gross_ret, 5),
      net_ret: round(ledgerMain.rows[k].net_ret, 5),
      pnl_usdt: round(ledgerMain.rows[k].pnl_usdt, 2),
      r_mult: round(t.gross_ret / stopDist, 2),
      mfe_ret: round(t.mfe_ret, 5),
      mae_ret: round(t.mae_ret, 5),
      // 單筆捕捉率 = 實現漲跌 ÷ 持倉期間最大有利漲跌（MFE）；MFE < 0.5R 時比值無意義，不顯示
      capture: t.mfe_ret >= 0.5 * stopDist ? round(t.gross_ret / t.mfe_ret, 3) : null,
      mfe_r: round(t.mfe_ret / stopDist, 2),
      quality: t.quality,
      news_at_signal: news ? { value: round(news.value, 2), source: news.source, aligned: newsAligned } : null,
      risk_mult: ledgerRisk ? round(ledgerRisk.rows[k].mult, 3) : null,
      risk_reasons: ledgerRisk ? ledgerRisk.rows[k].reasons : [],
      risk_pnl_usdt: ledgerRisk ? round(ledgerRisk.rows[k].pnl_usdt, 2) : null,
    };
  });
}

function groupStats(rows, keyFn) {
  const g = {};
  for (const r of rows) {
    const k = keyFn(r);
    if (k == null) continue;
    g[k] ||= { n: 0, wins: 0, sumR: 0, sumPnl: 0, sumGross: 0, sumMfe: 0 };
    g[k].n++;
    if (r.net_ret > 0) g[k].wins++;
    g[k].sumR += r.r_mult ?? 0;
    g[k].sumPnl += r.pnl_usdt ?? 0;
    g[k].sumGross += r.gross_ret ?? 0;
    g[k].sumMfe += r.mfe_ret ?? 0;
  }
  const out = {};
  for (const [k, v] of Object.entries(g)) {
    out[k] = {
      n: v.n,
      win_rate: round(v.wins / v.n, 3),
      avg_r: round(v.sumR / v.n, 2),
      sum_pnl_usdt: round(v.sumPnl, 2),
      // 捕捉率彙總 = Σ實現漲跌 ÷ ΣMFE（避免小 MFE 的單筆比值爆量）
      capture_agg: v.sumMfe > 0 ? round(v.sumGross / v.sumMfe, 3) : null,
    };
  }
  return out;
}

function riskMultFactory({ useHardEvents }) {
  return (t, { streak }) => {
    const reasons = [];
    let mult = 1;
    const s = streakScale(streak);
    if (s < 1) {
      mult *= s;
      reasons.push(`連虧${streak}筆×${s}`);
    }
    const v = volScale(t.quality?.atr_ratio);
    if (v < 1) {
      mult *= v;
      reasons.push(`波動ATR%比${t.quality.atr_ratio}×${round(v, 2)}`);
    }
    if (useHardEvents) {
      const snap = snapshotAt(Date.parse(t.signal_bar_utc) + BAR_MS);
      if (snap && snap.hard.length) {
        mult = 0;
        reasons.push(`硬事件禁開新倉（${snap.hard.length}則）`);
      }
    }
    return { mult, reasons };
  };
}

// ---------------------------------------------------------------------------
// 反事實帳本（2026-12-28 使用者同意改善提案 3；純記錄、不干擾主帳）
// 訊號母體 = 主帳規則（複製引擎）實際產生的前瞻訊號；逐筆判定影子風控閘門
// 與訊號品質過濾「若已套用」會不會擋下／縮減它，被擋訊號的假設結果即該筆
// 主帳規則的進出場（次根開盤、2ATR 硬停損盤中、2.5ATR 移停＋1.5ATR/60%
// 鎖定、成本 0.07%/邊、risk 1% notional≤1，與主帳同口徑）。
// 類別可重疊（一筆可同時被過濾淘汰又被硬事件禁開），各類別分別計數，
// 另計不重複總數。硬事件判定需訊號根收盤時的伺服器快照；快照缺失（伺服器
// 重啟前）標 unknown、不臆測為擋下。累積 ≥10 筆（完成交易）才標 ready
// 可比較期望值；未滿只顯示累積進度、不下結論。
// 本帳本由 K 線重播確定性重建（重啟不遺失，窗口 1000 根 4h）；Muse 端
// feed_export 另將條目歸檔至 counterfactual_archive.json 長期保存。
// ---------------------------------------------------------------------------
export const COUNTERFACTUAL_MIN_N = 10;

function cfSummary(entries) {
  const done = entries.filter((e) => e.status === "closed");
  const n = done.length;
  const wins = done.filter((e) => e.net_ret > 0).length;
  const sumPnl = done.reduce((a, e) => a + (e.pnl_usdt ?? 0), 0);
  const sumBlocked = done.reduce((a, e) => a + (e.blocked_pnl_usdt ?? e.pnl_usdt ?? 0), 0);
  const caps = done.filter((e) => e.capture != null);
  return {
    n_closed: n,
    n_open: entries.length - n,
    wins,
    win_rate: n ? round(wins / n, 3) : null,
    expectancy_usdt: n ? round(sumPnl / n, 2) : null, // 每筆平均假設損益（主帳倉位）
    expectancy_net_ret: n ? round(done.reduce((a, e) => a + e.net_ret, 0) / n, 5) : null,
    sum_pnl_usdt: round(sumPnl, 2),
    sum_blocked_pnl_usdt: round(sumBlocked, 2), // 被擋份額的假設損益（縮倉只計被縮掉的部分）
    avg_capture: caps.length ? round(caps.reduce((a, e) => a + e.capture, 0) / caps.length, 3) : null,
    ready: n >= COUNTERFACTUAL_MIN_N,
    progress: `${Math.min(n, COUNTERFACTUAL_MIN_N)}/${COUNTERFACTUAL_MIN_N}`,
  };
}

export function buildCounterfactual(rows, open, pendingEntry, opts = {}) {
  const entries = [];
  let hardUnknown = 0;
  const classify = (quality, riskMult, riskReasons) => {
    const cats = [];
    if (quality && quality.filter_pass === false) cats.push("filter_rejected");
    if (riskMult === 0) cats.push("risk_blocked");
    else if (riskMult != null && riskMult < 1) cats.push("risk_reduced");
    return cats;
  };
  for (const r of rows) {
    const cats = classify(r.quality, r.risk_mult, r.risk_reasons);
    if (opts.useHardEvents && !(r.risk_reasons || []).some((x) => x.includes("硬事件"))) {
      // 無快照時 riskMultFactory 不會加硬事件理由；以 snapshot 存在與否區分 unknown
      if (!snapshotAt(Date.parse(r.signal_bar_utc) + BAR_MS)) hardUnknown++;
    }
    if (!cats.length) continue;
    entries.push({
      id: `${r.signal_bar_utc}|${r.dir}`,
      status: "closed",
      categories: cats,
      reasons: [
        ...(r.quality?.filter_pass === false
          ? [`訊號過濾淘汰（量能 ${r.quality.vol_ratio ?? "—"}x、寬度百分位 ${r.quality.bw_pct ?? "—"}，需 ≥1.2x 且 ≤80%）`]
          : []),
        ...(r.risk_reasons || []),
      ],
      dir: r.dir,
      signal_bar_utc: r.signal_bar_utc,
      entry_bar_utc: r.entry_bar_utc,
      exit_bar_utc: r.exit_bar_utc,
      entry_px: r.entry_px,
      exit_px: r.exit_px,
      exit_reason: r.exit_reason,
      bars_held: r.bars_held,
      notional_frac: r.notional_frac,
      risk_mult: r.risk_mult,
      gross_ret: r.gross_ret,
      net_ret: r.net_ret,
      pnl_usdt: r.pnl_usdt,
      // 被擋份額：全擋=全部；縮倉=被縮掉的 (1-mult) 份額
      blocked_pnl_usdt: round((r.pnl_usdt ?? 0) * (1 - (r.risk_mult ?? 1) * (cats.includes("filter_rejected") ? 0 : 1)), 2),
      r_mult: r.r_mult,
      mfe_ret: r.mfe_ret,
      capture: r.capture,
      quality: r.quality,
      news_at_signal: r.news_at_signal,
    });
  }
  // 持倉中／待進場訊號若會被擋，先入帳（status open/pending，結算後轉 closed）
  const live = open
    ? { status: "open", dir: open.dir, quality: open.quality, entry_px: open.entry_px, mark_px: open.mark_px, unreal_ret: round(open.unreal_ret, 5), signal_bar_utc: null }
    : pendingEntry
      ? { status: "pending_entry", dir: pendingEntry.dir, quality: pendingEntry.quality, entry_px: null, mark_px: null, unreal_ret: null, signal_bar_utc: opts.lastBarUtc || null }
      : null;
  if (live) {
    const streak = rows.length && rows[rows.length - 1].net_ret <= 0
      ? (() => { let s = 0; for (let i = rows.length - 1; i >= 0 && rows[i].net_ret <= 0; i--) s++; return s; })()
      : 0;
    let mult = streakScale(streak) * volScale(live.quality?.atr_ratio);
    const reasons = [];
    if (streakScale(streak) < 1) reasons.push(`連虧${streak}筆×${streakScale(streak)}`);
    if (volScale(live.quality?.atr_ratio) < 1) reasons.push(`波動ATR%比${live.quality.atr_ratio}×${round(volScale(live.quality.atr_ratio), 2)}`);
    if (opts.useHardEvents && opts.hardActiveNow) { mult = 0; reasons.push("硬事件禁開新倉（目前活躍）"); }
    const cats = classify(live.quality, round(mult, 3), reasons);
    if (cats.length) {
      entries.push({
        id: `live|${live.status}|${live.dir}|${live.entry_px ?? live.signal_bar_utc ?? ""}`,
        status: live.status,
        categories: cats,
        reasons: [
          ...(live.quality?.filter_pass === false ? ["訊號過濾淘汰"] : []),
          ...reasons,
        ],
        dir: live.dir,
        signal_bar_utc: live.signal_bar_utc,
        entry_px: live.entry_px,
        mark_px: live.mark_px,
        unreal_ret: live.unreal_ret,
        risk_mult: round(mult, 3),
        quality: live.quality,
      });
    }
  }
  const byCat = {};
  for (const c of ["filter_rejected", "risk_blocked", "risk_reduced"]) {
    byCat[c] = cfSummary(entries.filter((e) => e.categories.includes(c)));
  }
  const taken = rows.filter((r) => r.quality?.filter_pass && (r.risk_mult ?? 1) >= 1);
  return {
    design:
      "反事實帳本（影子記錄、不干擾主帳）：主帳規則前瞻訊號若被訊號品質過濾淘汰、風控硬事件禁開或連虧/波動縮倉，記錄其假設進出場、淨報酬與峰值捕獲率（與主帳同口徑：次根開盤、2ATR硬停損盤中、2.5ATR移停+1.5ATR/60%鎖定、成本0.07%/邊）；類別可重疊；硬事件需訊號時快照，缺失標unknown不臆測；完成≥10筆才比較期望值",
    since: "2026-12-28",
    min_n: COUNTERFACTUAL_MIN_N,
    hard_event_unknown_signals: hardUnknown,
    summary: cfSummary(entries),
    by_category: byCat,
    // 對照組：未被擋（過濾通過且風控未縮減）的主帳完成交易期望值
    taken_reference: cfSummary(taken.map((r) => ({ status: "closed", net_ret: r.net_ret, pnl_usdt: r.pnl_usdt, capture: r.capture }))),
    entries: [...entries].reverse(),
  };
}

function section(bars, ind, startIdx, opts) {
  const main = replay(bars, ind, { startIdx });
  const filt = replay(bars, ind, { startIdx, entryFilter: (q) => q.filter_pass });
  const lMain = ledger(main.trades);
  const lRisk = ledger(main.trades, riskMultFactory({ useHardEvents: opts.useHardEvents }));
  const lFilt = ledger(filt.trades);
  const rows = attribute(main.trades, lMain, lRisk, opts);
  const sumMfe = rows.reduce((a, r) => a + (r.mfe_ret ?? 0), 0);
  const sumGross = rows.reduce((a, r) => a + (r.gross_ret ?? 0), 0);
  const avgR = rows.length ? rows.reduce((a, r) => a + (r.r_mult ?? 0), 0) / rows.length : null;
  return {
    start_bar_utc: bars[Math.max(startIdx, PARAMS.lookback)] ? iso(bars[Math.max(startIdx, PARAMS.lookback)].t) : null,
    end_bar_utc: iso(bars[bars.length - 1].t),
    bars: bars.length - Math.max(startIdx, PARAMS.lookback),
    main: { ...lMain.summary, avg_r: round(avgR, 2), capture_agg: sumMfe > 0 ? round(sumGross / sumMfe, 3) : null },
    risk_shadow: lRisk.summary,
    filter_shadow: {
      ...lFilt.summary,
      signals_total: filt.signals.length,
      signals_rejected: filt.signals.filter((s) => !s.taken).length,
    },
    filter_subset: groupStats(rows, (r) => (r.quality?.filter_pass ? "pass" : "reject")),
    by_grade: groupStats(rows, (r) => r.quality?.grade),
    by_exit: groupStats(rows, (r) => r.exit_reason),
    by_dir: groupStats(rows, (r) => (r.dir === 1 ? "long" : "short")),
    by_news: groupStats(rows, (r) => r.news_at_signal?.aligned ?? null),
    trades_total: rows.length,
    trades: rows.slice(-(opts.maxRows || 50)).reverse(),
    open: main.open ? { ...main.open, _sigIdx: undefined } : null,
    pending_entry: main.pending_entry,
    recent_signals: main.signals.slice(-10).reverse(),
    counterfactual: opts.counterfactual
      ? buildCounterfactual(rows, main.open, main.pending_entry, {
          useHardEvents: opts.useHardEvents,
          hardActiveNow: Boolean(opts.hardActiveNow),
          lastBarUtc: iso(bars[bars.length - 1].t),
        })
      : null,
  };
}

async function build(feed) {
  const { bars, source } = await fetchBars();
  const ind = computeIndicators(bars);
  const last = bars.length - 1;

  // 前瞻影子：自 4h 主帳 engine_init 之後的 K 棒起算（與主帳同起點）
  const initEv = (feed?.recent_events || []).find((e) => e.event === "engine_init" && e.tf === "4h");
  const initBarMs = Date.parse(initEv?.bar_open_utc || DEFAULT_FORWARD_INIT_BAR);
  let fwdStart = bars.findIndex((b) => b.t > initBarMs);
  if (fwdStart < 0) fwdStart = bars.length;
  const forward = section(bars, ind, fwdStart, {
    feed, useSnapshots: true, useHardEvents: true, maxRows: 50,
    counterfactual: true, hardActiveNow: activeHardEvents(feed).length > 0,
  });
  const feedTrades = Number(feed?.engine?.stats?.trades);
  forward.reconcile = {
    replica_trades: forward.trades_total,
    replica_open_dir: forward.open?.dir ?? 0,
    feed_trades: Number.isFinite(feedTrades) ? feedTrades : null,
    feed_open_dir: feed?.engine?.position?.dir ?? 0,
    match: Number.isFinite(feedTrades) ? feedTrades === forward.trades_total && (feed?.engine?.position?.dir ?? 0) === (forward.open?.dir ?? 0) : null,
  };

  // 歷史重播參考（樣本內，只用來檢查邏輯與歸因格式，不構成績效證明）
  const history = section(bars, ind, PARAMS.lookback, { feed: null, useSnapshots: false, useHardEvents: false, maxRows: 30 });

  // 即時風控閘門（若下一根收盤出現訊號，影子會怎麼處理）
  const streak = Number(feed?.engine?.stats?.cur_losing_streak) || 0;
  const hard = activeHardEvents(feed);
  const sMult = streakScale(streak);
  const vMult = volScale(ind.atrRatio[last]);
  const block = RISK_RULE.hard_event_block && hard.length > 0;
  const qLong = signalQuality(ind, last, 1);
  const liveGate = {
    last_closed_bar_utc: iso(bars[last].t),
    next_close_utc: iso(bars[last].t + 2 * BAR_MS),
    cur_losing_streak: streak,
    streak_mult: sMult,
    atr_ratio: round(ind.atrRatio[last], 3),
    atr_pct: round(ind.atrPct[last], 5),
    vol_mult: round(vMult, 3),
    hard_events_active: hard.map((e) => ({ title: String(e.title || "").slice(0, 120), dir: e.hard_event_direction || e.direction || "bearish" })),
    block_new_entries: block,
    combined_mult: block ? 0 : round(sMult * vMult, 3),
    bar_vol_ratio: qLong.vol_ratio,
    bar_bw_pct: qLong.bw_pct,
    bar_bw: qLong.bw,
    filter_would_pass_now: qLong.filter_pass,
  };

  const fb = feed?.engine?.bollinger || {};
  const indicatorCheck = {
    bar_utc: iso(bars[last].t),
    computed: { upper: round(ind.upper[last], 2), mid: round(ind.mid[last], 2), lower: round(ind.lower[last], 2), atr14: round(ind.atr[last], 2) },
    feed: { upper: fb.upper ?? null, mid: fb.mid ?? null, lower: fb.lower ?? null, atr14: fb.atr14 ?? null },
  };
  indicatorCheck.match = ["upper", "mid", "lower", "atr14"].every(
    (k) => Number.isFinite(indicatorCheck.feed[k]) && Math.abs(indicatorCheck.feed[k] - indicatorCheck.computed[k]) <= 0.02
  );

  return {
    ok: true,
    mode: "paper_shadow_only",
    generated_at_utc: new Date().toISOString(),
    data_source: source,
    bars_loaded: bars.length,
    params: PARAMS,
    filter_rule: FILTER_RULE,
    risk_rule: RISK_RULE,
    indicator_check: indicatorCheck,
    // 首屏圖表序列：最近 72 根已收盤 4h K 棒＋布林軌（與複製引擎同口徑；
    // 最新一根軌道應與 feed.engine.bollinger 一致，indicator_check 對帳）
    chart: {
      interval: "4h",
      source,
      bars: bars.slice(-72).map((b, k) => {
        const i = bars.length - 72 + k;
        return {
          t_utc: iso(b.t), o: round(b.o, 2), h: round(b.h, 2), l: round(b.l, 2), c: round(b.c, 2),
          upper: round(ind.upper[i], 2), mid: round(ind.mid[i], 2), lower: round(ind.lower[i], 2),
        };
      }),
    },
    live_gate: liveGate,
    forward,
    history,
    snapshots: { count: snapshots.length, since_utc: snapshots.length ? iso(snapshots[0].t) : null },
    disclaimer:
      "影子計算：以公開 4h K 線複製主引擎口徑，只做歸因與假設風控／過濾對照，不套用主帳、不下單、不保證獲利；與主帳不一致時以主帳（feed）為準。歷史重播為樣本內，不構成績效證明。",
  };
}

export async function getQuant(feedProvider, force = false) {
  const now = Date.now();
  if (!force && cache.payload && now - cache.atMs < CACHE_MS) return { ...cache.payload, cached: true };
  if (cache.inflight) return cache.inflight;
  cache.inflight = (async () => {
    try {
      const feed = await feedProvider();
      if (feed) recordFeedSnapshot(feed);
      const payload = await build(feed);
      cache.payload = payload;
      cache.atMs = Date.now();
      return { ...payload, cached: false };
    } catch (err) {
      if (cache.payload) return { ...cache.payload, cached: true, stale: true, error: err?.message || String(err) };
      return { ok: false, error: err?.message || String(err) };
    } finally {
      cache.inflight = null;
    }
  })();
  return cache.inflight;
}
