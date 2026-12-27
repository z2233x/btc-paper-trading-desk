/**
 * 影子量化模組（紙上、只讀、不下單、不改主帳）— 2026-12-27
 *
 * 用公開 4h K 線「複製」主引擎口徑（NOTES_ANTIGRAVITY.md 第 1 節），只用來做：
 *   1) 績效歸因：每筆交易的訊號品質、進場時新聞分、MFE 捕捉率、R 倍數、出場原因
 *   2) 風控影子：連虧降倉／波動縮倉／硬事件禁開新倉（只算假設倉位，不套用主帳）
 *   3) 訊號品質影子驗證：布林寬度＋量能過濾（預先登記門檻，不調參）
 * 主帳以 Muse 引擎 feed 為準；本模組數字與主帳不一致時以主帳為準。
 *
 * 複製口徑：
 *   - BB20,2 母體標準差；收盤「嚴格穿越」（前一根收盤在軌內、本根收盤在軌外），次根開盤成交
 *   - 冷卻：訊號根 ≥ 出場根 + 2（出場根 = 出場成交所在 K 棒）
 *   - 硬停損 2×ATR14（訊號根 ATR，自成交價起算），盤中觸價；跳空穿越用開盤價
 *   - 移動停利 2.5×ATR（當根 ATR）自極值收盤起算；峰值浮盈 ≥ 1.5×ATR(訊號根) 啟動
 *     鎖定下限 = 進場 + 峰值浮盈×60%（只進不退）；有效出場線取兩者較有利；
 *     收盤穿越「上一根收盤後的有效出場線」才於次根開盤出場
 *   - 倉位 notional_frac = min(1, 1% / 停損距離%)；成本 0.07%/邊（另記 0.14%/邊）
 *   - ATR14 = Wilder RMA（首值為前 14 根 TR 簡單平均）
 */

export const PARAMS = Object.freeze({
  bbLen: 20,
  bbK: 2,
  atrLen: 14,
  hsAtr: 2,
  trailAtr: 2.5,
  lockAtr: 1.5,
  lockRatio: 0.6,
  riskFrac: 0.01,
  maxNotional: 1.0,
  cost1x: 0.0007,
  cost2x: 0.0014,
  equity0: 10000,
  lookback: 120, // 布林寬度百分位、ATR% 中位數的回看根數
  volLen: 20,
});

// 預先登記（2026-12-27，未用任何回測結果調整；變更須先登記、影子重新累積）
export const FILTER_RULE = Object.freeze({
  id: "bbw_vol_v1",
  registered_at_tpe: "2026-12-27",
  vol_ratio_min: 1.2, // 訊號根量 ÷ 前 20 根均量
  bw_pct_max: 0.8, // 訊號根布林寬度在近 120 根的百分位（避免已過度擴張的追價突破）
  text: "訊號根量能 ≥ 前 20 根均量 1.2 倍，且布林寬度百分位（近 120 根）≤ 80%",
});

export const RISK_RULE = Object.freeze({
  id: "risk_v1",
  registered_at_tpe: "2026-12-27",
  streak_half_at: 2, // 連虧 ≥2 筆 → 倉位 ×0.5
  streak_quarter_at: 4, // 連虧 ≥4 筆 → 倉位 ×0.25
  vol_ratio_ref: "atr_pct / median(atr_pct, 120)",
  vol_floor: 0.5, // 波動縮倉：倍數 = clamp(1 / ATR%比, 0.5, 1)，只縮不放
  hard_event_block: true, // 當日活躍 high 硬事件 → 禁開新倉（不影響既有持倉、硬停損不動）
  text: "連虧≥2筆倉位×0.5、≥4筆×0.25（贏一筆歸零）；ATR%高於近120根中位數時倉位×(中位數/現值)，下限0.5；當日活躍高等級硬事件禁開新倉",
});

// ---------------------------------------------------------------------------
// 指標
// ---------------------------------------------------------------------------
export function computeIndicators(bars, p = PARAMS) {
  const n = bars.length;
  const mid = new Array(n).fill(NaN);
  const upper = new Array(n).fill(NaN);
  const lower = new Array(n).fill(NaN);
  const bw = new Array(n).fill(NaN);
  const atr = new Array(n).fill(NaN);
  const volRatio = new Array(n).fill(NaN);
  const bwPct = new Array(n).fill(NaN);
  const atrPct = new Array(n).fill(NaN);
  const atrRatio = new Array(n).fill(NaN);

  for (let i = p.bbLen - 1; i < n; i++) {
    let s = 0;
    for (let j = i - p.bbLen + 1; j <= i; j++) s += bars[j].c;
    const m = s / p.bbLen;
    let v = 0;
    for (let j = i - p.bbLen + 1; j <= i; j++) v += (bars[j].c - m) ** 2;
    const sd = Math.sqrt(v / p.bbLen); // 母體標準差
    mid[i] = m;
    upper[i] = m + p.bbK * sd;
    lower[i] = m - p.bbK * sd;
    bw[i] = (upper[i] - lower[i]) / m;
  }

  const tr = bars.map((b, i) =>
    i === 0 ? b.h - b.l : Math.max(b.h - b.l, Math.abs(b.h - bars[i - 1].c), Math.abs(b.l - bars[i - 1].c))
  );
  if (n > p.atrLen) {
    let s = 0;
    for (let j = 1; j <= p.atrLen; j++) s += tr[j];
    atr[p.atrLen] = s / p.atrLen;
    for (let i = p.atrLen + 1; i < n; i++) atr[i] = (atr[i - 1] * (p.atrLen - 1) + tr[i]) / p.atrLen;
  }

  for (let i = 0; i < n; i++) {
    if (Number.isFinite(atr[i])) atrPct[i] = atr[i] / bars[i].c;
    if (i >= p.volLen) {
      let s = 0;
      for (let j = i - p.volLen; j < i; j++) s += bars[j].v;
      const avg = s / p.volLen;
      volRatio[i] = avg > 0 ? bars[i].v / avg : NaN;
    }
    if (i >= p.lookback - 1) {
      const win = bw.slice(i - p.lookback + 1, i + 1);
      if (win.every(Number.isFinite)) bwPct[i] = win.filter((x) => x <= bw[i]).length / win.length;
      const aw = atrPct.slice(i - p.lookback + 1, i + 1);
      if (aw.every(Number.isFinite)) {
        const med = median(aw);
        atrRatio[i] = med > 0 ? atrPct[i] / med : NaN;
      }
    }
  }
  return { mid, upper, lower, bw, atr, volRatio, bwPct, atrPct, atrRatio };
}

function median(arr) {
  const s = [...arr].sort((a, b) => a - b);
  const k = s.length >> 1;
  return s.length % 2 ? s[k] : (s[k - 1] + s[k]) / 2;
}

export function signalQuality(ind, i, dir) {
  const volRatio = ind.volRatio[i];
  const bwPct = ind.bwPct[i];
  const band = dir === 1 ? ind.upper[i] : ind.lower[i];
  const passVol = Number.isFinite(volRatio) && volRatio >= FILTER_RULE.vol_ratio_min;
  const passBw = Number.isFinite(bwPct) && bwPct <= FILTER_RULE.bw_pct_max;
  const passes = passVol && passBw;
  return {
    vol_ratio: round(volRatio, 3),
    bw: round(ind.bw[i], 5),
    bw_pct: round(bwPct, 3),
    atr_ratio: round(ind.atrRatio[i], 3),
    band_px: round(band, 2),
    pass_vol: passVol,
    pass_bw: passBw,
    filter_pass: passes,
    grade: passVol && passBw ? "A" : passVol || passBw ? "B" : "C",
  };
}

export function volScale(atrRatio) {
  if (!Number.isFinite(atrRatio) || atrRatio <= 1) return 1;
  return Math.max(RISK_RULE.vol_floor, Math.min(1, 1 / atrRatio));
}

export function streakScale(streak) {
  if (streak >= RISK_RULE.streak_quarter_at) return 0.25;
  if (streak >= RISK_RULE.streak_half_at) return 0.5;
  return 1;
}

// ---------------------------------------------------------------------------
// 重播（單一持倉）
// opts.startIdx：最早允許的訊號根；opts.entryFilter(q) → boolean（影子過濾）
// ---------------------------------------------------------------------------
export function replay(bars, ind, opts = {}) {
  const p = PARAMS;
  const startIdx = Math.max(opts.startIdx ?? 0, p.lookback);
  const filter = opts.entryFilter || null;
  const trades = [];
  const signals = [];
  let pos = null;
  let pendingEntry = null;
  let pendingExit = null;
  let lastExitBar = -Infinity;

  const closeTrade = (i, px, reason) => {
    const gross = pos.dir * (px / pos.entry - 1);
    trades.push({
      dir: pos.dir,
      signal_bar_utc: iso(bars[pos.sigIdx].t),
      entry_bar_utc: iso(bars[pos.entryIdx].t),
      exit_bar_utc: iso(bars[i].t),
      entry_px: round(pos.entry, 2),
      exit_px: round(px, 2),
      hard_stop: round(pos.hs, 2),
      atr_signal: round(pos.atrS, 2),
      notional_frac: round(pos.nf, 4),
      exit_reason: reason,
      bars_held: i - pos.entryIdx + 1,
      gross_ret: gross,
      mfe_ret: Math.max(0, pos.dir * (pos.best / pos.entry - 1)),
      mae_ret: Math.min(0, pos.dir * (pos.worst / pos.entry - 1)),
      peak_close_ret: Math.max(0, pos.peakProfit / pos.entry),
      quality: pos.quality,
      _sigIdx: pos.sigIdx,
    });
    lastExitBar = i;
    pos = null;
  };

  for (let i = 1; i < bars.length; i++) {
    const b = bars[i];
    if (pendingEntry && !pos) {
      const { dir, sigIdx, quality } = pendingEntry;
      const atrS = ind.atr[sigIdx];
      const entry = b.o;
      const stopDist = (p.hsAtr * atrS) / entry;
      pos = {
        dir,
        sigIdx,
        entryIdx: i,
        entry,
        atrS,
        hs: entry - dir * p.hsAtr * atrS,
        nf: Math.min(p.maxNotional, p.riskFrac / stopDist),
        extreme: entry,
        peakProfit: 0,
        line: null,
        binding: "trail",
        best: entry,
        worst: entry,
        quality,
      };
      pendingEntry = null;
    }
    if (pendingExit && pos) {
      pos.best = pos.dir === 1 ? Math.max(pos.best, b.o) : Math.min(pos.best, b.o);
      pos.worst = pos.dir === 1 ? Math.min(pos.worst, b.o) : Math.max(pos.worst, b.o);
      closeTrade(i, b.o, pendingExit);
      pendingExit = null;
    }
    if (pos) {
      // 盤中硬停損（先於收盤規則）
      const gap = pos.dir === 1 ? b.o <= pos.hs : b.o >= pos.hs;
      const touch = pos.dir === 1 ? b.l <= pos.hs : b.h >= pos.hs;
      if (gap || touch) {
        const px = gap ? b.o : pos.hs;
        pos.best = pos.dir === 1 ? Math.max(pos.best, gap ? b.o : b.h) : Math.min(pos.best, gap ? b.o : b.l);
        pos.worst = px;
        closeTrade(i, px, "hard_stop");
      }
    }
    if (pos) {
      pos.best = pos.dir === 1 ? Math.max(pos.best, b.h) : Math.min(pos.best, b.l);
      pos.worst = pos.dir === 1 ? Math.min(pos.worst, b.l) : Math.max(pos.worst, b.h);
      // 收盤確認：對照上一根收盤後的有效出場線
      if (pos.line != null && (pos.dir === 1 ? b.c < pos.line : b.c > pos.line)) {
        pendingExit = pos.binding;
      }
      // 更新極值與有效出場線
      pos.extreme = pos.dir === 1 ? Math.max(pos.extreme, b.c) : Math.min(pos.extreme, b.c);
      pos.peakProfit = Math.max(pos.peakProfit, pos.dir * (pos.extreme - pos.entry));
      const trail = pos.extreme - pos.dir * p.trailAtr * ind.atr[i];
      let line = trail;
      let binding = "trail";
      if (pos.peakProfit >= p.lockAtr * pos.atrS) {
        const floor = pos.entry + pos.dir * pos.peakProfit * p.lockRatio;
        pos.floor = pos.floor == null ? floor : pos.dir === 1 ? Math.max(pos.floor, floor) : Math.min(pos.floor, floor);
        if (pos.dir === 1 ? pos.floor > trail : pos.floor < trail) {
          line = pos.floor;
          binding = "peak_lock";
        }
      }
      pos.line = line;
      pos.binding = binding;
      pos.trailBase = trail;
    }
    // 空手才看訊號（嚴格穿越 + 冷卻）
    if (!pos && !pendingEntry && i >= startIdx && i >= lastExitBar + 2) {
      const pc = bars[i - 1].c;
      const inside = pc >= ind.lower[i - 1] && pc <= ind.upper[i - 1];
      let dir = 0;
      if (inside && b.c > ind.upper[i]) dir = 1;
      else if (inside && b.c < ind.lower[i]) dir = -1;
      if (dir && Number.isFinite(ind.atr[i])) {
        const quality = signalQuality(ind, i, dir);
        const taken = filter ? Boolean(filter(quality)) : true;
        signals.push({ bar_utc: iso(b.t), dir, close: round(b.c, 2), taken, quality });
        if (taken) pendingEntry = { dir, sigIdx: i, quality };
      }
    }
  }

  const last = bars.length - 1;
  const open = pos
    ? {
        dir: pos.dir,
        entry_bar_utc: iso(bars[pos.entryIdx].t),
        entry_px: round(pos.entry, 2),
        hard_stop: round(pos.hs, 2),
        trail_px: round(pos.line, 2),
        trail_px_base: round(pos.trailBase, 2),
        lock_floor: pos.floor == null ? null : round(pos.floor, 2),
        exit_binding: pos.binding,
        notional_frac: round(pos.nf, 4),
        mark_px: round(bars[last].c, 2),
        unreal_ret: pos.dir * (bars[last].c / pos.entry - 1),
        mfe_ret: Math.max(0, pos.dir * (pos.best / pos.entry - 1)),
        pending_exit: pendingExit,
        quality: pos.quality,
        _sigIdx: pos.sigIdx,
      }
    : null;
  return { trades, signals, open, pending_entry: pendingEntry ? { dir: pendingEntry.dir, quality: pendingEntry.quality } : null };
}

// ---------------------------------------------------------------------------
// 帳本：依序計算權益（可帶每筆倉位倍數 multFn，用於風控影子）
// ---------------------------------------------------------------------------
export function ledger(trades, multFn = null) {
  const p = PARAMS;
  let eq = p.equity0;
  let eq2 = p.equity0;
  let peak = eq;
  let maxDd = 0;
  let streak = 0;
  let wins = 0;
  let taken = 0;
  const rows = trades.map((t, k) => {
    const m = multFn ? multFn(t, { streak, index: k }) : { mult: 1, reasons: [] };
    const mult = m.mult;
    const net = t.notional_frac * mult * (t.gross_ret - 2 * p.cost1x);
    const net2 = t.notional_frac * mult * (t.gross_ret - 2 * p.cost2x);
    const pnl = eq * net;
    eq += pnl;
    eq2 *= 1 + net2;
    peak = Math.max(peak, eq);
    maxDd = Math.min(maxDd, eq / peak - 1);
    // 連虧以「規則原始倉位」的勝負判定（不因縮倉改變訊號本身的勝負）
    const baseNet = t.gross_ret - 2 * p.cost1x;
    if (mult > 0) {
      taken++;
      if (baseNet > 0) wins++;
    }
    streak = baseNet > 0 ? 0 : streak + 1;
    return { mult, reasons: m.reasons, net_ret: net, pnl_usdt: pnl, equity_after: eq };
  });
  return {
    rows,
    summary: {
      trades: taken,
      wins,
      win_rate: taken ? wins / taken : null,
      equity: round(eq, 2),
      equity_cost2: round(eq2, 2),
      total_pnl_usdt: round(eq - p.equity0, 2),
      max_drawdown: maxDd,
    },
  };
}

export function iso(ms) {
  return new Date(ms).toISOString().replace(".000Z", "Z");
}

export function round(v, d) {
  if (!Number.isFinite(v)) return null;
  const f = 10 ** d;
  return Math.round(v * f) / f;
}
