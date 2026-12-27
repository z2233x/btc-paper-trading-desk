/**
 * BTC Paper Trading Desk — news adjustment applied to paper trailing stop; peak-lock shadow comparison retained
 * - Real-time price via direct browser Binance WebSocket:
 *   wss://data-stream.binance.vision/ws/btcusdt@aggTrade
 * - Real feed data from /api/btc-feed (backend proxy to BTC_FEED_URL / GitHub feed branch),
 *   polled every 60 seconds (upstream updates every 15 minutes).
 * - Zero fabricated numbers; all values come strictly from btc_feed.json & Binance WS.
 */

const BINANCE_WS_PRIMARY = "wss://data-stream.binance.vision/ws/btcusdt@aggTrade";
const BINANCE_WS_FALLBACK = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade";
const POLL_SECONDS = 60;

const state = {
  feed: null,
  fetchedAtMs: null,
  stale: false,
  feedError: null,
  feedFetchOk: null, // null=尚未抓取, true=上次抓取成功, false=上次抓取失敗
  lastPriceAtMs: null, // 本機收到最後一筆 WS 成交的時間
  livePrice: null,
  prevPrice: null,
  lastQty: null,
  lastTradeBuyerMaker: null,
  lastTradeMs: null,
  wsStatus: "connecting",
  wsAttempt: 0,
  ws: null,
  countdown: POLL_SECONDS,
  // Track distinct score_update timestamps observed across polls so terminal shows live score updates
  scoreHistory: [],
};

function esc(v) {
  return String(v ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function fmtUsd(v, digits = 2) {
  const n = Number(v);
  if (!Number.isFinite(n)) return "—";
  return (
    "$" +
    n.toLocaleString("en-US", {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    })
  );
}

function fmtSignedUsd(v, digits = 2) {
  const n = Number(v);
  if (!Number.isFinite(n)) return "—";
  const sign = n > 0 ? "+" : n < 0 ? "-" : "";
  return `${sign}${fmtUsd(Math.abs(n), digits)}`;
}

function fmtSignedNum(v, digits = 2) {
  const n = Number(v);
  if (!Number.isFinite(n)) return "—";
  return `${n > 0 ? "+" : ""}${n.toFixed(digits)}`;
}

function fmtPct(v, digits = 2, scale100 = false) {
  const n = Number(v);
  if (!Number.isFinite(n)) return "—";
  const val = scale100 ? n * 100 : n;
  return `${val > 0 ? "+" : ""}${val.toFixed(digits)}%`;
}

function fmtTpe(isoOrMs) {
  if (isoOrMs == null || isoOrMs === "") return "—";
  const d = typeof isoOrMs === "number" ? new Date(isoOrMs) : new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return String(isoOrMs);
  return d.toLocaleString("zh-TW", {
    timeZone: "Asia/Taipei",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

function fmtTpeShort(isoOrMs) {
  if (isoOrMs == null || isoOrMs === "") return "—";
  const d = typeof isoOrMs === "number" ? new Date(isoOrMs) : new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return String(isoOrMs);
  return d.toLocaleString("zh-TW", {
    timeZone: "Asia/Taipei",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

// 與 BTC 空間新聞卡一致的格式（2026-12-27 對齊）：負號用 −、台北時間
function fmtSignedSpace(v, digits = 2) {
  const n = Number(v);
  if (!Number.isFinite(n)) return "無資料";
  return (n > 0 ? "+" : n < 0 ? "−" : "") + Math.abs(n).toFixed(digits);
}
function fmtTpeFull(iso) {
  if (!iso) return "無資料";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "無資料";
  const parts = new Intl.DateTimeFormat("zh-TW", { timeZone: "Asia/Taipei", year:"numeric", month:"2-digit", day:"2-digit", hour:"2-digit", minute:"2-digit", second:"2-digit", hour12:false }).formatToParts(d);
  const g = (k) => parts.find((x) => x.type === k)?.value || "";
  return `${g("year")}/${g("month")}/${g("day")} ${g("hour")}:${g("minute")}:${g("second")}`;
}
function fmtTpeMdHm(iso) {
  if (!iso) return "無資料";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "無資料";
  const parts = new Intl.DateTimeFormat("zh-TW", { timeZone: "Asia/Taipei", month:"numeric", day:"numeric", hour:"2-digit", minute:"2-digit", hour12:false }).formatToParts(d);
  const g = (k) => parts.find((x) => x.type === k)?.value || "";
  return `${g("month")}/${g("day")} ${g("hour")}:${g("minute")}`;
}
function fmtTpeGen(iso) {
  if (!iso) return "無資料";
  const d=new Date(iso); if(Number.isNaN(d.getTime())) return "無資料";
  const parts=new Intl.DateTimeFormat("zh-TW",{timeZone:"Asia/Taipei",year:"numeric",month:"numeric",day:"numeric",hour:"2-digit",minute:"2-digit",hour12:false}).formatToParts(d);
  const g=(k)=>parts.find((x)=>x.type===k)?.value||"";
  return `${g("year")}/${g("month")}/${g("day")} ${g("hour")}:${g("minute")}`;
}
function fmtAgeSpace(iso) {
  const ms = Date.now() - Date.parse(iso || "");
  if (!Number.isFinite(ms) || ms < 60000) return "剛剛";
  const m = Math.floor(ms / 60000);
  return m < 60 ? `${m} 分鐘前` : `${Math.floor(m/60)} 小時 ${m%60} 分前`;
}
// 空間顏色慣例：紅漲綠跌（正分紅、負分綠）
function spaceTone(v) { const n=Number(v); return n>0?"txt-red":n<0?"txt-green":"muted"; }

function scoreTone(score) {
  const n = Number(score);
  if (!Number.isFinite(n)) return "muted";
  if (n >= 0.5) return "txt-green";
  if (n <= -0.5) return "txt-red";
  return "txt-amber";
}

function scoreBarHtml(score) {
  const n = Number(score);
  const clamped = Number.isFinite(n) ? Math.max(-10, Math.min(10, n)) : 0;
  const pct = ((clamped + 10) / 20) * 100;
  const left = clamped >= 0 ? 50 : pct;
  const width = Math.max(1.5, Math.abs(pct - 50));
  const color = clamped >= 0.5 ? "#10b981" : clamped <= -0.5 ? "#f43f5e" : "#f59e0b";
  return `
    <div class="score-track">
      <div class="score-mid"></div>
      <div class="score-fill" style="left:${left.toFixed(1)}%;width:${width.toFixed(1)}%;background:${color};"></div>
    </div>
    <div class="flex justify-between muted mono" style="font-size:10px;margin-top:3px;">
      <span>-10</span><span>0</span><span>+10</span>
    </div>
  `;
}

function updateTaipeiClock() {
  const el = document.getElementById("tpeClock");
  if (el) el.textContent = fmtTpe(Date.now()) + " TPE";
}

// =========================================================================
// Binance WebSocket (Direct Browser Connection: btcusdt@aggTrade)
// =========================================================================
let reconnectTimer = null;

function connectBinanceWs() {
  if (state.ws) {
    try {
      state.ws.close();
    } catch {
      // ignore
    }
  }
  const url = state.wsAttempt % 2 === 0 ? BINANCE_WS_PRIMARY : BINANCE_WS_FALLBACK;
  state.wsStatus = "connecting";
  renderTopStatus();

  let ws;
  try {
    ws = new WebSocket(url);
  } catch {
    scheduleWsReconnect();
    return;
  }
  state.ws = ws;

  ws.onopen = () => {
    state.wsStatus = "connected";
    state.wsAttempt = 0;
    renderTopStatus();
  };

  ws.onmessage = (ev) => {
    try {
      const msg = JSON.parse(ev.data);
      // aggTrade fields: p (price), q (qty), T (trade time ms), m (is buyer maker)
      const px = Number(msg.p);
      if (Number.isFinite(px) && px > 0) {
        state.prevPrice = state.livePrice;
        state.livePrice = px;
        state.lastQty = Number(msg.q);
        state.lastTradeBuyerMaker = Boolean(msg.m);
        state.lastTradeMs = Number(msg.T || Date.now());
        state.lastPriceAtMs = Date.now();
        renderLivePrice();
        if (state.feed) {
          renderPositionPanel();
          renderBollingerBar();
        }
      }
    } catch {
      // ignore malformed message
    }
  };

  ws.onerror = () => {
    state.wsStatus = "error";
    renderTopStatus();
  };

  ws.onclose = () => {
    state.wsStatus = "reconnecting";
    renderTopStatus();
    scheduleWsReconnect();
  };
}

function scheduleWsReconnect() {
  if (reconnectTimer) return;
  const delay = Math.min(12_000, 2000 + state.wsAttempt * 1500);
  state.wsAttempt++;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connectBinanceWs();
  }, delay);
}

// =========================================================================
// Renderers (All 7 Required Sections)
// =========================================================================
function renderLivePrice() {
  const pxEl = document.getElementById("btcLivePrice");
  const metaEl = document.getElementById("btcLastTradeMeta");
  if (!pxEl) return;

  const px = state.livePrice ?? state.feed?.price?.live_at_export ?? null;
  pxEl.textContent = px !== null ? fmtUsd(px, 2) : "—";

  pxEl.classList.remove("txt-green", "txt-red");
  if (state.livePrice !== null && state.prevPrice !== null) {
    if (state.livePrice > state.prevPrice) pxEl.classList.add("txt-green");
    else if (state.livePrice < state.prevPrice) pxEl.classList.add("txt-red");
  } else if (state.lastTradeBuyerMaker !== null) {
    pxEl.classList.add(state.lastTradeBuyerMaker ? "txt-red" : "txt-green");
  }

  if (metaEl) {
    if (state.livePrice !== null && state.lastQty !== null) {
      const sideTxt = state.lastTradeBuyerMaker ? "賣方主動" : "買方主動";
      const sideCls = state.lastTradeBuyerMaker ? "txt-red" : "txt-green";
      metaEl.innerHTML = `<span class="${sideCls}">${sideTxt}</span> · ${state.lastQty.toFixed(4)} BTC · ${fmtTpeShort(state.lastTradeMs)}`;
    } else if (state.feed?.price?.last_closed_close) {
      metaEl.textContent = `匯出時價格 ${fmtUsd(state.feed.price.live_at_export, 2)} · 前收 ${fmtUsd(state.feed.price.last_closed_close, 2)}`;
    }
  }
}

// =========================================================================
// Freshness (價格與分數分開標示)
// - 分數/feed：generated_at_utc 距今 <=20 分鐘綠燈、>20 分鐘黃燈「數據可能凍結」、
//   抓取失敗（前端 fetch 失敗或上游錯誤改用快取）紅燈。
// - 價格：WS 最後一筆成交 <=10 秒綠燈、10-60 秒黃燈、>60 秒或斷線紅燈。
// =========================================================================
const FEED_FRESH_LIMIT_MIN = 20;

function feedAgeMinutes() {
  const gen = state.feed?.generated_at_utc;
  if (!gen) return null;
  const t = new Date(gen).getTime();
  if (Number.isNaN(t)) return null;
  return Math.max(0, (Date.now() - t) / 60000);
}

function fmtAgeMin(min) {
  if (min == null) return "—";
  if (min < 1) return "不到 1 分鐘前";
  if (min < 60) return `${Math.floor(min)} 分鐘前`;
  const h = Math.floor(min / 60);
  const m = Math.floor(min % 60);
  return m > 0 ? `${h} 小時 ${m} 分鐘前` : `${h} 小時前`;
}

function renderTopStatus() {
  const ledWs = document.getElementById("ledWs");
  const ledWsText = document.getElementById("ledWsText");
  if (ledWs && ledWsText) {
    if (state.wsStatus === "connected") {
      ledWs.className = "led led-green";
      ledWsText.textContent = "WS 即時";
    } else if (state.wsStatus === "connecting") {
      ledWs.className = "led led-amber";
      ledWsText.textContent = "WS 連線中";
    } else {
      ledWs.className = "led led-red";
      ledWsText.textContent = "WS 重連中";
    }
  }

  const ledEngine = document.getElementById("ledEngine");
  const ledEngineText = document.getElementById("ledEngineText");
  if (ledEngine && ledEngineText && state.feed?.engine) {
    const halted = Boolean(state.feed.engine.halted);
    const pos = state.feed.engine.position;
    const posTxt = pos?.dir === 1 ? "持多" : pos?.dir === -1 ? "持空" : "空手";
    ledEngine.className = halted ? "led led-red" : "led led-green";
    ledEngineText.textContent = halted ? "引擎熔斷" : `引擎運行 · ${posTxt}`;
  }

  // 價格新鮮度（與分數分開）
  const ledPrice = document.getElementById("ledPrice");
  const ledPriceText = document.getElementById("ledPriceText");
  if (ledPrice && ledPriceText) {
    const priceAgeSec =
      state.lastPriceAtMs == null ? null : Math.max(0, (Date.now() - state.lastPriceAtMs) / 1000);
    if (state.wsStatus === "connected" && priceAgeSec != null && priceAgeSec <= 10) {
      ledPrice.className = "led led-green";
      ledPriceText.textContent = `價格即時 (${Math.floor(priceAgeSec)}s)`;
    } else if (priceAgeSec != null && priceAgeSec <= 60) {
      ledPrice.className = "led led-amber";
      ledPriceText.textContent = `價格 ${Math.floor(priceAgeSec)}s 前`;
    } else if (priceAgeSec != null) {
      ledPrice.className = "led led-red";
      ledPriceText.textContent = `價格凍結 (${fmtAgeMin(priceAgeSec / 60)})`;
    } else {
      ledPrice.className = "led led-amber";
      ledPriceText.textContent = "價格等待中";
    }
  }

  // 分數/feed 新鮮度：抓取失敗紅燈、>20 分鐘黃燈、<=20 分鐘綠燈
  const ledFeed = document.getElementById("ledFeed");
  const ledFeedText = document.getElementById("ledFeedText");
  if (ledFeed && ledFeedText) {
    const ageMin = feedAgeMinutes();
    if (state.feedFetchOk === false || (state.feedError && state.stale)) {
      ledFeed.className = "led led-red";
      ledFeedText.textContent = state.feed
        ? `分數抓取失敗 (${fmtAgeMin(ageMin)})`
        : `分數抓取失敗`;
    } else if (state.feed && ageMin != null && ageMin > FEED_FRESH_LIMIT_MIN) {
      ledFeed.className = "led led-amber";
      ledFeedText.textContent = `分數 ${fmtAgeMin(ageMin)} · 可能凍結`;
    } else if (state.feed) {
      ledFeed.className = "led led-green";
      ledFeedText.textContent = `分數 ${fmtAgeMin(ageMin)} · 已同步`;
    } else {
      ledFeed.className = "led led-amber";
      ledFeedText.textContent = "分數載入中";
    }
  }

  const cdEl = document.getElementById("countdownText");
  if (cdEl) cdEl.textContent = `${state.countdown}s`;

  const discEl = document.getElementById("disclaimerText");
  if (discEl && state.feed?.disclaimer) {
    discEl.textContent = state.feed.disclaimer;
  }

  const updEl = document.getElementById("feedUpdatedAt");
  if (updEl && state.feed?.generated_at_utc) {
    updEl.textContent = `匯出 ${fmtTpeMdHm(state.feed.generated_at_utc)} (${fmtAgeMin(feedAgeMinutes())})`;
  }

  const cadEl = document.getElementById("feedCadenceText");
  if (cadEl && state.feed?.cadence) {
    cadEl.textContent = `訊號 ${state.feed.cadence.signal} · 新聞 ${state.feed.cadence.scores} 更新（${fmtTpeShort(state.feed.scores?.generated_at_utc)} TPE）· 前端每 60s 重抓`;
  }
}

function renderAgentCards() {
  const grid = document.getElementById("agentCardsGrid");
  const tsEl = document.getElementById("scoresTimestamp");
  if (!grid || !state.feed) return;

  const eng = state.feed.engine || {};
  const sc = state.feed.scores || {};
  const pos = eng.position;
  const bb = eng.bollinger || {};
  const appCur = (sc.news_adjustment || sc.hypothetical_adjustment)?.applies_to_current;

  if (tsEl) {
    tsEl.textContent = `分數產出 ${fmtTpeShort(sc.generated_at_utc)} TPE`;
  }

  // Direction alignment check between Strategy Engine position and news score
  const dir = pos?.dir ?? null;
  const newsVal = sc.news_smoothed == null ? NaN : Number(sc.news_smoothed);
  const newsRawVal = sc.news_raw == null ? NaN : Number(sc.news_raw);
  let stratAlignPill = `<span class="pill pill-muted">空手待確認</span>`;
  if (!Number.isFinite(newsVal)) {
    stratAlignPill = `<span class="pill pill-muted">新聞分數待更新</span>`;
  } else if (dir === 1) {
    stratAlignPill =
      newsVal >= 0.5
        ? `<span class="pill pill-green">與新聞同向偏多</span>`
        : newsVal <= -0.5
        ? `<span class="pill pill-red">與新聞反向警示</span>`
        : `<span class="pill pill-amber">新聞中性</span>`;
  } else if (dir === -1) {
    stratAlignPill =
      newsVal <= -0.5
        ? `<span class="pill pill-green">與新聞同向偏空</span>`
        : newsVal >= 0.5
        ? `<span class="pill pill-red">與新聞反向警示</span>`
        : `<span class="pill pill-amber">新聞中性</span>`;
  }

  const dirTitle = dir === 1 ? "做多 LONG (+1)" : dir === -1 ? "做空 SHORT (-1)" : "空手 FLAT (0)";
  const dirClass = dir === 1 ? "txt-green" : dir === -1 ? "txt-red" : "muted";

  // TreeNews 主源（2026-12-27 切換，Keenable 完整移除；J段
  // 硬事件只抓當日最新新聞）：sc.hard_events 為 TreeNews 當日
  // （台北日期、發布時間為準）活躍 high 清單，舊的移除；
  // 同一事件不進 top10 評分（counted_in_score=false），只由
  // 硬事件 50% 規則計一次，避免與普通新聞重複計分
  // 硬事件同事件多來源只顯示一則（2026-12-27）：feed 已去重，
  // 此為防禦層（同主體+類型、金額相容合併，unknown 不合併）
  const dedupHardEvents = (list) => {
    const kept = [];
    for (const e of [...list].sort((a, b) =>
      String(a.detected_at_utc || "").localeCompare(String(b.detected_at_utc || "")))) {
      const hit = kept.find((k) =>
        e.entity && e.entity !== "unknown" &&
        e.entity === k.entity && e.event_type === k.event_type &&
        !(e.amount_usd && k.amount_usd &&
          Math.max(e.amount_usd, k.amount_usd) /
            Math.min(e.amount_usd, k.amount_usd) > 1.5));
      if (hit) hit.duplicate_count = (hit.duplicate_count || 1) + (e.duplicate_count || 1);
      else kept.push({ ...e });
    }
    return kept;
  };
  // 活躍硬事件（當日）：防禦層再濾發布時間台北日期＝今日，
  // 舊事件不顯示；偵測時間新→舊（與空間一致），同事件已合併
  const todayTpe = new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Taipei" }).format(new Date());
  const isTodayTpe = (e) => {
    const t = Date.parse(e.published_at_utc || e.published_at || e.detected_at_utc || e.detected_at || "");
    return Number.isFinite(t) &&
      new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Taipei" }).format(new Date(t)) === todayTpe;
  };
  // M 段（2026-12-27 使用者指示）：Twitter/X 不判硬事件，顯示端
  // 防禦濾除（普通評分社群新聞保留）。
  const isTwitterHard = (e) => {
    const src = String((e && e.source) || "").trim().toLowerCase();
    const url = String((e && e.url) || "").toLowerCase();
    return ["twitter", "x", "x.com", "twitter.com"].includes(src)
      || url.includes("://x.com/") || url.includes("://twitter.com/");
  };
  const hardEventsList = (Array.isArray(sc.hard_events)
    ? dedupHardEvents(sc.hard_events.filter(isTodayTpe)
        .filter((e) => !isTwitterHard(e))) : [])
    .sort((a,b)=>String(b.detected_at_utc||b.published_at_utc||"").localeCompare(String(a.detected_at_utc||a.published_at_utc||"")));
  const openFolds = new Set(
    [...grid.querySelectorAll("details[data-fold-id][open]")].map((el) => el.dataset.foldId)
  );
  const foldAttr = (id) => `data-fold-id="${id}"${openFolds.has(id) ? " open" : ""}`;

  const hardEventsHtml = hardEventsList.length
    ? hardEventsList.map((e) => {
        const pub = e.published_at_utc || e.published_at;
        const det = e.detected_at_utc || e.detected_at;
        const lag = pub && det ? ((Date.parse(det) - Date.parse(pub)) / 60000) : null;
        const dupTxt = e.duplicate_count > 1 ? ` · 合併 ${e.duplicate_count} 則` : "";
        const title = e.url && String(e.url).startsWith("http")
          ? `<a href="${esc(e.url)}" target="_blank" rel="noopener noreferrer" class="news-title">${esc(e.title || "（無標題）")}</a>`
          : `<div class="news-title">${esc(e.title || "（無標題）")}</div>`;
        const dirBull = (e.hard_event_direction || e.direction) === "bullish";
        return `<div class="hard-event-item">
          <div class="flex flex-wrap items-center gap-1-5 text-2xs">
            <span class="pill ${dirBull ? "pill-green" : "pill-amber"}">硬事件 · ${dirBull ? "利多" : "利空"}${e.hard_event_relevance ? ` · ${esc(e.hard_event_relevance)}` : ""}</span>
            <span>${esc(e.reason || "")}</span>
            <span class="muted">${esc(e.source || "")}${dupTxt}</span>
          </div>
          ${title}
          <div class="mono muted text-2xs">發布 ${fmtTpeMdHm(pub)} · 偵測 ${fmtTpeMdHm(det)} · 延遲 ${Number.isFinite(lag) ? lag.toFixed(1) : "—"} 分</div>
        </div>`;
      }).join("")
    : `<div class="text-xs muted" style="margin-top:4px;">目前無當日活躍硬事件。</div>`;

  const hardExcludedArr = Array.isArray(sc.hard_event_excluded_items)
    ? sc.hard_event_excluded_items : [];
  const hardExcludedHtml = hardExcludedArr.length
    ? `<details class="info-fold" style="margin-top:6px;" ${foldAttr("hard-excluded")}>
        <summary class="info-fold-sum">
          <span class="info-fold-label">同事件已去重排除 ${hardExcludedArr.length} 則</span>
        </summary>
        <div class="info-fold-body break-any">${hardExcludedArr.map((i) =>
          `${esc(String(i.title || "").slice(0, 60))}…（若計分 ${fmtSignedSpace(i.composite_if_scored)}）`
        ).join("；")}</div>
      </details>`
    : "";

  const newsItemsArr = Array.isArray(sc.news_items) ? sc.news_items.slice(0, 10) : [];
  const totalComposite = newsItemsArr.length && newsItemsArr.every((i) => Number.isFinite(Number(i.composite)))
    ? newsItemsArr.reduce((a, i) => a + Number(i.composite), 0)
    : Number(sc.news_raw_uncapped);
  const adj = sc.news_adjustment || sc.hypothetical_adjustment || {};
  const adjCompact = (x) =>
    x ? `${esc(x.action || "")} <strong>${x.pct ?? "—"}%</strong> <span class="muted">(${fmtSignedSpace(x.favorable_score)})</span>` : "無資料";
  const genAgeMin = sc.generated_at_utc ? (Date.now() - Date.parse(sc.generated_at_utc)) / 60000 : null;
  const staleScoreWarn =
    genAgeMin !== null && genAgeMin > 45
      ? `<div class="pill pill-amber">已逾 45 分鐘未更新，顯示上次評分</div>`
      : "";

  // 峰值鎖定影子（2026-12-27 恢復，只留 1.5ATR/60%；1%/60% 已刪除）
  const xs = state.feed.exit_shadow || {};
  const xsBase = xs.summaries?.baseline || {};
  const xsLock = xs.summaries?.lock_only || {};
  const fmtShadowMeta = (sm) =>
    `${sm.trades ?? "—"} 筆 · 勝率 ${sm.win_rate == null ? "—" : (sm.win_rate * 100).toFixed(1) + "%"} · 捕捉 ${sm.avg_capture_rate == null ? "—" : (sm.avg_capture_rate * 100).toFixed(1) + "%"}`;

  grid.innerHTML = `
    <div class="overview-left">
      <!-- Card 1: 策略引擎 -->
      <div class="subcard flex-col gap-2">
        <div class="card-head">
          <span class="font-bold">策略引擎</span>
          <span class="pill pill-sky">BB20,2</span>
        </div>
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="mono font-bold ${dirClass}" style="font-size:21px;">${dirTitle}</div>
          <div>${stratAlignPill}</div>
        </div>
        <div class="text-xs muted mono break-any" style="line-height:1.55;">
          布林位置：<strong style="color:#f8fafc;">${esc(bb.position || "—")}</strong> · 掛單：進 ${esc(eng.pending_entry ?? "無")} ／ 出 ${esc(eng.pending_exit ?? "無")}<br/>
          快照：${fmtTpeShort(eng.updated_at)}
        </div>
      </div>

      <!-- Card 3: 峰值鎖定影子 1.5ATR/60% -->
      <div class="subcard flex-col gap-2">
        <div class="card-head">
          <span class="font-bold">峰值鎖定影子</span>
          <span class="pill pill-amber">1.5ATR / 60%</span>
        </div>
        <div class="mono font-bold ${(xsLock.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}" style="font-size:21px;">${fmtSignedUsd(xsLock.total_pnl_usdt, 2)}</div>
        <div class="flex-col gap-1-5 mono">
          <div class="shadow-compare-row">
            <span class="font-semibold">鎖定版</span>
            <span class="muted text-2xs">${esc(fmtShadowMeta(xsLock))}</span>
            <span class="font-bold ${(xsLock.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}">${fmtSignedUsd(xsLock.total_pnl_usdt, 2)}</span>
          </div>
          <div class="shadow-compare-row">
            <span class="font-semibold muted">現行出場</span>
            <span class="muted text-2xs">${esc(fmtShadowMeta(xsBase))}</span>
            <span class="font-bold ${(xsBase.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}">${fmtSignedUsd(xsBase.total_pnl_usdt, 2)}</span>
          </div>
        </div>
        <details class="info-fold" ${foldAttr("shadow-note")}>
          <summary class="info-fold-sum"><span class="info-fold-label">影子對照說明</span></summary>
          <div class="info-fold-body">影子對照帳（1%/60% 版已刪除）；1.5ATR/60% 已於 2026-12-27 套用紙上引擎出場，硬停損不動。</div>
        </details>
      </div>
    </div>

    <!-- Card 2: 新聞評分（已套用紙上移動停利） -->
    <div class="subcard flex-col gap-2">
      <div class="card-head">
        <span class="font-bold">新聞評分</span>
        <span class="pill pill-sky">已套用移停 · TreeNews</span>
      </div>
      ${staleScoreWarn}
      <div class="score-kpi-grid mono">
        <div class="kv-box">
          <div class="kv-label">總綜合分（${newsItemsArr.length} 則）</div>
          <div class="font-bold ${spaceTone(totalComposite)}" style="font-size:22px;margin-top:2px;">${fmtSignedSpace(totalComposite)}</div>
          <div class="text-2xs muted">${totalComposite > 0 ? "整體偏多" : totalComposite < 0 ? "整體偏空" : "整體中性"}</div>
        </div>
        <div class="kv-box">
          <div class="kv-label">目前持倉調整</div>
          ${appCur
            ? `<div class="font-bold" style="font-size:15px;margin-top:4px;">${esc(appCur.action || "")} ${appCur.pct ?? "—"}%</div>
               <div class="text-2xs muted">目前${dir === 1 ? "做多" : "做空"} · 有利分 ${fmtSignedSpace(appCur.favorable_score)}</div>`
            : `<div class="font-bold" style="font-size:15px;margin-top:4px;">無對應調整</div>
               <div class="text-2xs muted">目前空倉</div>`}
        </div>
      </div>

      <div class="kv-box flex-col gap-1-5 mono">
        <div class="flex flex-wrap items-center justify-between gap-1 text-xs">
          <span class="muted">新聞平滑分 (EMA)</span>
          <strong class="${spaceTone(newsVal)}">${fmtSignedSpace(newsVal)} · ${newsVal > 0.5 ? "偏多" : newsVal < -0.5 ? "偏空" : "中性"}</strong>
        </div>
        <div class="adj-grid text-2xs">
          <div class="break-any"><span class="muted">若做多：</span>${adjCompact(adj.if_long)}</div>
          <div class="break-any"><span class="muted">若做空：</span>${adjCompact(adj.if_short)}</div>
        </div>
      </div>

      <div class="text-xs break-any" style="line-height:1.5;">
        <div class="flex flex-wrap items-center justify-between gap-1">
          <span class="font-bold">活躍硬事件（當日 ${hardEventsList.length} 則）</span>
          <span class="text-2xs muted mono">台北時間</span>
        </div>
        ${hardEventsHtml}
        ${hardExcludedHtml}
      </div>

      <details class="info-fold" ${foldAttr("news-rules")}>
        <summary class="info-fold-sum">
          <span class="info-fold-label">評分來源與調整邏輯說明</span>
          <span class="text-2xs muted mono">${fmtTpeMdHm(sc.generated_at_utc)} (${fmtAgeSpace(sc.generated_at_utc)})</span>
        </summary>
        <div class="info-fold-body break-any">
          <div>最新 ${newsItemsArr.length} 則 BTC 新聞評分，已套用到紙上移動停利（非影子測試）；硬事件與評分主源為 TreeNews（WebSocket 秒級推送），交易所公告／RSS 補漏候選同樣入帳判定。</div>
          <div style="margin-top:6px;">調整邏輯（已套用紙上交易）：以移動停利距離為基準，新聞對持倉有利時最多放寬 15%、不利時最多收緊 25%；當日活躍硬事件（只抓當日最新新聞，舊的移除；含利多：ETF核准/大額買入/監管利多/主權採用）不利持倉（利空對多單、利多對空單）時移動停利距離收緊 50%（砍半），有利持倉（利多對多單、利空對空單）最多放寬 15%，同一事件不進 top10 評分、只計一次避免重複計分，永不放寬硬停損。峰值鎖定 1.5ATR／60% 亦已套用，與新聞調整後的移動停利取較有利者。</div>
        </div>
      </details>
    </div>
  `;
}

function renderPositionPanel() {
  const box = document.getElementById("positionPanel");
  const stratEl = document.getElementById("strategyLabel");
  if (!box || !state.feed?.engine) return;

  const eng = state.feed.engine;
  const pos = eng.position;
  const st = eng.stats || {};
  const livePx = state.livePrice ?? state.feed.price?.live_at_export ?? state.feed.price?.last_closed_close;

  if (stratEl) stratEl.textContent = eng.strategy || "—";

  const hasPos = Boolean(pos && pos.dir);
  const isLong = pos?.dir === 1;
  const notionalUsdt = hasPos ? (pos.notional_frac || 0) * (eng.equity_usdt || 0) : 0;
  const unrealRet = hasPos && livePx && pos.entry_px ? ((livePx - pos.entry_px) / pos.entry_px) * pos.dir : null;
  const unrealUsdt = unrealRet !== null ? notionalUsdt * unrealRet : null;

  const hardDist = hasPos && livePx ? ((pos.hard_stop - livePx) / livePx) * 100 : null;
  const trailDist = hasPos && livePx ? ((pos.trail_px - livePx) / livePx) * 100 : null;
  const winRateTxt = st.trades > 0 ? `${((st.wins / st.trades) * 100).toFixed(1)}%` : "—";

  box.innerHTML = `
    <div class="flex flex-wrap items-center justify-between gap-2 subcard">
      <div class="flex flex-wrap items-center gap-2">
        <span class="pill ${hasPos ? (isLong ? "pill-green" : "pill-red") : "pill-muted"}">
          ${hasPos ? (isLong ? "目前持倉：做多 LONG" : "目前持倉：做空 SHORT") : "目前持倉：空手 FLAT"}
        </span>
        ${hasPos ? `<span class="text-xs mono muted">名目倉位 ${(pos.notional_frac * 100).toFixed(1)}%（約 ${fmtUsd(notionalUsdt, 0)}）· 進場 ATR ${fmtUsd(pos.atr_signal, 2)}</span>` : `<span class="text-xs muted">等待下一個 1h 布林突破訊號</span>`}
      </div>
      <div class="mono font-bold ${unrealUsdt === null ? "muted" : unrealUsdt >= 0 ? "txt-green" : "txt-red"}" style="font-size:16px;">
        未實現損益：${unrealUsdt !== null ? `${fmtSignedUsd(unrealUsdt, 2)} (${fmtPct(unrealRet, 2, true)})` : "—"}
      </div>
    </div>

    <div class="pos-stats-grid mono">
      <div class="kv-box">
        <div class="kv-label">進場價 Entry</div>
        <div class="kv-val">${hasPos ? fmtUsd(pos.entry_px, 2) : "—"}</div>
        <div class="text-xs muted">${hasPos ? `極值收盤 ${fmtUsd(pos.extreme_close, 2)}` : "空手"}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">硬停損 Hard Stop</div>
        <div class="kv-val txt-red">${hasPos ? fmtUsd(pos.hard_stop, 2) : "—"}</div>
        <div class="text-xs muted">${hardDist !== null ? `距現價 ${fmtPct(hardDist, 2)}` : "2xATR 保護"}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">有效出場線 Trail / 鎖定</div>
        <div class="kv-val txt-amber">${hasPos ? fmtUsd(pos.trail_px, 2) : "—"}</div>
        <div class="text-xs muted">${hasPos ? `${pos.exit_binding === "peak_lock" ? "峰值鎖定" : "移動停利"} · 下限 ${Number.isFinite(pos.lock_floor) ? fmtUsd(pos.lock_floor, 2) : "未啟動"}${trailDist !== null ? ` · ${fmtPct(trailDist, 2)}` : ""}` : "2.5xATR / 峰值鎖定"}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">未實現損益 (即時)</div>
        <div class="kv-val ${unrealUsdt === null ? "muted" : unrealUsdt >= 0 ? "txt-green" : "txt-red"}">
          ${unrealUsdt !== null ? fmtSignedUsd(unrealUsdt, 2) : "—"}
        </div>
        <div class="text-xs muted">${unrealRet !== null ? fmtPct(unrealRet, 2, true) : "無持倉"}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">紙上權益 Equity</div>
        <div class="kv-val txt-sky">${fmtUsd(eng.equity_usdt, 2)}</div>
        <div class="text-xs muted">峰值 ${fmtUsd(eng.peak_equity_usdt, 2)}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">2x 成本壓力權益</div>
        <div class="kv-val">${fmtUsd(eng.equity_cost2_usdt, 2)}</div>
        <div class="text-xs muted">最大回撤 <span class="${eng.max_drawdown < 0 ? "txt-red" : "txt-green"}">${fmtPct(eng.max_drawdown, 3, true)}</span></div>
      </div>

      <div class="kv-box">
        <div class="kv-label">完成交易數 ／ 勝率</div>
        <div class="kv-val">${st.trades ?? 0} 筆 · <span class="txt-green">${winRateTxt}</span></div>
        <div class="text-xs muted">勝 ${st.wins ?? 0} ／ 負 ${(st.trades ?? 0) - (st.wins ?? 0)}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">累計淨報酬 ／ 連虧</div>
        <div class="kv-val ${(st.sum_net_ret ?? 0) >= 0 ? "txt-green" : "txt-red"}">${fmtPct(st.sum_net_ret, 3, true)}</div>
        <div class="text-xs muted">連虧 ${st.cur_losing_streak ?? 0}（最長 ${st.longest_losing_streak ?? 0}）</div>
      </div>
    </div>
  `;
}

function renderBollingerBar() {
  const box = document.getElementById("bollingerPanel");
  const badge = document.getElementById("bbPositionBadge");
  if (!box || !state.feed?.engine?.bollinger) return;

  const bb = state.feed.engine.bollinger;
  const pos = state.feed.engine.position;
  const livePx = state.livePrice ?? state.feed.price?.live_at_export ?? state.feed.price?.last_closed_close;
  const lower = Number(bb.lower);
  const mid = Number(bb.mid);
  const upper = Number(bb.upper);
  const width = Math.max(1e-6, upper - lower);

  // %B: 0% = lower band, 50% = mid band, 100% = upper band
  const pctB = livePx != null ? ((livePx - lower) / width) * 100 : 50;
  // Domain includes bands, stops, entry and live price, with padding at both
  // ends so edge labels (lower band / hard stop) are never cut off.
  const domainPts = [lower, mid, upper, livePx, pos?.hard_stop, pos?.trail_px, pos?.lock_floor, pos?.entry_px]
    .filter((v) => Number.isFinite(v));
  const domPad = width * 0.08;
  const domMin = Math.min(...domainPts) - domPad;
  const domMax = Math.max(...domainPts) + domPad;
  const mapX = (px) => 8 + ((px - domMin) / Math.max(1e-6, domMax - domMin)) * 84;

  if (badge) {
    const liveRelation =
      livePx > upper ? "突破上軌上方" : livePx < lower ? "跌破下軌下方" : `通道內 (%B ${pctB.toFixed(1)}%)`;
    badge.textContent = liveRelation;
    badge.className =
      "pill " + (livePx > upper ? "pill-green" : livePx < lower ? "pill-red" : "pill-sky");
  }

  // 每個點都標註名稱與價格，依位置輪流分配上下共 4 條標籤軌，避免重疊
  const points = [
    { name: "下軌", short: "下軌", px: lower, color: "#94a3b8" },
    { name: "中軌", short: "中軌", px: mid, color: "#38bdf8" },
    { name: "上軌", short: "上軌", px: upper, color: "#34d399" },
  ];
  if (pos?.dir) {
    if (Number.isFinite(pos.hard_stop)) points.push({ name: "硬停損", short: "硬停損", px: pos.hard_stop, color: "#f43f5e" });
    if (Number.isFinite(pos.trail_px)) {
      points.push({
        name: pos.exit_binding === "peak_lock" ? "有效出場線（峰值鎖定）" : "有效出場線（移動停利）",
        short: pos.exit_binding === "peak_lock" ? "峰值鎖定" : "移動停利",
        px: pos.trail_px,
        color: "#f59e0b",
      });
    }
    if (Number.isFinite(pos.lock_floor) && pos.lock_floor !== pos.trail_px) points.push({ name: "峰值鎖定下限", short: "鎖定下限", px: pos.lock_floor, color: "#facc15" });
    if (Number.isFinite(pos.entry_px)) points.push({ name: "進場點", short: "進場點", px: pos.entry_px, color: "#38bdf8" });
  }
  if (livePx != null) points.push({ name: "現價", short: "現價", px: livePx, color: "#ffffff", live: true });
  const laneTop = ["-66px", "-38px", "22px", "50px"]; // 上二軌、下二軌（相對軌道）
  const sorted = [...points].sort((a, b) => a.px - b.px);
  // Greedy lane assignment: a label only reuses a lane when far enough
  // (in track %) from the previous label in that lane, so close points
  // like mid-band vs trailing stop never overlap.
  const laneLastX = [-Infinity, -Infinity, -Infinity, -Infinity];
  sorted.forEach((pt) => {
    const x = mapX(pt.px);
    let lane = laneLastX.findIndex((last) => x - last >= 13);
    if (lane < 0) lane = laneLastX.indexOf(Math.min(...laneLastX));
    pt.lane = lane;
    laneLastX[lane] = x;
  });
  const pinsHtml = points.map((pt) => {
    const x = mapX(pt.px);
    const labelLeft = `clamp(42px, ${x}%, calc(100% - 42px))`;
    const above = pt.lane < 2;
    const leaderTop = above ? laneTop[pt.lane] : "12px";
    const leaderH = above ? `calc(0px - (${laneTop[pt.lane]}))` : `calc(${laneTop[pt.lane]} - 12px)`;
    return `
          <div class="${pt.live ? "bb-marker" : "bb-subpin"}" style="left:${x}%;${pt.live ? "" : `background:${pt.color};`}" title="${pt.name} ${fmtUsd(pt.px, 2)}"></div>
          <div class="bb-leader" style="left:${x}%;top:${leaderTop};height:${leaderH};background:${pt.color};"></div>
          <div class="bb-point-label" style="left:${labelLeft};top:${laneTop[pt.lane]};border-color:${pt.color};color:${pt.color};">${pt.short || pt.name}<span>${fmtUsd(pt.px, 0)}</span></div>`;
  }).join("");
  const legendHtml = points.map((pt) =>
    `<span class="bb-legend-item"><i style="background:${pt.color};"></i>${pt.name} <b class="mono">${fmtUsd(pt.px, 2)}</b></span>`
  ).join("");

  box.innerHTML = `
    <div class="subcard">
      <div class="bb-bar-wrap">
        <div class="bb-track">
          ${pinsHtml}
        </div>
        <div class="bb-legend">${legendHtml}</div>
      </div>

      <div class="bb-kv-grid mono" style="margin-top:8px;">
        <div class="kv-box">
          <div class="kv-label">現價 (Binance WS)</div>
          <div class="kv-val" style="font-size:15px;">${fmtUsd(livePx, 2)}</div>
        </div>
        <div class="kv-box">
          <div class="kv-label">通道位置 %B</div>
          <div class="kv-val ${pctB > 100 ? "txt-green" : pctB < 0 ? "txt-red" : "txt-sky"}" style="font-size:15px;">${pctB.toFixed(1)}%</div>
        </div>
        <div class="kv-box">
          <div class="kv-label">通道寬度 (上-下)</div>
          <div class="kv-val" style="font-size:15px;">${fmtUsd(width, 2)}</div>
        </div>
        <div class="kv-box">
          <div class="kv-label">ATR14 波動</div>
          <div class="kv-val txt-amber" style="font-size:15px;">${fmtUsd(bb.atr14, 2)}</div>
        </div>
      </div>
    </div>
  `;
}

function renderNewsList() {
  const box = document.getElementById("newsList");
  const countEl = document.getElementById("newsCountBadge");
  if (!box || !state.feed) return;

  const items = (state.feed.scores?.news_items || []).slice(0, 10);
  if (countEl) countEl.textContent = `最新 ${items.length} 則`;

  if (!items.length) {
    box.innerHTML = `<div class="muted text-xs">接口暫無新聞項目。</div>`;
    return;
  }

  const newsMethodOpen = Boolean(box.querySelector('details[data-fold-id="news-method"][open]'));

  box.innerHTML = items
    .map((n, idx) => {
      const dir = Number(n.direction_score);
      const typeLabel = n.type === "social" ? "社群" : n.type === "news" ? "新聞" : (n.type || "無資料");
      const dec = n.decomposition || {};
      const decParts = ["人","地","物"].filter((k)=>dec[k] && (Array.isArray(dec[k]) ? dec[k].length : true))
        .map((k)=>`${k} ${esc(Array.isArray(dec[k]) ? dec[k].join("、") : dec[k])}`);
      const kw = Array.isArray(n.keyword_hits) ? n.keyword_hits.slice(0,8) : [];
      return `
        <article class="news-card">
          <div class="flex items-start gap-2">
            <span class="mono muted">${idx + 1}</span>
            <a href="${esc(n.url)}" target="_blank" rel="noopener noreferrer" class="news-title">${esc(n.title || "（無標題）")}</a>
          </div>
          <div class="text-xs muted mono flex flex-wrap items-center gap-1-5" style="margin-top:6px;">
            <span class="pill pill-muted">${esc(typeLabel)}</span>
            <span>${esc(n.source || "無資料")} · ${fmtTpeMdHm(n.published_at)}</span>
          </div>
          <div class="text-xs mono" style="margin-top:4px;">
            <span class="${spaceTone(dir)}">方向 ${Number.isFinite(dir) ? (dir>0?"+":"")+dir : "無資料"} ${dir>0?"利多":dir<0?"利空":"中性"}</span>
            · 真實性 ${n.authenticity == null ? "無資料" : Math.round(Number(n.authenticity))}
            · <span class="${spaceTone(n.composite)}">綜合 ${fmtSignedSpace(n.composite)}</span>
          </div>
          ${decParts.length ? `<div class="text-2xs muted break-any" style="margin-top:4px;">${decParts.join(" · ")}</div>` : ""}
          ${kw.length ? `<div class="text-2xs muted break-any" style="margin-top:3px;">關鍵字 ${esc(kw.join("、"))}</div>` : ""}
        </article>
      `;
    })
    .join("") + `
      <details class="info-fold" style="margin-top:2px;" data-fold-id="news-method"${newsMethodOpen ? " open" : ""}>
        <summary class="info-fold-sum"><span class="info-fold-label">評分方式說明</span></summary>
        <div class="info-fold-body break-any">評分方式：關鍵字判方向分（−10 利空 ～ +10 利多，人＋事＋時＋地＋物拆解），真實性分 0–100（來源層級與新鮮度），綜合分 ＝ 方向分 × 真實性 ÷ 100。新聞可能落後價格或為假消息，分數已用於紙上移動停利調整，不構成投資建議。</div>
      </details>
    `;
}

function recordScoreSnapshot(feed) {
  const sc = feed?.scores;
  if (!sc?.generated_at_utc) return;
  const exists = state.scoreHistory.some((x) => x.ts === sc.generated_at_utc);
  if (!exists) {
    state.scoreHistory.push({
      ts: sc.generated_at_utc,
      event: "score_update",
      news_smoothed: sc.news_smoothed,
      action: (sc.news_adjustment || sc.hypothetical_adjustment)?.applies_to_current?.action || null,
    });
    if (state.scoreHistory.length > 20) state.scoreHistory.shift();
  }
}

function renderEventTerminal() {
  const box = document.getElementById("eventTerminal");
  const countEl = document.getElementById("eventCountBadge");
  if (!box || !state.feed) return;

  const engineEvents = (state.feed.recent_events || []).map((ev) => ({
    ...ev,
    _sortMs: Date.parse(ev.ts) || 0,
  }));
  const scoreEvents = state.scoreHistory.map((ev) => ({
    ...ev,
    _sortMs: Date.parse(ev.ts) || 0,
  }));

  const combined = [...engineEvents, ...scoreEvents].sort((a, b) => b._sortMs - a._sortMs);
  if (countEl) countEl.textContent = `${combined.length} 筆`;

  if (!combined.length) {
    box.innerHTML = `<div class="muted text-xs">暫無引擎或分數事件。</div>`;
    return;
  }

  box.innerHTML = combined
    .map((ev) => {
      const name = ev.event || "event";
      let pillCls = "pill-muted";
      if (name === "entry_fill") pillCls = "pill-green";
      else if (name === "entry_signal") pillCls = "pill-sky";
      else if (name === "score_update") pillCls = "pill-sky";
      else if (name.includes("exit") || name.includes("stop")) pillCls = "pill-red";
      else if (name === "trail_update") pillCls = "pill-amber";

      const parts = [];
      if (name === "score_update") {
        parts.push(`新聞 ${fmtSignedNum(ev.news_smoothed, 2)}`);
        if (ev.action) parts.push(`新聞調整:${ev.action}`);
      } else {
        if (ev.dir != null) parts.push(ev.dir === 1 ? "LONG" : "SHORT");
        if (ev.fill_px != null) parts.push(`成交 ${fmtUsd(ev.fill_px, 2)}`);
        if (ev.signal_close != null) parts.push(`訊號價 ${fmtUsd(ev.signal_close, 2)}`);
        if (ev.close != null) parts.push(`收盤 ${fmtUsd(ev.close, 2)}`);
        if (ev.extreme_close != null) parts.push(`極值 ${fmtUsd(ev.extreme_close, 2)}`);
        if (ev.trail_px != null) parts.push(`移停 ${fmtUsd(ev.trail_px, 2)}`);
        if (ev.hard_stop != null) parts.push(`硬損 ${fmtUsd(ev.hard_stop, 2)}`);
        if (ev.notional_usdt != null) parts.push(`倉位 ${fmtUsd(ev.notional_usdt, 0)}`);
        if (ev.atr14 != null) parts.push(`ATR ${fmtUsd(ev.atr14, 2)}`);
      }

      return `
        <div class="term-line">
          <div class="flex flex-wrap items-center gap-1-5">
            <span class="muted">${fmtTpeShort(ev.ts)}</span>
            <span class="pill ${pillCls}">${esc(name)}</span>
            ${ev.tf ? `<span class="muted">${esc(ev.tf)}</span>` : ""}
          </div>
          <div class="break-any" style="margin-top:4px;color:#cbd5e1;">${esc(parts.join(" · "))}</div>
        </div>
      `;
    })
    .join("");
}

function renderAll() {
  renderTopStatus();
  renderLivePrice();
  renderAgentCards();
  renderPositionPanel();
  renderBollingerBar();
  renderNewsList();
  renderEventTerminal();
}

// =========================================================================
// Feed Polling (Every 60s via /api/btc-feed backend proxy)
// =========================================================================
async function fetchFeed(force = false) {
  try {
    const resp = await fetch(`/api/btc-feed${force ? "?force=1" : ""}`, { cache: "no-store" });
    const data = await resp.json();
    if (data?.ok && data.feed) {
      state.feed = data.feed;
      state.fetchedAtMs = data.fetchedAtMs;
      state.stale = Boolean(data.stale);
      state.feedError = data.error || null;
      // 上游失敗改用快取（stale）視同抓取失敗，紅燈
      state.feedFetchOk = !state.stale;
      state.countdown = POLL_SECONDS;
      recordScoreSnapshot(data.feed);
      renderAll();
    } else {
      state.feedError = data?.error || `HTTP ${resp.status}`;
      state.feedFetchOk = false;
      renderTopStatus();
    }
  } catch (err) {
    state.feedError = err?.message || String(err);
    state.feedFetchOk = false;
    renderTopStatus();
  }
}

document.getElementById("refreshBtn")?.addEventListener("click", () => fetchFeed(true));

updateTaipeiClock();
connectBinanceWs();
fetchFeed(false);

// 1s tick for Taipei clock + 60s auto-refresh countdown
setInterval(() => {
  updateTaipeiClock();
  renderTopStatus(); // 每秒刷新價格/分數新鮮度燈與數據年齡
  state.countdown--;
  if (state.countdown <= 0) {
    state.countdown = POLL_SECONDS;
    fetchFeed(false);
  } else {
    const cdEl = document.getElementById("countdownText");
    if (cdEl) cdEl.textContent = `${state.countdown}s`;
  }
}, 1000);
