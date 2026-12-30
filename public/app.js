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
          renderTriggerDistance();
          drawBtcChart(); // 內部 1 秒節流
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
  const engineGrid = document.getElementById("engineCardsGrid");
  const newsBox = document.getElementById("newsScoreBox");
  const tsEl = document.getElementById("scoresTimestamp");
  if ((!engineGrid && !newsBox) || !state.feed) return;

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
  // M 段取消 Twitter/X 硬事件來源、N 段回顧/調查舊案不算新硬事件（2026-12-27），顯示端
  // 防禦濾除（普通評分社群新聞保留）。
  const isTwitterHard = (e) => {
    const src = String((e && e.source) || "").trim().toLowerCase();
    const url = String((e && e.url) || "").toLowerCase();
    return ["twitter", "x", "x.com", "twitter.com"].includes(src)
      || url.includes("://x.com/") || url.includes("://twitter.com/");
  };
  // N 段（2026-12-27 使用者同意）：回顧/調查報導舊案不算新硬
  // 事件，顯示端防禦濾除（主判定在評分器，feed 已濾時為冪等）。
  const isOldCaseHard = (e) => /biggest stories|year in review|annual review|before (a |the )?(separate|another|different) group (stole|hacked|drained)|separate group stole|before (its|the|a) \$?[\d.,]+ ?(billion|million|b|m)? ?(hack|breach|theft)|回顧|年度盤點|調查報導|舊案/i
    .test(String(e.title || ""));
  const hardEventsList = (Array.isArray(sc.hard_events)
    ? dedupHardEvents(sc.hard_events.filter(isTodayTpe)
        .filter((e) => !isTwitterHard(e) && !isOldCaseHard(e))) : [])
    .sort((a,b)=>String(b.detected_at_utc||b.published_at_utc||"").localeCompare(String(a.detected_at_utc||a.published_at_utc||"")));
  const openFolds = new Set(
    [
      ...(engineGrid ? engineGrid.querySelectorAll("details[data-fold-id][open]") : []),
      ...(newsBox ? newsBox.querySelectorAll("details[data-fold-id][open]") : []),
    ].map((el) => el.dataset.foldId)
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

  // 已排除評分的同事件轉載/重報（sc.hard_event_excluded_items）不顯示
  // （2026-12-30 使用者指示）：新聞清單只顯示實際計分的代表事件，
  // 資料與評分邏輯不變，僅顯示層移除排除清單。

  const newsItemsArr = Array.isArray(sc.news_items) ? sc.news_items.filter((i) => !i.excluded_from_scoring && i.is_cluster_representative !== false).slice(0, 10) : [];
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

  // 峰值鎖定影子（2026-12-27 恢復 1.5ATR/60%；2026-12-28 新增 lock_news 新聞調控影子第 3 欄）
  const xs = state.feed.exit_shadow || {};
  const xsBase = xs.summaries?.baseline || {};
  const xsLock = xs.summaries?.lock_only || {};
  const xsNews = xs.summaries?.lock_news || {};
  const fmtShadowMeta = (sm) =>
    `${sm.trades ?? "—"} 筆 · 勝率 ${sm.win_rate == null ? "—" : (sm.win_rate * 100).toFixed(1) + "%"} · 捕捉 ${sm.avg_capture_rate == null ? "—" : (sm.avg_capture_rate * 100).toFixed(1) + "%"}`;

  if (engineGrid) {
    engineGrid.innerHTML = `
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

      <!-- Card 2: 峰值鎖定影子 1.5ATR/60% -->
      <div class="subcard flex-col gap-2">
        <div class="card-head">
          <span class="font-bold">4h 出場對照（鎖定 vs 無鎖定 vs 新聞鎖定）</span>
          <span class="pill pill-amber">1.5ATR / 60%</span>
        </div>
        <div class="mono font-bold ${(xsLock.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}" style="font-size:21px;">${fmtSignedUsd(xsLock.total_pnl_usdt, 2)}</div>
        <div class="flex-col gap-1-5 mono">
          <div class="shadow-compare-row">
            <span class="font-semibold">4h 鎖定（主帳）</span>
            <span class="muted text-2xs">${esc(fmtShadowMeta(xsLock))}</span>
            <span class="font-bold ${(xsLock.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}">${fmtSignedUsd(xsLock.total_pnl_usdt, 2)}</span>
          </div>
          <div class="shadow-compare-row">
            <span class="font-semibold">4h 新聞鎖定影子</span>
            <span class="muted text-2xs">${esc(fmtShadowMeta(xsNews))}</span>
            <span class="font-bold ${(xsNews.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}">${fmtSignedUsd(xsNews.total_pnl_usdt, 2)}</span>
          </div>
          <div class="shadow-compare-row">
            <span class="font-semibold muted">4h 無鎖定對照</span>
            <span class="muted text-2xs">${esc(fmtShadowMeta(xsBase))}</span>
            <span class="font-bold ${(xsBase.total_pnl_usdt ?? 0) >= 0 ? "txt-green" : "txt-red"}">${fmtSignedUsd(xsBase.total_pnl_usdt, 2)}</span>
          </div>
        </div>
        <details class="info-fold" ${foldAttr("shadow-note")}>
          <summary class="info-fold-sum"><span class="info-fold-label">對照帳說明</span></summary>
          <div class="info-fold-body">4h baseline（無鎖定）vs lock_only（1.5ATR/60% 同主帳）vs lock_news（新聞調控峰值鎖定影子：不利早鎖 0.5ATR/60% 已鎖 75%、有利延後 2.0ATR/60% 已鎖 50%、死區 1.5ATR/60%，只進不退、硬停損不動）對照，各自 10,000 USDT 起算；lock_news 自 2026-12-28 下一筆訊號起算不回補，同批 ≥25 筆+Q 段新聞閘門驗收；舊 1h 紀錄已封存。</div>
        </details>
      </div>
    `;
  }

  if (newsBox) {
    newsBox.innerHTML = `
      <div class="subcard flex-col gap-2">
        ${staleScoreWarn}
        <div class="score-kpi-grid mono">
          <div class="kv-box">
            <div class="kv-label">總綜合分（${newsItemsArr.length} 則）</div>
            <div class="font-bold ${spaceTone(totalComposite)}" style="font-size:22px;margin-top:2px;">${fmtSignedSpace(totalComposite)}</div>
            <div class="text-2xs muted">${totalComposite > 0 ? "整體偏多" : totalComposite < 0 ? "整體偏空" : "整體中性"}</div>
          </div>
          <div class="kv-box">
            <div class="kv-label">新聞影子假設調整（未套用）</div>
            ${appCur
              ? `<div class="font-bold" style="font-size:15px;margin-top:4px;">${esc(appCur.action || "")} ${appCur.pct ?? "—"}%</div>
                 <div class="text-2xs muted">目前${dir === 1 ? "做多" : "做空"} · 有利分 ${fmtSignedSpace(appCur.favorable_score)} · 影子未套用</div>`
              : `<div class="font-bold" style="font-size:15px;margin-top:4px;">無對應調整</div>
                 <div class="text-2xs muted">目前空倉（影子未套用）</div>`}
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
        </div>
      </div>
    `;
  }

  const foldMetaEl = document.getElementById("newsFoldMeta");
  if (foldMetaEl) {
    foldMetaEl.textContent = `${fmtTpeMdHm(sc.generated_at_utc)} (${fmtAgeSpace(sc.generated_at_utc)})`;
  }
  const srcExplainEl = document.getElementById("newsSourceExplain");
  if (srcExplainEl) {
    srcExplainEl.textContent = `最新 ${newsItemsArr.length} 則 BTC 新聞評分，影子記錄未套用（不干擾 4h 主帳出場）；硬事件與評分主源為 TreeNews（WebSocket 秒級推送），交易所公告／RSS 補漏候選同樣入帳判定。`;
  }
}

function renderPositionPanel() {
  const box = document.getElementById("positionPanel");
  const stratEl = document.getElementById("strategyLabel");
  if (!box || !state.feed?.engine) return;

  const eng = state.feed.engine;
  const pos = eng.position;
  const st = eng.stats || {};
  const livePx = state.livePrice ?? state.feed.price?.live_at_export ?? state.feed.price?.last_closed_close;
  const sigTf = state.feed.cadence?.signal || "4h";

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
        ${hasPos ? `<span class="text-xs mono muted">名目倉位 ${(pos.notional_frac * 100).toFixed(1)}%（約 ${fmtUsd(notionalUsdt, 0)}）· 進場 ATR ${fmtUsd(pos.atr_signal, 2)}</span>` : `<span class="text-xs muted">等待下一個 ${esc(sigTf)} 布林突破訊號</span>`}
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
        <div class="text-xs muted">${hardDist !== null ? `距現價 ${fmtPct(hardDist, 2)}` : "2xATR 盤中保護"}</div>
      </div>

      <div class="kv-box">
        <div class="kv-label">有效出場線 Trail / 鎖定</div>
        <div class="kv-val txt-amber">${hasPos ? fmtUsd(pos.trail_px, 2) : "—"}</div>
        <div class="text-xs muted">${hasPos ? `${pos.exit_binding === "peak_lock" ? "峰值鎖定" : "移動停利"} · 下限 ${Number.isFinite(pos.lock_floor) ? fmtUsd(pos.lock_floor, 2) : "未啟動"}${trailDist !== null ? ` · ${fmtPct(trailDist, 2)}` : ""}` : `${esc(sigTf)} 2.5ATR / 鎖定1.5ATR(60%)`}</div>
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

// =========================================================================
// 首屏 BTC 圖表（2026-12-28 修空白）＋距觸發距離列
// - K線/布林軌來自 /api/quant chart 序列（公開 4h K 線，最新軌道與 feed 對帳）
// - quant 未到/失敗時以 feed 布林軌道＋現價畫水平線兜底，永不空白
// - 距觸發：feed.engine.bollinger 上/下軌、atr14 與現價（WS 優先，
//   否則 feed.live_at_export）；下一根 4h 收盤為 UTC 4 小時邊界
// =========================================================================
let lastChartDrawMs = 0;
function next4hCloseMs(nowMs = Date.now()) {
  const BAR = 4 * 3600 * 1000;
  return Math.ceil((nowMs + 1) / BAR) * BAR;
}
function fmtCountdown(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
  return `${h}:${String(m).padStart(2, "0")}:${String(sec).padStart(2, "0")}`;
}

function renderTriggerDistance() {
  const box = document.getElementById("triggerDistance");
  if (!box) return;
  const bb = state.feed?.engine?.bollinger;
  const livePx = state.livePrice ?? state.feed?.price?.live_at_export ?? state.feed?.price?.last_closed_close;
  const nextClose = next4hCloseMs();
  const cd = fmtCountdown(nextClose - Date.now());
  if (!bb || !Number.isFinite(Number(bb.upper)) || !Number.isFinite(Number(livePx))) {
    box.innerHTML = `<div class="kv-box"><div class="kv-label">距觸發距離</div>
      <div class="text-xs muted" style="margin-top:4px;">等待 feed 布林軌道…下一根 4h 收盤 ${fmtTpeMdHm(nextClose)} TPE（倒數 <span id="triggerCountdown">${cd}</span>）</div></div>`;
    return;
  }
  const upper = Number(bb.upper), lower = Number(bb.lower), atr = Number(bb.atr14);
  const px = Number(livePx);
  const longDist = upper - px;   // >0 還差多少到做多觸發上軌；<0 已在上軌上方
  const shortDist = px - lower;  // >0 還差多少到做空觸發下軌；<0 已在下軌下方
  const cell = (title, dist, band, cls) => {
    const pct = (dist / px) * 100;
    const atrMult = Number.isFinite(atr) && atr > 0 ? dist / atr : null;
    const beyond = dist < 0;
    return `<div class="kv-box">
      <div class="kv-label">${title}（軌道 ${fmtUsd(band, 2)}）</div>
      <div class="kv-val ${beyond ? "txt-amber" : cls}" style="font-size:16px;">${beyond ? "已越軌 " : "還差 "}${fmtUsd(Math.abs(dist), 2)}</div>
      <div class="text-xs muted">${fmtPct(pct, 2)} · ${atrMult == null ? "ATR —" : `${Math.abs(atrMult).toFixed(2)}×ATR`}${beyond ? " · 待 4h 收盤確認嚴格穿越" : ""}</div>
    </div>`;
  };
  box.innerHTML = `
    ${cell("距做多觸發（上軌）", longDist, upper, "txt-green")}
    ${cell("距做空觸發（下軌）", shortDist, lower, "txt-red")}
    <div class="kv-box">
      <div class="kv-label">下一根 4h 收盤（台北時間）</div>
      <div class="kv-val txt-sky" style="font-size:16px;">${fmtTpeMdHm(nextClose)}</div>
      <div class="text-xs muted">倒數 <span id="triggerCountdown">${cd}</span> · 現價 ${fmtUsd(px, 2)} · ATR14 ${fmtUsd(atr, 2)}</div>
    </div>`;
}

function drawBtcChart(force = false) {
  const canvas = document.getElementById("btcChart");
  const metaEl = document.getElementById("chartMeta");
  const legendEl = document.getElementById("chartLegend");
  if (!canvas) return;
  const now = Date.now();
  if (!force && now - lastChartDrawMs < 1000) return; // WS tick 節流重繪
  lastChartDrawMs = now;

  const wrap = canvas.parentElement;
  const W = wrap?.clientWidth || 800;
  const H = wrap?.clientHeight || 280;
  const dpr = Math.min(2, window.devicePixelRatio || 1);
  if (canvas.width !== Math.round(W * dpr) || canvas.height !== Math.round(H * dpr)) {
    canvas.width = Math.round(W * dpr);
    canvas.height = Math.round(H * dpr);
  }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = "#060a12";
  ctx.fillRect(0, 0, W, H);

  const bars = quantState.data?.chart?.bars || [];
  const bb = state.feed?.engine?.bollinger || {};
  const pos = state.feed?.engine?.position;
  const livePx = state.livePrice ?? state.feed?.price?.live_at_export ?? state.feed?.price?.last_closed_close;

  const padR = 74, padL = 8, padT = 10, padB = 22;
  const plotW = Math.max(50, W - padL - padR);
  const plotH = Math.max(50, H - padT - padB);

  // 價格範圍：K線/軌道/持倉線/現價全納入，上下留 6% 邊距，標籤不截斷
  const vals = [];
  for (const b of bars) vals.push(b.h, b.l, b.upper, b.lower);
  for (const v of [bb.upper, bb.mid, bb.lower, livePx, pos?.entry_px, pos?.hard_stop, pos?.trail_px]) {
    if (Number.isFinite(Number(v))) vals.push(Number(v));
  }
  if (!vals.length) {
    ctx.fillStyle = "#94a3b8";
    ctx.font = "13px sans-serif";
    ctx.fillText("圖表資料載入中（等待 feed / quant）…", padL + 8, padT + 24);
    if (metaEl) metaEl.textContent = "圖表載入中…";
    return;
  }
  let lo = Math.min(...vals), hi = Math.max(...vals);
  const span = Math.max(1e-6, hi - lo);
  lo -= span * 0.06; hi += span * 0.06;
  const y = (px) => padT + (1 - (px - lo) / (hi - lo)) * plotH;
  const x = (i) => padL + (bars.length <= 1 ? plotW / 2 : (i / (bars.length - 1)) * plotW);

  // 價格軸（右側）＋水平格線
  ctx.font = "11px ui-monospace, monospace";
  ctx.textBaseline = "middle";
  for (let g = 0; g <= 4; g++) {
    const px = lo + ((hi - lo) * g) / 4;
    const yy = y(px);
    ctx.strokeStyle = "rgba(51,65,85,0.45)";
    ctx.beginPath(); ctx.moveTo(padL, yy); ctx.lineTo(padL + plotW, yy); ctx.stroke();
    ctx.fillStyle = "#94a3b8";
    ctx.fillText(fmtUsd(px, 0), padL + plotW + 6, yy);
  }

  const line = (pts, color, width = 1.2, dash = []) => {
    ctx.strokeStyle = color; ctx.lineWidth = width; ctx.setLineDash(dash);
    ctx.beginPath();
    pts.forEach(([xx, yy], i) => (i === 0 ? ctx.moveTo(xx, yy) : ctx.lineTo(xx, yy)));
    ctx.stroke(); ctx.setLineDash([]);
  };
  const hline = (px, color, label, dash = [5, 4]) => {
    if (!Number.isFinite(Number(px))) return;
    const yy = y(Number(px));
    line([[padL, yy], [padL + plotW, yy]], color, 1.1, dash);
    ctx.fillStyle = color;
    ctx.font = "bold 11px sans-serif";
    ctx.fillText(`${label} ${fmtUsd(px, 0)}`, padL + 4, Math.max(padT + 7, Math.min(padT + plotH - 7, yy - 8)));
    ctx.font = "11px ui-monospace, monospace";
  };

  if (bars.length) {
    // 布林軌道
    line(bars.map((b, i) => [x(i), y(b.upper)]), "#34d399");
    line(bars.map((b, i) => [x(i), y(b.mid)]), "#38bdf8");
    line(bars.map((b, i) => [x(i), y(b.lower)]), "#fb7185");
    // K線
    const cw = Math.max(2, Math.min(9, (plotW / bars.length) * 0.62));
    bars.forEach((b, i) => {
      const up = b.c >= b.o;
      const color = up ? "#10b981" : "#f43f5e";
      ctx.strokeStyle = color; ctx.fillStyle = color; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(x(i), y(b.h)); ctx.lineTo(x(i), y(b.l)); ctx.stroke();
      const top = y(Math.max(b.o, b.c)), bot = y(Math.min(b.o, b.c));
      ctx.fillRect(x(i) - cw / 2, top, cw, Math.max(1, bot - top));
    });
    // 時間軸（台北時間，約 5 個刻度）
    ctx.fillStyle = "#94a3b8";
    const step = Math.max(1, Math.floor(bars.length / 5));
    for (let i = 0; i < bars.length; i += step) {
      const label = fmtTpeMdHm(bars[i].t_utc);
      ctx.fillText(label, Math.min(padL + plotW - 52, Math.max(padL, x(i) - 24)), padT + plotH + 11);
    }
    if (metaEl) {
      metaEl.textContent = `最近 ${bars.length} 根已收盤 4h · ${quantState.data?.data_source === "okx_fallback" ? "OKX 備援" : "Binance"} · 最新收盤 ${fmtTpeMdHm(bars[bars.length - 1].t_utc)} TPE`;
    }
  } else {
    // 兜底：feed 軌道水平線（quant 未到時不空白）
    hline(bb.upper, "#34d399", "上軌", []);
    hline(bb.mid, "#38bdf8", "中軌", []);
    hline(bb.lower, "#fb7185", "下軌", []);
    ctx.fillStyle = "#94a3b8";
    ctx.font = "12px sans-serif";
    ctx.fillText("K線載入中，先顯示 feed 布林軌道…", padL + 8, padT + plotH - 10);
    if (metaEl) metaEl.textContent = "K線載入中 · feed 軌道先行顯示";
  }

  if (pos?.dir) {
    hline(pos.entry_px, "#e2e8f0", "進場點");
    hline(pos.hard_stop, "#f43f5e", "硬停損");
    hline(pos.trail_px, "#f59e0b", pos.exit_binding === "peak_lock" ? "峰值鎖定" : "移動停利");
  }
  if (Number.isFinite(Number(livePx))) hline(Number(livePx), "#ffffff", "現價", [2, 3]);

  if (legendEl) {
    const items = [
      ["#10b981", "陽線"], ["#f43f5e", "陰線"],
      ["#34d399", `上軌 ${fmtUsd(bb.upper, 2)}`],
      ["#38bdf8", `中軌 ${fmtUsd(bb.mid, 2)}`],
      ["#fb7185", `下軌 ${fmtUsd(bb.lower, 2)}`],
      ["#ffffff", `現價 ${fmtUsd(livePx, 2)}`],
    ];
    if (pos?.dir) items.push(["#e2e8f0", `進場 ${fmtUsd(pos.entry_px, 2)}`], ["#f43f5e", `硬停損 ${fmtUsd(pos.hard_stop, 2)}`], ["#f59e0b", `有效出場線 ${fmtUsd(pos.trail_px, 2)}`]);
    legendEl.innerHTML = items.map(([c, t]) =>
      `<span class="chart-legend-item"><i style="background:${c};"></i>${esc(t)}</span>`).join("");
  }
}

function renderNewsList() {
  const box = document.getElementById("newsList");
  const countEl = document.getElementById("newsCountBadge");
  if (!box || !state.feed) return;

  const items = (state.feed.scores?.news_items || []).filter((i) => !i.excluded_from_scoring && i.is_cluster_representative !== false).slice(0, 10);
  if (countEl) countEl.textContent = `最新 ${items.length} 則`;

  if (!items.length) {
    box.innerHTML = `<div class="muted text-xs">接口暫無新聞項目。</div>`;
    return;
  }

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
    .join("");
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

// =========================================================================
// 影子量化（2026-12-27）：績效歸因／風控影子／訊號品質過濾影子
// - 資料來自 /api/quant（後端以公開 4h K 線複製主引擎口徑），每 5 分鐘重抓
// - 只展示影子假設，不套用主帳、不下單；與主帳不一致時以主帳為準
// =========================================================================
const QUANT_POLL_MS = 5 * 60 * 1000;
const quantState = { data: null, error: null };

const EXIT_LABEL = { hard_stop: "硬停損", trail: "移動停利", peak_lock: "峰值鎖定" };
const fmtRatioPct = (v, d = 1) => (v == null || !Number.isFinite(Number(v)) ? "—" : `${(Number(v) * 100).toFixed(d)}%`);
const fmtR = (v) => (v == null || !Number.isFinite(Number(v)) ? "—" : `${Number(v) > 0 ? "+" : ""}${Number(v).toFixed(2)}R`);
const pnlTone = (v) => (Number(v) > 0 ? "txt-green" : Number(v) < 0 ? "txt-red" : "muted");

function quantCmpCard(title, sub, s, note) {
  if (!s) return "";
  return `<div class="kv-box flex-col gap-1">
    <div class="flex flex-wrap items-center justify-between gap-1">
      <span class="font-bold text-xs">${esc(title)}</span>
      <span class="text-2xs muted">${esc(sub)}</span>
    </div>
    <div class="mono font-bold ${pnlTone(s.total_pnl_usdt)}" style="font-size:18px;">${fmtSignedUsd(s.total_pnl_usdt, 2)}</div>
    <div class="mono text-2xs muted">${s.trades ?? 0} 筆 · 勝率 ${fmtRatioPct(s.win_rate)} · 最大回撤 <span class="${Number(s.max_drawdown) < 0 ? "txt-red" : "muted"}">${fmtPct(s.max_drawdown, 2, true)}</span></div>
    <div class="mono text-2xs muted">2x 成本權益 ${fmtUsd(s.equity_cost2, 2)}</div>
    ${note ? `<div class="text-2xs muted break-any">${note}</div>` : ""}
  </div>`;
}

function quantGroupTable(groups, labelMap, title) {
  const keys = Object.keys(groups || {});
  if (!keys.length) return "";
  return `<div class="flex-col gap-1">
    <div class="q-sub-title">${esc(title)}</div>
    <div class="q-table-wrap"><table class="q-table mono">
      <thead><tr><th>分組</th><th>筆數</th><th>勝率</th><th>平均R</th><th>捕捉率</th><th>損益</th></tr></thead>
      <tbody>${keys.map((k) => {
        const g = groups[k];
        return `<tr><td>${esc(labelMap[k] || k)}</td><td>${g.n}</td><td>${fmtRatioPct(g.win_rate)}</td><td class="${pnlTone(g.avg_r)}">${fmtR(g.avg_r)}</td><td>${fmtRatioPct(g.capture_agg)}</td><td class="${pnlTone(g.sum_pnl_usdt)}">${fmtSignedUsd(g.sum_pnl_usdt, 0)}</td></tr>`;
      }).join("")}</tbody>
    </table></div>
  </div>`;
}

function quantTradesTable(rows, { showNews }) {
  if (!rows?.length) return "";
  return `<div class="q-table-wrap"><table class="q-table mono">
    <thead><tr>
      <th>#·方向</th><th>訊號根(TPE)</th><th>進場</th><th>出場</th><th>出場原因</th><th>持有</th>
      <th>R</th><th>MFE</th><th>捕捉率</th><th>品質</th><th>量能比</th><th>寬度百分位</th>
      ${showNews ? "<th>新聞分</th>" : ""}<th>風控倍數</th><th>損益</th>
    </tr></thead>
    <tbody>${rows.map((r) => {
      const q = r.quality || {};
      const news = r.news_at_signal;
      return `<tr>
        <td><span class="${r.dir === 1 ? "txt-green" : "txt-red"}">${r.n} ${r.dir === 1 ? "多" : "空"}</span></td>
        <td>${fmtTpeMdHm(r.signal_bar_utc)}</td>
        <td>${fmtUsd(r.entry_px, 0)}</td>
        <td>${fmtUsd(r.exit_px, 0)}</td>
        <td>${esc(EXIT_LABEL[r.exit_reason] || r.exit_reason)}</td>
        <td>${r.bars_held}根</td>
        <td class="${pnlTone(r.r_mult)}">${fmtR(r.r_mult)}</td>
        <td>${r.mfe_r == null ? "—" : `${Number(r.mfe_r).toFixed(2)}R`}</td>
        <td title="MFE<0.5R 時不計">${r.capture == null ? "—" : fmtRatioPct(r.capture, 0)}</td>
        <td><span class="pill ${q.grade === "A" ? "pill-green" : q.grade === "B" ? "pill-amber" : "pill-muted"}">${esc(q.grade || "—")}</span></td>
        <td class="${q.pass_vol ? "" : "muted"}">${q.vol_ratio == null ? "—" : Number(q.vol_ratio).toFixed(2) + "x"}</td>
        <td class="${q.pass_bw ? "" : "muted"}">${fmtRatioPct(q.bw_pct, 0)}</td>
        ${showNews ? `<td>${news ? `<span class="${spaceTone(news.value)}">${fmtSignedSpace(news.value)}</span>` : `<span class="muted">未記錄</span>`}</td>` : ""}
        <td title="${esc((r.risk_reasons || []).join("；"))}">${r.risk_mult == null ? "—" : "×" + Number(r.risk_mult).toFixed(2)}</td>
        <td class="${pnlTone(r.pnl_usdt)}">${fmtSignedUsd(r.pnl_usdt, 0)}</td>
      </tr>`;
    }).join("")}</tbody>
  </table></div>`;
}

function renderQuantPanel() {
  const box = document.getElementById("quantPanel");
  const tsEl = document.getElementById("quantTimestamp");
  if (!box) return;
  const d = quantState.data;
  if (!d) {
    if (tsEl) tsEl.textContent = quantState.error ? "暫時無法取得" : "計算中…";
    box.innerHTML = `<div class="muted text-xs">${quantState.error ? `影子計算暫時無法取得（${esc(quantState.error)}），不影響主帳顯示。` : "載入影子計算中…"}</div>`;
    return;
  }
  if (tsEl) {
    tsEl.textContent = `計算 ${fmtTpeMdHm(d.generated_at_utc)} · ${d.data_source === "binance_vision" ? "Binance" : "OKX 備援"} 4h${d.stale ? " · 上次結果" : ""}`;
  }
  const openFolds = new Set([...box.querySelectorAll("details[data-fold-id][open]")].map((el) => el.dataset.foldId));
  const foldAttr = (id) => `data-fold-id="${id}"${openFolds.has(id) ? " open" : ""}`;

  const g = d.live_gate || {};
  const fw = d.forward || {};
  const hi = d.history || {};
  const rec = fw.reconcile || {};
  const ic = d.indicator_check || {};
  const fr = d.filter_rule || {};
  const rr = d.risk_rule || {};

  const recPill = rec.match === true
    ? `<span class="pill pill-green">複製引擎與主帳一致（${rec.replica_trades} 筆）</span>`
    : rec.match === false
    ? `<span class="pill pill-red">與主帳不一致：複製 ${rec.replica_trades} 筆／主帳 ${rec.feed_trades ?? "—"} 筆，以主帳為準</span>`
    : `<span class="pill pill-muted">主帳對帳待 feed</span>`;
  const icPill = ic.match
    ? `<span class="pill pill-green">布林／ATR 與主帳吻合</span>`
    : `<span class="pill pill-amber">布林／ATR 與主帳有差異（可能不同 K 棒時點）</span>`;

  const gateHtml = `
    <div class="flex flex-wrap items-center justify-between gap-2">
      <span class="q-sub-title">風控影子閘門（下一根 4h 收盤 ${fmtTpeMdHm(g.next_close_utc)} 若出現訊號）</span>
      <span class="pill ${g.block_new_entries ? "pill-red" : Number(g.combined_mult) < 1 ? "pill-amber" : "pill-green"}">${g.block_new_entries ? "影子：禁開新倉" : `影子倉位 ×${Number(g.combined_mult ?? 1).toFixed(2)}`}</span>
    </div>
    <div class="q-gate-grid mono">
      <div class="kv-box">
        <div class="kv-label">連虧降倉</div>
        <div class="kv-val" style="font-size:15px;">×${Number(g.streak_mult ?? 1).toFixed(2)}</div>
        <div class="text-2xs muted">主帳連虧 ${g.cur_losing_streak ?? 0} 筆（≥2×0.5、≥4×0.25）</div>
      </div>
      <div class="kv-box">
        <div class="kv-label">波動縮倉</div>
        <div class="kv-val" style="font-size:15px;">×${Number(g.vol_mult ?? 1).toFixed(2)}</div>
        <div class="text-2xs muted">ATR% ${fmtRatioPct(g.atr_pct, 2)} · 為近120根中位數 ${g.atr_ratio == null ? "—" : Number(g.atr_ratio).toFixed(2)} 倍</div>
      </div>
      <div class="kv-box">
        <div class="kv-label">硬事件禁開新倉</div>
        <div class="kv-val ${g.block_new_entries ? "txt-red" : "txt-green"}" style="font-size:15px;">${g.block_new_entries ? "禁開" : "允許"}</div>
        <div class="text-2xs muted break-any">${(g.hard_events_active || []).length ? (() => { const t = String(g.hard_events_active[0]?.title || ""); return `當日活躍 ${(g.hard_events_active || []).length} 則：${esc(t.length > 40 ? t.slice(0, 40) + "…" : t)}`; })() : "當日無活躍高等級硬事件"}</div>
      </div>
      <div class="kv-box">
        <div class="kv-label">訊號品質（最新收盤根）</div>
        <div class="kv-val ${g.filter_would_pass_now ? "txt-green" : "muted"}" style="font-size:15px;">${g.filter_would_pass_now ? "過濾通過" : "過濾未過"}</div>
        <div class="text-2xs muted">量能 ${g.bar_vol_ratio == null ? "—" : Number(g.bar_vol_ratio).toFixed(2) + "x"} · 寬度百分位 ${fmtRatioPct(g.bar_bw_pct, 0)}</div>
      </div>
    </div>
    <div class="text-2xs muted">硬事件只擋新倉、不動既有持倉與硬停損；以上皆為影子假設，主引擎照原規則執行。</div>`;

  const fwMain = fw.main || {};
  const fwHtml = `
    <div class="flex flex-wrap items-center justify-between gap-2">
      <span class="q-sub-title">前瞻影子（自 4h 主帳起算 ${fmtTpeMdHm(fw.start_bar_utc)}，${fw.bars ?? 0} 根 K 棒）</span>
      <span class="flex flex-wrap gap-1">${recPill}${icPill}</span>
    </div>
    <div class="q-cmp-grid">
      ${quantCmpCard("主帳規則（複製）", "無風控、無過濾", fwMain, `平均 ${fmtR(fwMain.avg_r)} · 捕捉率 ${fmtRatioPct(fwMain.capture_agg)}`)}
      ${quantCmpCard("風控影子", "連虧／波動／硬事件", fw.risk_shadow, "同一串訊號，只改假設倉位")}
      ${quantCmpCard("訊號過濾影子", "布林寬度＋量能", fw.filter_shadow, `訊號 ${fw.filter_shadow?.signals_total ?? 0}，淘汰 ${fw.filter_shadow?.signals_rejected ?? 0}`)}
    </div>
    ${fw.trades?.length
      ? `<div class="q-sub-title">每筆歸因（新→舊）</div>${quantTradesTable(fw.trades, { showNews: true })}`
      : `<div class="text-xs muted">4h 主帳尚無完成交易（樣本 0），每筆歸因與影子對照待累積；依既定流程 25 筆檢討、不提前下結論。${fw.open ? `目前複製引擎持${fw.open.dir === 1 ? "多" : "空"}，品質 ${esc(fw.open.quality?.grade || "—")}。` : ""}</div>`}
    ${quantGroupTable(fw.by_news, { same: "新聞同向", neutral: "新聞中性", against: "新聞反向" }, "依進場時新聞分")}`;

  const hiHtml = `
    <details class="info-fold" ${foldAttr("quant-history")}>
      <summary class="info-fold-sum">
        <span class="info-fold-label">歷史重播參考（樣本內・非主帳・不構成績效證明）</span>
        <span class="text-2xs muted mono">${fmtTpeMdHm(hi.start_bar_utc)} 起 · ${hi.trades_total ?? 0} 筆</span>
      </summary>
      <div class="info-fold-body flex-col gap-3">
        <div class="pill pill-amber" style="align-self:flex-start;">近 ${hi.bars ?? 0} 根 4h K 棒重播，樣本小、重疊且未經多重檢定折減，只用來檢查邏輯；無歷史新聞分與硬事件資料，風控影子只含連虧／波動</div>
        <div class="q-cmp-grid">
          ${quantCmpCard("主帳規則（複製）", "無風控、無過濾", hi.main, `平均 ${fmtR(hi.main?.avg_r)} · 捕捉率 ${fmtRatioPct(hi.main?.capture_agg)}`)}
          ${quantCmpCard("風控影子", "連虧／波動", hi.risk_shadow, "")}
          ${quantCmpCard("訊號過濾影子", "布林寬度＋量能", hi.filter_shadow, `訊號 ${hi.filter_shadow?.signals_total ?? 0}，淘汰 ${hi.filter_shadow?.signals_rejected ?? 0}`)}
        </div>
        ${quantGroupTable(hi.filter_subset, { pass: "過濾通過", reject: "過濾淘汰" }, "主帳交易依過濾結果分組")}
        ${quantGroupTable(hi.by_grade, { A: "A 量能＋寬度皆通過", B: "B 通過一項", C: "C 皆未通過" }, "依訊號品質")}
        ${quantGroupTable(hi.by_exit, EXIT_LABEL, "依出場原因")}
        ${quantGroupTable(hi.by_dir, { long: "做多", short: "做空" }, "依方向")}
        <div class="q-sub-title">最近 ${hi.trades?.length ?? 0} 筆（新→舊）</div>
        ${quantTradesTable(hi.trades, { showNews: false })}
      </div>
    </details>`;

  const ruleHtml = `
    <details class="info-fold" ${foldAttr("quant-rules")}>
      <summary class="info-fold-sum"><span class="info-fold-label">規則、口徑與限制說明</span><span class="text-2xs muted mono">${esc(fr.id || "")} · ${esc(rr.id || "")}</span></summary>
      <div class="info-fold-body break-any">
        <div><strong>訊號品質過濾（預先登記 ${esc(fr.registered_at_tpe || "")}，不依回測結果調參）</strong>：${esc(fr.text || "")}。A＝兩項皆過、B＝過一項、C＝皆未過。</div>
        <div style="margin-top:6px;"><strong>風控影子（預先登記）</strong>：${esc(rr.text || "")}。只改假設倉位、不改訊號與出場；硬事件禁開以訊號根收盤時的伺服器快照判定（快照 ${d.snapshots?.count ?? 0} 筆，重啟會清空）。</div>
        <div style="margin-top:6px;"><strong>績效歸因</strong>：R＝實現漲跌 ÷ 硬停損距離；MFE＝持倉期間最大有利漲跌（盤中高低點）；捕捉率＝實現 ÷ MFE（單筆 MFE<0.5R 不計，彙總用 Σ實現÷ΣMFE）；新聞分為訊號根收盤時的 EMA 平滑分（feed 事件或伺服器快照，無則顯示未記錄）。</div>
        <div style="margin-top:6px;"><strong>複製口徑</strong>：BB20,2 母體標準差嚴格穿越、次根開盤成交；冷卻訊號根≥出場根+2；硬停損 2×ATR14（Wilder）盤中觸價；2.5×ATR 移停＋1.5ATR/60% 峰值鎖定收盤確認；risk 1%、notional≤1.0；成本 0.07%/邊（另記 0.14%）。對帳不一致時以主帳為準。</div>
        <div style="margin-top:6px;">${esc(d.disclaimer || "")}</div>
      </div>
    </details>`;

  // 反事實帳本（2026-12-28）：被風控閘門/訊號過濾擋下的假設訊號影子結果
  const cf = fw.counterfactual;
  const cfCatLabel = { filter_rejected: "訊號過濾淘汰", risk_blocked: "風控禁開（硬事件）", risk_reduced: "風控縮倉（連虧/波動）" };
  let cfHtml = "";
  if (cf) {
    const s = cf.summary || {};
    const ref = cf.taken_reference || {};
    const archived = state.feed?.counterfactual_ledger;
    const catCard = (key) => {
      const c = cf.by_category?.[key] || {};
      return `<div class="kv-box flex-col gap-1">
        <div class="flex flex-wrap items-center justify-between gap-1">
          <span class="font-bold text-xs">${cfCatLabel[key]}</span>
          <span class="pill ${c.ready ? "pill-green" : "pill-muted"}">${c.ready ? "可比較期望值" : `累積 ${c.progress || "0/10"}`}</span>
        </div>
        <div class="mono font-bold ${pnlTone(c.sum_blocked_pnl_usdt)}" style="font-size:16px;">${fmtSignedUsd(c.sum_blocked_pnl_usdt, 2)}</div>
        <div class="mono text-2xs muted">完成 ${c.n_closed ?? 0} 筆${c.n_open ? ` · 進行中 ${c.n_open}` : ""} · 勝率 ${fmtRatioPct(c.win_rate)} · 期望值 ${c.expectancy_usdt == null ? "—" : fmtSignedUsd(c.expectancy_usdt, 2) + "/筆"} · 捕捉率 ${fmtRatioPct(c.avg_capture)}</div>
      </div>`;
    };
    const cfRows = (cf.entries || []).map((e) => `<tr>
      <td>${fmtTpeMdHm(e.signal_bar_utc)}</td>
      <td><span class="${e.dir === 1 ? "txt-green" : "txt-red"}">${e.dir === 1 ? "多" : "空"}</span></td>
      <td style="white-space:normal;min-width:150px;">${(e.categories || []).map((c) => esc(cfCatLabel[c] || c)).join("＋")}</td>
      <td>${e.entry_px == null ? "待進場" : fmtUsd(e.entry_px, 0)}</td>
      <td>${e.status === "closed" ? `${fmtUsd(e.exit_px, 0)}（${esc(EXIT_LABEL[e.exit_reason] || e.exit_reason)}）` : e.status === "open" ? `持倉中 ${fmtUsd(e.mark_px, 0)}` : "—"}</td>
      <td class="${pnlTone(e.net_ret)}">${e.net_ret == null ? (e.unreal_ret == null ? "—" : fmtPct(e.unreal_ret, 2, true) + " 未實現") : fmtPct(e.net_ret, 2, true)}</td>
      <td class="${pnlTone(e.blocked_pnl_usdt)}">${e.blocked_pnl_usdt == null ? "—" : fmtSignedUsd(e.blocked_pnl_usdt, 0)}</td>
      <td>${e.capture == null ? "—" : fmtRatioPct(e.capture, 0)}</td>
    </tr>`).join("");
    cfHtml = `<div class="subcard flex-col gap-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <span class="q-sub-title">反事實帳本（被擋訊號的假設結果）</span>
        <span class="pill ${s.ready ? "pill-green" : "pill-amber"}">${s.ready ? "已達 10 筆，可比較期望值" : `累積中 ${s.progress || "0/10"} 筆，未滿不下結論`}</span>
      </div>
      <div class="text-2xs muted break-any">主帳規則訊號若被訊號品質過濾淘汰、硬事件禁開或連虧/波動縮倉，記錄假設進出場、淨報酬與峰值捕獲率（與主帳同口徑）；類別可重疊、縮倉只計被縮掉份額。純影子記錄，不干擾主帳。${cf.hard_event_unknown_signals ? `硬事件快照缺失 ${cf.hard_event_unknown_signals} 筆訊號標 unknown、不臆測擋下。` : ""}${archived ? `feed 歸檔 ${archived.archived_entries ?? 0} 條（${esc(archived.updated_at_utc ? fmtTpeMdHm(archived.updated_at_utc) : "—")}）。` : ""}</div>
      <div class="q-cmp-grid">
        ${catCard("filter_rejected")}${catCard("risk_blocked")}${catCard("risk_reduced")}
      </div>
      <div class="mono text-2xs muted">不重複合計：完成 ${s.n_closed ?? 0} 筆 · 勝率 ${fmtRatioPct(s.win_rate)} · 期望值 ${s.expectancy_usdt == null ? "—" : fmtSignedUsd(s.expectancy_usdt, 2) + "/筆"} · 捕捉率 ${fmtRatioPct(s.avg_capture)}；對照組（未被擋）：${ref.n_closed ?? 0} 筆 · 期望值 ${ref.expectancy_usdt == null ? "—" : fmtSignedUsd(ref.expectancy_usdt, 2) + "/筆"}</div>
      ${cf.entries?.length
        ? `<div class="q-table-wrap"><table class="q-table mono"><thead><tr><th>訊號根(TPE)</th><th>方向</th><th>被擋原因</th><th>假設進場</th><th>假設出場</th><th>淨報酬</th><th>被擋份額損益</th><th>捕捉率</th></tr></thead><tbody>${cfRows}</tbody></table></div>`
        : `<div class="text-xs muted">尚無被擋訊號入帳（前瞻累積中）；出現主帳訊號且影子閘門/過濾會擋下時自動記錄。</div>`}
    </div>`;
  }

  box.innerHTML = `
    <div class="subcard flex-col gap-2">${gateHtml}</div>
    <div class="subcard flex-col gap-2">${fwHtml}</div>
    ${cfHtml}
    ${hiHtml}
    ${ruleHtml}`;
}

async function fetchQuant(force = false) {
  try {
    const resp = await fetch(`/api/quant${force ? "?force=1" : ""}`, { cache: "no-store" });
    const data = await resp.json();
    if (data?.ok) {
      quantState.data = data;
      quantState.error = data.stale ? data.error || null : null;
    } else {
      quantState.error = data?.error || `HTTP ${resp.status}`;
    }
  } catch (err) {
    quantState.error = err?.message || String(err);
  }
  renderQuantPanel();
  drawBtcChart(true); // K線序列到達後重繪首屏圖表
}


// ETH 前瞻影子帳（2026-12-27 使用者同意）：讀 feed.eth_forward_shadow，
// 同 BTC 4h+lock 口徑 10000 起算，只記錄不下單、不干擾 BTC 主帳。
function renderEthShadow() {
  const box = document.getElementById("ethShadowPanel");
  const tsEl = document.getElementById("ethShadowTimestamp");
  if (!box) return;
  const e = state.feed?.eth_forward_shadow;
  if (!e) {
    if (tsEl) tsEl.textContent = "—";
    box.innerHTML = `<div class="muted text-xs">feed 尚未包含 ETH 影子帳（eth_forward_shadow），不影響 BTC 主帳顯示。</div>`;
    return;
  }
  if (tsEl) tsEl.textContent = `更新 ${esc(e.updated_at || "—")}`;
  const pos = e.position;
  const bb = e.bollinger || {};
  const st = e.stats || {};
  const posText = pos
    ? `${pos.dir === 1 ? "做多" : "做空"} 進場 ${fmtUsd(pos.entry_px)} · 硬停損 ${fmtUsd(pos.hard_stop)} · 有效出場線 ${fmtUsd(pos.trail_px)}${pos.lock_floor != null ? ` · 鎖定下限 ${fmtUsd(pos.lock_floor)}` : ""}`
    : (e.pending_entry ? `待進場（${e.pending_entry.dir === 1 ? "做多" : "做空"}，次根 4h 開盤）` : "空手，無掛單");
  const bbText = bb.position === "above_upper" ? "收盤在上軌之上" : bb.position === "below_lower" ? "收盤在下軌之下" : "布林通道內";
  box.innerHTML = `
    <div class="q-gate-grid mono">
      <div class="kv-box"><div class="kv-label">影子權益（1x 成本）</div><div class="kv-val" style="font-size:15px;">${fmtUsd(e.equity_usdt)}</div></div>
      <div class="kv-box"><div class="kv-label">權益（2x 成本對照）</div><div class="kv-val" style="font-size:15px;">${fmtUsd(e.equity_cost2_usdt)}</div></div>
      <div class="kv-box"><div class="kv-label">完成交易／勝場</div><div class="kv-val" style="font-size:15px;">${st.trades ?? 0} 筆／${st.wins ?? 0} 勝</div></div>
      <div class="kv-box"><div class="kv-label">ETH 現價（feed 快照）</div><div class="kv-val" style="font-size:15px;">${fmtUsd(e.price?.live_at_export)}</div></div>
    </div>
    <div class="text-xs">持倉：${esc(posText)}</div>
    <div class="text-xs muted">布林上軌 ${fmtUsd(bb.upper)} · 中軌 ${fmtUsd(bb.mid)} · 下軌 ${fmtUsd(bb.lower)} · ATR14 ${bb.atr14 ?? "—"} · ${esc(bbText)}。同 BTC 4h BB20,2 穿越＋2ATR 硬停損＋2.5ATR 移停＋峰值鎖定 1.5ATR/60%，2026-12-27 起 10,000 USDT 前瞻起算；歷史回測非前瞻證明，套用與否待樣本與使用者決定。</div>`;
}


function renderAll() {
  renderTopStatus();
  renderLivePrice();
  renderAgentCards();
  renderPositionPanel();
  renderBollingerBar();
  renderTriggerDistance();
  drawBtcChart(true);
  renderNewsList();
  renderEventTerminal();
  renderEthShadow();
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


// ── 新聞評分側邊拖拉 ─────────────────────────────────────────────
// 桌面（>=960px）：左右拖分隔把手調整評分/清單比例，磁吸 35%/41.7%/50%，放開彈簧定位。
// 手機：上下拖調整新聞清單高度，磁吸 320/500/640px。雙擊還原預設，比例存 localStorage。
// 只改顯示層，不碰評分資料與過濾邏輯。
function initNewsDrag() {
  const grid = document.getElementById("newsUnifiedGrid");
  const handle = document.getElementById("newsDragHandle");
  if (!grid || !handle) return;
  const mq = window.matchMedia("(min-width: 960px)");
  const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
  const snap = (v, points, tol) => {
    for (const pt of points) if (Math.abs(v - pt) <= tol) return pt;
    return v;
  };
  const save = (k, v) => { try { localStorage.setItem(k, String(v)); } catch {} };
  const load = (k) => { try { const v = parseFloat(localStorage.getItem(k)); return Number.isFinite(v) ? v : null; } catch { return null; } };

  const savedSplit = load("newsSplitPct");
  if (savedSplit != null) grid.style.setProperty("--news-split", clamp(savedSplit, 28, 62) + "%");
  const savedH = load("newsListH");
  if (savedH != null) grid.style.setProperty("--news-list-h", clamp(savedH, 240, 720) + "px");

  const applySplit = (pct, animate) => {
    pct = clamp(pct, 28, 62);
    if (animate) {
      grid.classList.add("news-split-anim");
      setTimeout(() => grid.classList.remove("news-split-anim"), 420);
    }
    grid.style.setProperty("--news-split", pct + "%");
    save("newsSplitPct", pct);
    return pct;
  };
  const applyHeight = (h) => {
    h = clamp(Math.round(h), 240, 720);
    grid.style.setProperty("--news-list-h", h + "px");
    save("newsListH", h);
    return h;
  };
  const currentSplit = () => {
    const v = parseFloat(grid.style.getPropertyValue("--news-split"));
    return Number.isFinite(v) ? v : 41.666;
  };
  const currentHeight = () => {
    const v = parseFloat(grid.style.getPropertyValue("--news-list-h"));
    return Number.isFinite(v) ? v : 500;
  };

  let drag = null;
  handle.addEventListener("pointerdown", (e) => {
    drag = {
      x: e.clientX, y: e.clientY,
      split: currentSplit(), height: currentHeight(),
      rect: grid.getBoundingClientRect(),
    };
    handle.classList.add("dragging");
    handle.setPointerCapture(e.pointerId);
    e.preventDefault();
  });
  handle.addEventListener("pointermove", (e) => {
    if (!drag) return;
    if (mq.matches) {
      const pct = ((e.clientX - drag.rect.left) / drag.rect.width) * 100;
      applySplit(pct, false);
    } else {
      applyHeight(drag.height + (e.clientY - drag.y));
    }
  });
  const endDrag = () => {
    if (!drag) return;
    drag = null;
    handle.classList.remove("dragging");
    if (mq.matches) applySplit(snap(currentSplit(), [35, 41.666, 50], 2.5), true);
    else applyHeight(snap(currentHeight(), [320, 500, 640], 28));
  };
  handle.addEventListener("pointerup", endDrag);
  handle.addEventListener("pointercancel", endDrag);
  handle.addEventListener("dblclick", () => {
    if (mq.matches) applySplit(41.666, true);
    else applyHeight(500);
  });
  handle.addEventListener("keydown", (e) => {
    const step = e.shiftKey ? 5 : 2;
    if (mq.matches && (e.key === "ArrowLeft" || e.key === "ArrowRight")) {
      applySplit(currentSplit() + (e.key === "ArrowRight" ? step : -step), true);
      e.preventDefault();
    } else if (!mq.matches && (e.key === "ArrowUp" || e.key === "ArrowDown")) {
      applyHeight(currentHeight() + (e.key === "ArrowDown" ? step * 10 : -step * 10));
      e.preventDefault();
    }
  });
}
initNewsDrag();

document.getElementById("refreshBtn")?.addEventListener("click", () => fetchFeed(true));
document.getElementById("refreshBtn")?.addEventListener("click", () => fetchQuant(true));

updateTaipeiClock();
connectBinanceWs();
fetchFeed(false);
fetchQuant();
setInterval(fetchQuant, QUANT_POLL_MS);

// 1s tick for Taipei clock + 60s auto-refresh countdown
window.addEventListener("resize", () => drawBtcChart(true));

setInterval(() => {
  updateTaipeiClock();
  renderTopStatus(); // 每秒刷新價格/分數新鮮度燈與數據年齡
  const cdSpan = document.getElementById("triggerCountdown");
  if (cdSpan) cdSpan.textContent = fmtCountdown(next4hCloseMs() - Date.now());
  else renderTriggerDistance();
  state.countdown--;
  if (state.countdown <= 0) {
    state.countdown = POLL_SECONDS;
    fetchFeed(false);
  } else {
    const cdEl = document.getElementById("countdownText");
    if (cdEl) cdEl.textContent = `${state.countdown}s`;
  }
}, 1000);
