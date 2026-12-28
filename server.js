import express from "express";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { getQuant, recordFeedSnapshot } from "./quant/service.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();

// feed 來源：repo 已改私人（2026-12-28），raw 公開連結回 404，改授權抓取。
// 部署時在 Cloud Run 設定環境變數 BTC_FEED_TOKEN（或 GITHUB_TOKEN）：
//   fine-grained PAT、只限本 repo、Contents 唯讀即可；勿寫進程式碼/repo/前端。
// 有 token 時走 GitHub Contents API（raw media type）帶 Authorization 抓 feed 分支；
// 無 token 時退回 raw 公開連結（repo 公開時才抓得到）。
// 可用 BTC_FEED_URL 覆寫端點、BTC_FEED_API_URL 覆寫授權端點。
const DEFAULT_FEED_RAW_URL =
  "https://raw.githubusercontent.com/z2233x/btc-paper-trading-desk/feed/btc_feed.json";
const BTC_FEED_API_URL =
  process.env.BTC_FEED_API_URL ||
  "https://api.github.com/repos/z2233x/btc-paper-trading-desk/contents/btc_feed.json?ref=feed";
const BTC_FEED_URL = process.env.BTC_FEED_URL || null;
const FEED_TOKEN = (process.env.BTC_FEED_TOKEN || process.env.GITHUB_TOKEN || "").trim();

// 組上游請求：token 只送往 GitHub 官方 host，絕不外洩到其他端點、回應或 log。
function feedRequest(now) {
  const useApi = Boolean(FEED_TOKEN) && !BTC_FEED_URL;
  const base = useApi ? BTC_FEED_API_URL : BTC_FEED_URL || DEFAULT_FEED_RAW_URL;
  const sep = base.includes("?") ? "&" : "?";
  const headers = {
    Accept: useApi ? "application/vnd.github.raw+json" : "application/json",
    "Cache-Control": "no-cache",
    "User-Agent": "sol-quant-desk",
  };
  if (useApi) headers["X-GitHub-Api-Version"] = "2022-11-28";
  let host = "";
  try {
    host = new URL(base).hostname;
  } catch {
    host = "";
  }
  if (FEED_TOKEN && (host === "api.github.com" || host === "raw.githubusercontent.com")) {
    headers.Authorization = `Bearer ${FEED_TOKEN}`;
  }
  return { url: `${base}${sep}_t=${now}`, headers };
}

const feedCache = {
  data: null,
  fetchedAtMs: 0,
  lastError: null,
};

async function fetchUpstreamFeed(force = false) {
  const now = Date.now();
  // Keep a short 20s dedupe cache so concurrent visitors don't hammer upstream,
  // while 60s frontend polling always gets fresh data.
  if (!force && feedCache.data && now - feedCache.fetchedAtMs < 20_000) {
    return {
      ok: true,
      cached: true,
      stale: false,
      fetchedAtMs: feedCache.fetchedAtMs,
      feed: feedCache.data,
    };
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 8000);
  try {
    const { url, headers } = feedRequest(now);
    const resp = await fetch(url, {
      signal: controller.signal,
      headers,
    });
    if (!resp.ok) {
      throw new Error(`Upstream HTTP ${resp.status}`);
    }
    const json = await resp.json();
    feedCache.data = json;
    feedCache.fetchedAtMs = Date.now();
    feedCache.lastError = null;
    try {
      recordFeedSnapshot(json); // 影子歸因用：記錄新聞分／硬事件快照（僅記憶體）
    } catch {
      // ignore
    }
    return {
      ok: true,
      cached: false,
      stale: false,
      fetchedAtMs: feedCache.fetchedAtMs,
      feed: json,
    };
  } catch (err) {
    feedCache.lastError = err?.message || String(err);
    if (feedCache.data) {
      return {
        ok: true,
        cached: true,
        stale: true,
        error: feedCache.lastError,
        fetchedAtMs: feedCache.fetchedAtMs,
        feed: feedCache.data,
      };
    }
    return {
      ok: false,
      stale: false,
      error: feedCache.lastError,
      fetchedAtMs: null,
      feed: null,
    };
  } finally {
    clearTimeout(timer);
  }
}

app.use(express.static(path.join(__dirname, "public")));

app.get("/api/btc-feed", async (req, res) => {
  const force = req.query.force === "1";
  const result = await fetchUpstreamFeed(force);
  res.setHeader("Cache-Control", "no-store");
  if (!result.ok) {
    return res.status(502).json(result);
  }
  return res.json(result);
});

// 影子量化：績效歸因／風控影子／訊號品質過濾影子（紙上、只讀、不套用主帳）
app.get("/api/quant", async (req, res) => {
  const force = req.query.force === "1";
  const result = await getQuant(async () => (await fetchUpstreamFeed(false)).feed, force);
  res.setHeader("Cache-Control", "no-store");
  if (!result.ok) {
    return res.status(502).json(result);
  }
  return res.json(result);
});

app.get("/api/health", (_req, res) => {
  res.json({
    ok: true,
    hasFeed: Boolean(feedCache.data),
    fetchedAtMs: feedCache.fetchedAtMs || null,
    // 只回布林與錯誤摘要（不含 token），供部署後確認授權是否已設定
    feedAuthConfigured: Boolean(FEED_TOKEN),
    feedError: feedCache.lastError,
  });
});

app.get("*", (_req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

const port = Number(process.env.PORT || 8080);
const host = process.env.K_SERVICE ? "0.0.0.0" : "127.0.0.1";
app.listen(port, host, () => {
  console.log(
    `BTC Paper Trading Desk listening on http://localhost:${port} (feed auth ${FEED_TOKEN ? "configured" : "NOT configured"})`
  );
  fetchUpstreamFeed(true);
  // 每 5 分鐘背景抓 feed，累積新聞分／硬事件快照供影子歸因（伺服器重啟會清空）
  setInterval(() => fetchUpstreamFeed(true).catch(() => {}), 5 * 60 * 1000);
});
