import express from "express";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { getQuant, recordFeedSnapshot } from "./quant/service.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();

// 可用環境變數 BTC_FEED_URL 覆寫（預設接 GitHub feed 分支，每 15 分鐘自動更新）
const BTC_FEED_URL =
  process.env.BTC_FEED_URL ||
  "https://raw.githubusercontent.com/z2233x/btc-paper-trading-desk/feed/btc_feed.json";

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
    const sep = BTC_FEED_URL.includes("?") ? "&" : "?";
    const resp = await fetch(`${BTC_FEED_URL}${sep}_t=${now}`, {
      signal: controller.signal,
      headers: {
        Accept: "application/json",
        "Cache-Control": "no-cache",
      },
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
  });
});

app.get("*", (_req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

const port = Number(process.env.PORT || 8080);
const host = process.env.K_SERVICE ? "0.0.0.0" : "127.0.0.1";
app.listen(port, host, () => {
  console.log(`BTC Paper Trading Desk listening on http://localhost:${port}`);
  fetchUpstreamFeed(true);
  // 每 5 分鐘背景抓 feed，累積新聞分／硬事件快照供影子歸因（伺服器重啟會清空）
  setInterval(() => fetchUpstreamFeed(true).catch(() => {}), 5 * 60 * 1000);
});
