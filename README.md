# BTC Paper Trading Desk（BTC 紙上交易與影子驗證）

單頁式深色 BTCUSDT 紙上交易與影子驗證監控台，已部署於 Google Cloud Run（`https://sol-quant-desk.cloud.run`）。

> **免責聲明**：本專案顯示之數據皆為紙上交易與影子驗證數據，非投資建議、不保證獲利；影子分數未套用到真實停損停利。

## 功能特色

1. **頂欄監控**：BTCUSDT 即時成交價（前端直連 Binance WebSocket `wss://data-stream.binance.vision/ws/btcusdt@aggTrade`）、每秒更新之台北時間（TPE）與連線／價格新鮮度／引擎／分數新鮮度四燈號。價格與分數分開標新鮮度：價格最後一筆成交 ≤10 秒綠燈、10–60 秒黃燈、>60 秒紅燈「價格已凍結」；分數 feed `generated_at_utc` 距今 ≤20 分鐘綠燈、>20 分鐘黃燈「數據可能凍結」、抓取失敗（或上游失敗改用快取）紅燈。
2. **四張 Agent 決策卡**：策略引擎（BB20,2 方向與持倉）、新聞評分、領先指標（含 Funding / OI 量價 / 多空比 / Taker 子因子）、合成決策與同向確認。
3. **持倉與紙上權益面板**：進場價、硬停損（2xATR）、移動停利（2.5xATR）、依即時成交價動態計算之未實現損益、紙上權益、2x 成本壓力權益、完成交易數與勝率。
4. **布林通道位置條（BB20,2）**：上軌／中軌／下軌、現價 `%B` 位置與 `ATR14`。
5. **最新 10 則新聞列表**：外連原文標題、來源、台北發布時間、方向分數、可信度與綜合分。
6. **事件日誌終端機**：整合引擎進出場／移動停利更新事件與分數更新事件。
7. **影子測試面板（影子驗證未套用）**：進場過濾（`entry_shadow`）與出場鎖定（`exit_shadow`）之捕捉率、假設損益與假設停利調整。

## 專案結構

- `server.js` — Express 伺服器與 `/api/btc-feed` 後端代理（解決來源 CORS 限制並提供 20 秒去重快取與斷線降級）。
- `public/index.html` — 單頁深色響應式交易台版面（手機版零橫向溢出）。
- `public/app.js` — Binance `aggTrade` WebSocket 串流、每 60 秒自動重抓 `/api/btc-feed` 與所有面板即時渲染。
- `package.json` — 僅相依 `express`。

## 本機執行

```bash
npm install
npm start
# 預設監聽 http://localhost:8080
```
