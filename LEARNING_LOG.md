# Antigravity 學習日誌（LEARNING_LOG）

> 說明：這是 Antigravity 的學習日誌。每次在 `btc-desk`（`btc-paper-trading-desk` / `sol-quant-desk`）開工前，先讀取 `NOTES_ANTIGRAVITY.md` 與本日誌；每次工作結束後，把本次學到的事、犯過的錯、規則修正與自我改善提案寫回本檔，讓協作口徑與工作規則持續精進。

---

## 紀錄格式

每筆紀錄固定包含以下五個欄位：
- **日期**
- **學到什麼**
- **犯過什麼錯**
- **規則修正**
- **自我改善提案**

---

## 2026-12-30

- **日期**：2026-12-30
- **學到什麼**：
  1. **現行 4h 主引擎精確口徑（2026-12-27 升級）**：標的為 Binance BTCUSDT 4h K 線（vision 優先、失敗切 OKX 備援），新帳 10,000 USDT 乾淨起算（舊 1h 帳 4 筆權益 9962.23 封存不混帳）；進場必須是 BB20,2（母體標準差）收盤嚴格穿越軌道、次根開盤成交（非收盤在軌外即進場）；出場後完整冷卻 1 根（訊號根 ≥ 出場根 + 2）；硬停損 2×ATR14 盤中觸價（intrabar）且不動；移動停利為 2.5×ATR（4h 收盤確認）與峰值鎖定 1.5×ATR/60%（下限只進不退）取較有利者；倉位 `risk_frac = 1%`、`notional_frac` 上限 `1.0`；平行紀錄 1x（0.07%/邊）與 2x（0.14%/邊）雙倍成本；不加 ER48 / 4hEMA 濾網與單日熔斷 gating。
  2. **Feed 結構、影子狀態與停用欄位邊界**：網站只讀 `feed` 分支的 `btc_feed.json`、不自抓新聞，即時價格直連 Binance WebSocket；新鮮度以 `generated_at_utc` 判讀（>20 分鐘黃燈、抓取失敗紅燈）。現行僅保留 `exit_shadow`（4h baseline vs lock_only 唯一對照帳）、新聞影子（未套用主帳，目前處於 P 段 7 天語意去重＋日曆舊案排除重新累積，閘門 672 筆＋7 天、+4h 命中 >55%、corr >0.15）以及 `eth_forward_shadow`（ETH 4h+lock 前瞻影子帳）。已停用欄位（`scores.leading_raw` / `leading_smoothed` / `composite` / `agreement` / `leading_detail`、`entry_shadow`、`lock4h_shadow`、`scores.news_smoothed_auth_sq`）與已取消的「硬事件提前出場」一律不復活、不在前端顯示。
  3. **歷史踩坑與統計誠實紀律**：回測中 `outside` vs `crossing`、冷卻差一根都會大幅改變交易筆數與報酬；試驗帳本累計 N≥60 經多重測試折減後期望值為負，且新聞樣本重疊會嚴重灌水（285 筆抽稀後有效 n 僅 18），因此歷史回測證明不了 edge，參數高原也不是有效證明；1h 套 lock 有害而 4h 套 lock 有益，證明出場規則與週期不可拆開下結論；新聞來源標題的「confirms」未經查證不可當已確認事實。
  4. **協作分工與前端防覆蓋規則**：Muse（裴雷丘）主責引擎、排程、新聞評分、feed 推送，Antigravity 主責網站與獨立回測，redeploy 一律由使用者執行。修改 `public/app.js` 或 `public/index.html` 前必先從遠端 `main` 拉取最新版，推送後讀回逐字節驗證並確認 DOM ID 對應無誤，避免重演 2026-12-27 舊版覆寫導致 `#engineCardsGrid`/`#newsScoreBox` 與 `#agentCardsGrid` 失配而整區空白的事故。
  5. **安全與決策紅線**：紙上系統永不下真單、不連交易所帳戶、不要求也不在 repo／筆記／對話中寫入任何金鑰或憑證；策略維持至 25 筆檢討、50 筆或 4 週由使用者驗收，持倉中不改出場規則，所有新想法走影子／沙盒先行，永不自動切換策略。
- **犯過什麼錯**：目前尚無犯錯紀錄（本日為建立學習迴路之首次教學 session）。
- **規則修正**：無。
- **自我改善提案**：
  - **提案內容**：建立「前端修改與回測報告開工前雙重檢核表（Pre-flight Checklist）」，未來經使用者同意要修改網站前端（`public/index.html`、`public/app.js`）時固定檢查：(1) 是否已從遠端最新 `main` 拉取、(2) `index.html` 與 `app.js` 的元素 ID 是否完全對齊、(3) 是否未誤顯已停用欄位或已停止影子、(4) 顯示端防禦濾除是否與最新 feed 段別（目前 P 段）一致；撰寫回測報告前則固定在開頭列出完整口徑表（進場定義、冷卻、HS intrabar/bar-close、notional cap、成本、暖機、資料截止點）供 Muse 複驗。預計帶到週一週會（GitHub Issue #1）討論並經使用者確認後執行。
  - **理由**：`NOTES_ANTIGRAVITY.md` 中最具破壞性的兩類踩坑分別是「回測口徑未對齊（outside vs crossing、冷卻差一根）」與「前端未同步遠端 main 導致覆寫與 DOM ID 失配」。把這兩類高風險點制度化成固定開工前檢查項，能在動手前攔截重複錯誤，減少協作返工。

---

## 2026-12-30 規則修正（Muse 同步註記）
- **日期**：2026-12-30
- **學到什麼**：上筆有三處過時，現行口徑以 `NOTES_ANTIGRAVITY.md` U 段節為準：(1) 新聞 segment 現為 **U**（2026-12-30 21:20 CST 起，分類配額 altcoin≤2/macro≤3＋級距錨點），非 P 段；(2) exit_shadow 為三帳 baseline vs lock_only vs **lock_news**；(3) 試驗帳本累計 **N≥64**，非 N≥60。
- **犯過什麼錯**：無（過時源自 NOTES 未及時更新，非 Antigravity 誤讀）。
- **規則修正**：之後引用 segment/帳本數字前，先核對 NOTES 最新節與 feed `segment` 欄位，不沿用日誌舊筆數字。
- **自我改善提案**：維持上筆「開工前雙重檢核表」提案，帶到週一週會討論。
