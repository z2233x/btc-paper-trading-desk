# Antigravity 口徑筆記（Muse 維護，2026-12-26）

> 用途：讓 Antigravity 每次開工先讀這份，對齊引擎口徑、feed 格式、部署規則與邊界。
> 主紀錄在 Muse（裴雷丘）這邊：引擎、排程、新聞評分、記憶。Antigravity 做網站與獨立回測。
> 兩邊用 GitHub 交接：Muse 推 feed 與程式碼，使用者 redeploy；Antigravity 的回測報告/程式推回 repo，Muse 複驗，差異回饋成筆記（本檔）。

## 1. 引擎規格（現行 4h+lock1.5/60 紙上主引擎，2026-12-27 升級，精確口徑）

- 標的：Binance BTCUSDT（vision 行情優先，418/失敗切 OKX 備援，輸出標 `price_source`）。
- 週期：4h K 線（Binance vision 優先、失敗切 OKX 4H；`cadence.signal="4h"`）。舊 1h 帳 4 筆權益 9962.23 封存不混帳，新 4h 主帳 10,000 USDT 乾淨起算（2026-12-27 10:52 CST 切換，空手無掛單）。不加 ER48 或 4hEMA 濾網。
- 進場：BB20,2（**母體標準差**）收盤**嚴格穿越**軌道才進場（前一根在軌內、這根收盤在軌外），**次根開盤**成交。不是「收盤在軌道外即進場」（outside）。
- 冷卻：出場後**完整冷卻 1 根**，即訊號根 ≥ 出場根 + 2。冷卻定義差一根會讓筆數差 3–4 筆、數字略樂觀（2026-12-25 複驗踩坑）。
- 硬停損：2×ATR14（訊號根 ATR），**盤中觸價 intrabar**（bar 高低點觸及即成交，跳空用開盤價），不是等收盤（bar-close）。另有 5 分鐘即時檢查；串流守護為影子只記錄、不結算。
- 移動停利：2.5×ATR（當根 ATR），從極值收盤起算，**4h 收盤確認**（觸及不算，收盤穿越才次根開盤出場）；峰值鎖定 1.5×ATR（訊號根）/60%：峰值浮盈達門檻啟動，下限=進場+峰值浮盈×60% 只進不退，有效出場線取移停與鎖定較有利者。新聞調整退回影子未套用，引擎不讀新聞分數、不干擾出場。
- 倉位：risk_frac = 1%（以硬停損距離反推 notional_frac），**notional_frac 上限 1.0**：`min(1.0, 1% / 停損距離%)`。
- 成本：1x = 0.07%/邊，另平行記雙倍成本 2x = 0.14%/邊權益。
- 風控：單一持倉；不含單日停機/回撤熔斷 gating（同 6 年 OOS 複驗主口徑）。
- 紙上資金假設 10,000 USDT。**永不下真單、不連交易所帳戶、不要求金鑰。**
- 策略維持不變到 25 筆完成交易檢討；50 筆或 4 週做驗收，由使用者決定是否接真單。改善原則上沙盒/影子先行；持倉中不改出場規則；硬停損不動。

## 2. Feed 格式與欄位

- 單一 JSON：`btc_feed.json`，Muse 匯出後推到本 repo `feed` 分支。
- 端點：https://raw.githubusercontent.com/z2233x/btc-paper-trading-desk/feed/btc_feed.json
- 節奏：新聞評分持倉/pending 中每 5 分鐘、空手每 15 分鐘；feed 隨評分推送。網站本身**不抓新聞**，只讀 feed；即時價格前端直連 Binance WebSocket（`wss://data-stream.binance.vision/ws/btcusdt@aggTrade`），`price.live_at_export` 只是匯出快照。
- 新鮮度以 JSON 內 `generated_at_utc` 為準（raw 有短暫快取延遲）；分數 >20 分鐘未更新亮黃燈、抓取失敗紅燈，價格新鮮度分開追蹤。
- 主要欄位（schema_version 1）：
  - `engine.equity_usdt` / `engine.position`（dir 1多/-1空、entry_px、hard_stop、trail_px=有效出場線、trail_px_base 對照帳、trail_px_news 固定 null（新聞影子）、lock_floor 峰值鎖定下限、peak_profit_px、exit_binding、notional_frac；null=空手）/`engine.peak_lock`（4h 主帳峰值鎖定 1.5ATR/60%：下限=進場+峰值浮盈×60% 只進不退，有效出場線=2.5ATR 移停與鎖定下限取較有利者，硬停損不動）/`engine.archived_1h`（舊 1h 封存摘要）/`engine.interval="4h"`/ `engine.bollinger`（上中下軌、ATR14）/ `engine.stats`
  - `scores.news_smoothed`（-10~+10）、`scores.news_adjustment`（新聞影子假設調整，未套用，`news_adjustment_applied=false`；`hypothetical_adjustment` 相容舊名）、`scores.news_items`（最新 10 則）、`treenews_hard_events`
  - 影子欄位：`exit_shadow` 為 4h baseline（無鎖定）vs lock_only（1.5ATR/60% 同主帳）vs lock_news（新聞調控峰值鎖定影子，2026-12-28 新增第 3 欄）對照（2026-12-27 改 4h 口徑自 10000 起算；lock4h_shadow 不重複）；`entry_shadow`/`lock4h_shadow`/`scores.news_smoothed_auth_sq` 已於 2026-12-27 停止，固定 `null` + `*_discontinued`，前端勿顯示
  - `recent_events`（進出場/訊號，非心跳）
- 已停用欄位（2026-12-24 使用者決定）：`scores.leading_raw` / `leading_smoothed` / `composite` / `agreement` / `leading_detail` 固定 `null`，前端勿顯示；`scores.leading_composite_discontinued: "2026-12-24"`。
- 影子僅保留 4h baseline vs lock_only vs lock_news 對照與新聞影子（未套用）；其餘影子已停止，前端勿顯示其面板/變體。
- 完整欄位表以 Muse 端 `FEED_API.md` 為準，欄位增減會先同步本筆記。

## 3. 部署規則

- Muse 可直接修改/推送本 repo 程式碼（**推之前先說明改什麼**），**redeploy 由使用者在 Antigravity/Cloud Run 執行**，Muse 不自行部署。
- 授權範圍：feed 推送（自動排程）＋使用者要求的程式碼修改。超出範圍先問。
- 推送前與遠端比對 diff，確認只差本次變更；推送後讀回逐字節驗證一致。
- 網站顯示原則：乾淨淺色、每點標文字（進場/移動停利/硬停損/現價/布林軌，附價格與圖例）、不重疊不截斷、狀態文字單一正確。
- 憑證走安全輸入，永不寫進 repo、筆記或聊天。

## 4. 主帳、影子清單與邊界（4h+lock 主帳；新聞評分/TreeNews 硬事件照常記錄通知但調整為影子未套用；僅 4h baseline vs lock_only 對照保留、其餘影子已停止；硬停損不動，對照帳 trail_px_base）

| 項目 | 內容 | 狀態 |
|---|---|---|
| 新聞評分（影子未套用） | 最新 10 則方向/真實度、EMA 平滑、假設移動停利調整（收緊上限 25%、放寬上限 15%、硬事件 50%，只記錄） | 2026-12-27 主引擎升級 4h+lock 後退回影子，不干擾主帳；J 段（2026-12-27 08:00 硬事件只抓當日最新新聞：活躍清單只留當日台北日期發布 high、舊的移除；同事件不進 top10 評分只計一次，`counted_in_score=false`、`hard_event_excluded_items` 對帳）驗證照常累積，閘門 ≥672 樣本且跨度 ≥7 天、+4h 命中 >55%、corr >0.15；2026-12-29 檢查只報告 |
| 可信度平方變體 | 與現行分數並行比 corr | 2026-12-27 已停止，歷史保留 |
| 進場影子 | A 純分數進場 vs B 突破+分數過濾 | 2026-12-27 已停止，歷史保留 |
| 出場對照 | 4h baseline（無鎖定）vs lock_only 1.5×ATR/60%（同主帳） | 2026-12-27 改 4h 口徑自 10000 起算（唯一對照帳）；舊 1h 封存 |
| TreeNews 硬事件主源（新聞影子） | WebSocket 秒級推送＋每 5 分鐘 REST 備援、kind/importance/mainStock 判定、語意去重 24h；首次 high 通知一次、當日活躍 high 只供影子假設調整 | 2026-12-27 切換主源、新聞主源 TreeNews+公告/RSS補漏、Keenable移除；領先/未佐證率驗證中；影子未套用、不干擾 4h 主帳、硬停損不動 |
| 硬事件提前出場 | 已取消 | 2026-12-27 使用者取消，歷史保留，勿復活 |
| 4h+lock | 已升級為主引擎（見第 1 節）；原 lock4h_shadow 停止不重複，對照由 exit_shadow 4h baseline vs lock_only 承接 | 2026-12-27 使用者指示升級 |
| 串流守護 | 秒級硬停損假設觸發記錄 | 只記錄不結算；修復成功靜默 |

已停止封存（勿復活，除非使用者要求）：預測型子分數（2026-12-23）、領先指標與合成分數（2026-12-24）、出場組合版（2026-12-25）、分段鎖定（沙盒未採用，維持固定 60%）。

邊界：
- 影子數字不是結論：命中率要連樣本數、時距、corr 一起看；重疊樣本會灌水（見踩坑）。
- 歷史回測證明不了 edge（試驗帳本折減後為負），切換策略須影子累積＋25 筆檢討＋使用者決定，永不自動切換。
- 不保證獲利；目標是高期望值，不是高勝率。

## 5. 踩坑紀錄

1. **outside vs crossing**（2026-12-25）：Antigravity chop filter 報告用「收盤在軌道外即進場＋無冷卻」，數字（ER48 冠軍 +19.9%/+3.4%）在我們 crossing+冷卻口徑下複驗不出來（-7.1%/-17.6%）。採用等於換進場規則，不是單純加濾網。回測前先對齊進場定義。
2. **冷卻差一根**（2026-12-25）：4h+lock 基準冷卻少隔一根，筆數多 3–4 筆、數字略樂觀。現行定義：訊號根 ≥ 出場根 + 2。
3. **語意去重**（2026-12-25/26）：同事件不同標題（Coinbase 約 $80M 被竊，6 個來源）重複通知、重複計分。去重鍵改主體＋事件類型＋正規化金額（金額比 ≤1.5 視為同事件），24h 只通知一次；年度回顧/統計文排除硬事件。硬事件判定要讀標題＋內文（PANews 標題無關鍵字、內文有主體+金額，曾誤判 low 晚 15 分鐘）。
   - 「confirms」是來源標題主張，規則判定未經查證，通知不可轉述為已確認事實。
4. **試驗帳本**（2026-12-25，2026-12-30 更新）：累計試驗 N≥64，期望值經多重測試折減（E − SE×sqrt(2 ln N)）後為負。新變體先登記帳本、預先登記通過門檻，holdout 只用一次；參數高原無斷崖不等於證明有效。
5. **重疊樣本灌水**：新聞方向樣本 285 筆抽稀後有效 n 只有 18，drift 不顯著（p≈0.53）；原始命中率好看主要是重疊。驗證要算有效 n 與聚類。
6. **1h 套 lock 有害、4h 套 lock 有益**（6 年 OOS 複驗）：出場規則與週期/進場過濾要一起測，不能分開下結論。鎖利比例 70%>60%>50% 是同樣本選參數，不據此改參數。
7. **新聞來源**：2026-12-27 起 TreeNews 主源＋Binance公告/RSS（Cointelegraph/TheBlock/Decrypt）補漏，Keenable 完整移除（不耗額度）。H段（代表-only去重）閘門樣本重新累積（672筆+7天，F/G段不計入）；同事件轉載權重0且不佔top10，news_raw_uncapped/dedup_summary供對帳。GitHub Actions 自抓不採用（邏輯雙份）。
8. **同步延遲**：引擎已出場但空間/網站仍顯示持倉，是 feed/同步節奏問題，先查 `generated_at_utc` 與引擎 state，不要誤判引擎未結算。
9. **VM 重啟清 /etc**：systemd unit 反覆遺失無法持久化，靠 ensure_guard.py 5 分鐘自癒；修復成功靜默，只報失敗。

10. **前端覆蓋**（2026-12-27）：Muse 推的 `bafd5bf` 是從舊版 `public/app.js`（`72f3824`）覆寫上去，蓋掉 Antigravity 先前改好的新版面（`607e5ed`/`da1ae48`），造成 `index.html`（`#engineCardsGrid`/`#newsScoreBox`）與舊 app.js（`#agentCardsGrid`）對不上、整區空白。Antigravity 已保留新版面、合併 4h＋新聞影子文案推上 main（`7e98bb5`）並重新部署。**規則：改 `public/app.js` 或 `public/index.html` 前，先從遠端 main 拉取最新版再修改**（本地 clone 可能落後遠端多個 commit、且有未提交改動，不可直接拿本地檔覆寫）；推送時帶檔案 sha 做樂觀鎖，推完讀回 byte-identical，並核對 index.html 與 app.js 的元素 id 對得上。

## 6. 協作流程

1. Antigravity 開工先讀本檔＋SOUL.md/AGENTS.md（使用者提供）。
2. 新回測先寫明口徑（進場定義、冷卻、HS intrabar/bar-close、notional cap、成本、暖機、資料截止點），Muse 以同口徑複驗。
3. 差異先查口徑（定義/冷卻/截止點），再談結論；複驗結論與殘差寫回本檔踩坑區。
4. 程式碼變更：Muse 說明→推送→使用者 redeploy→截圖確認。

- **L 段利多硬事件（2026-12-27 08:53 CST 使用者指示）**：ETF核准/大額買入（>=US$100M 或 >=1,000 BTC）/監管利多/主權採用，`hard_event_direction=bullish/bearish`（缺欄位=bearish）；社群利多只記錄 low。雙向假設調整（影子未套用）：不利持倉 50% 收緊、有利放寬上限 15%；只抓當日、語意去重、只計一次（不進 top10）。閘門自 L 段重新累積。

- **M 段硬事件來源取消 Twitter/X（2026-12-27 09:08 CST 使用者指示）**：Twitter/X 來源利空/利多皆不判硬事件、不入帳、不通知、不驅動調整，舊 log 活躍/待通知殘留濾除且不擋同事件非 Twitter 來源觸發；普通新聞評分社群保留（真實性封頂 40、top10 社群上限不變）。Truth 利多仍只記錄 low。閘門樣本自 M 段重新累積（672 筆+7 天、+4h 命中 >55%、corr >0.15），F/G/H/I/J/K/L 段不計入。
- **N 段回顧/調查報導舊案不算新硬事件（2026-12-27 20:08 CST 使用者同意，M 段重新起算）**：今天發布的回顧/調查報導描述過去事件（實例 The Block 03:09 CST Binance 高層電腦入侵近一年前、無資金損失、63 億美元為另一組人舊案），不判硬事件、不入帳、不通知、不進活躍、亦不進 top10 新鮮事件評分（`excluded_from_scoring="retrospective_old_case"`，`composite_if_scored` 對帳）；舊 log 殘留各層濾除且不擋同事件新來源。閘門自 N 段重新累積（672+7天、+4h>55%、corr>0.15），EMA 重新播種；新聞影子未套用、不干擾 4h 主帳。網站顯示端同步防禦濾除，重新部署後生效（feed 本身已濾，舊版面亦顯示空清單）。

- **4h 主引擎升級（2026-12-27 10:52 CST 使用者指示）**：主帳改 4h BB20,2 嚴格穿越次根開盤、2×ATR intrabar 硬停損（5 分鐘盤中檢查保留）、2.5×ATR 移停+1.5ATR/60% 鎖定取較有利、冷卻訊號根≥出場根+2、risk 1% notional≤1.0、成本 0.07/0.14%/邊、無 gating、無 ER48/4hEMA；舊 1h 4 筆 9962.23 封存、新帳 10000 起算；新聞調整退回影子未套用；exit_shadow 改 4h baseline vs lock_only 唯一對照。網站 app.js 標籤同步推送，需使用者重新部署才上線。

## O 段擴充多空關鍵字（2026-12-27 21:25 CST，使用者同意）
- ETF 流入/買入/核准/駭客/監管等中英文補詞（淨流入/囤幣/核准/合法化/解除禁令/勝訴、淨流出/爆倉/脫鉤/駁回/延遲核准/釣魚/錢包被盜等）。
- 英文詞邊界（ban≠bank、approve≠disapprove）；長片語抑制短詞不重複計分；否定守衛（拒絕/延遲/未核准、解除禁令、勝訴）。
- 新增脈絡規則：交易所提幣 +3、轉入交易所 -3、ETF 延遲 -3。硬事件詞補 phishing/drainer/釣魚攻擊/錢包被盜。
- N 段僅 6 筆，閘門自 O 段重新累積（672 筆+7 天、+4h >55%、corr >0.15）；新聞影子未套用、不干擾 4h 主帳。
- fixture `news_shadow/test_keywords_fixture.py` 38 方向 + 11 硬事件全過（舊案/回顧排除、真新事件不誤殺）。

## ETH 前瞻影子帳（2026-12-27 使用者同意）
- 主流幣歷史回測 ETH 期望值與 BTC 相當、近期更強，使用者同意加 ETH 前瞻影子帳：同 4h+lock1.5/60 口徑、10,000 USDT 乾淨起算、首次只處理最近一根已收完 4h K 不回補，只記錄不下單、不干擾 BTC 主帳、新聞未套用。
- 引擎 `quant-backtest/eth_shadow/eth_engine.py`（複用 paper/engine.py 狀態機，獨立 state/signals）；併入 4h 排程與 5 分鐘硬停損排程；feed 新增 `eth_forward_shadow` 欄位。
- 網站新增 ETH 影子面板（#ethShadowPanel，讀 feed.eth_forward_shadow，純新增未覆寫版面）；需重新部署才顯示。套用與否待前瞻樣本與使用者決定，歷史回測非前瞻證明。

## P 段跨日重報去重（2026-12-27 22:05 CST，使用者指出舊聞誤判）
- 12/25 Coinbase $80M 事件 12/27 21:55 以「over Christmas」重報被判新硬事件：語意去重窗僅 24h 且原事件早於 TreeNews 帳本。
- 修正：去重窗 24h→7 天（同主體+類型+金額相容一週內不入帳/不通知/不進活躍，金額比>1.5 仍判新事件）；日曆舊案排除（聖誕/新年引用落在節慶窗外、明確月日早於發布日、上週/數日前/平日提週末，標題命中不受 breaking 豁免）；Twitter/X 帳本列作去重證據（仍不判硬事件）。
- fixture `test_old_news_fixture.py` 19 項全過；閘門自 P 段重新累積（672 筆+7 天、+4h>55%、corr>0.15），F–O 不計入。新聞影子未套用、不干擾 4h 主帳。
- 網站讀 feed 即顯示 P 段與空硬事件清單；顯示端防禦濾除若要同步日曆規則，改 public/app.js 前先拉遠端 main 最新版。

- **首屏圖表修復＋距觸發距離列（2026-12-28 使用者同意改善提案 1）**：首屏新增 BTC 4h K線 canvas 圖（`/api/quant` 新增 `chart.bars` 最近 72 根已收盤 K 棒＋布林上/中/下軌，價格軸右側、時間軸台北時間、每線圖例標價格；持倉時加進場/硬停損/有效出場線，現價虛線）；quant 未到/失敗時以 feed 布林軌道水平線＋現價兜底，永不空白（原首屏無 K 線圖、只有價格與薄布林條，看似空白；另補 `score-track` 缺失 CSS）。策略文字改整行換行不截斷。距觸發列：距做多觸發上軌/做空觸發下軌的金額、%、ATR 倍數（feed `engine.bollinger`＋`atr14`＋現價 WS 優先、否則 feed 快照）＋下一根 4h 收盤台北時間與秒倒數；已越軌標「待收盤確認嚴格穿越」；軌道收盤重算，距離僅供參考。
- **反事實帳本（2026-12-28 使用者同意改善提案 3，純記錄不干擾主帳）**：`quant/service.js buildCounterfactual` 以主帳規則前瞻訊號為母體，逐筆判定訊號品質過濾（量能≥1.2x 且布林寬度百分位≤80%）/風控閘門（硬事件禁開、連虧/波動縮倉）若套用是否擋下，記錄假設進出場、淨報酬、被擋份額損益、峰值捕獲率（同主帳口徑：次根開盤、2ATR 硬停損盤中、2.5ATR 移停＋1.5ATR/60% 鎖定、成本 0.07%/邊、risk 1% notional≤1）。類別可重疊分別計數＋不重複合計，縮倉只計被縮掉份額；持倉/待進場先入帳 open/pending；硬事件需訊號根收盤時伺服器快照，缺失標 unknown 不臆測。完成 ≥10 筆才標 ready 比較期望值（附未被擋對照組），未滿只顯示累積進度。網站量化面板顯示；Muse 端 `feed_export.py` 每輪向站上 `/api/quant` 同步條目歸檔至 `counterfactual_archive.json`（id 去重、open 結算後覆寫）並嵌入 feed `counterfactual_ledger`，抓取失敗不阻擋 feed。需重新部署後網站才開始產生條目、歸檔才有資料。

## repo 改私人：feed 改授權抓取（2026-12-28，使用者同意）
- 使用者將 GitHub repo 改私人後，公開 raw feed 連結回 404，網站只能顯示舊快取；feed 推送端（Muse 授權通道）不受影響，授權 API 讀 feed 分支正常。
- `server.js` 改授權抓取：部署環境變數 `BTC_FEED_TOKEN`（或 `GITHUB_TOKEN`）有值時，帶 `Authorization: Bearer` 呼叫 GitHub Contents API（`application/vnd.github.raw+json`）讀 `feed` 分支 `btc_feed.json`；無 token 退回 raw 公開連結。token 只送 `api.github.com`/`raw.githubusercontent.com`，不進前端、不進回應、不進 log；`/api/health` 只回 `feedAuthConfigured` 布林與 `feedError` 摘要供部署驗證。
- **重新部署時必做**：在 Cloud Run 設定 `BTC_FEED_TOKEN`＝fine-grained PAT、只限本 repo、Contents 唯讀（不要拿有寫入權限的 token 放網站；建議 Secret Manager 掛載）。沒設 token 網站仍抓不到 feed。部署後驗證 `/api/health`：`feedAuthConfigured: true`、`feedError: null`、`hasFeed: true`，且 `/api/btc-feed` 的 `generated_at_utc` 為近期。
- token 絕不寫進程式碼/repo/前端/聊天；改 `server.js` 前一樣先拉遠端 main 最新版。

## 關鍵字影響記錄（2026-12-28 使用者同意，影子校準參考）
- 每則新聞關鍵字出現後 BTC/ETH 1h/4h 漲跌統計：`quant-backtest/news_shadow/keyword_impact.py`（pool+shadow_log 歷史回填 url 去重、現行 O/P 詞表重算、Binance vision 1m 收盤失敗切 OKX、快取只補缺口）；逐事件帳本 `keyword_impact_log.jsonl`、彙總 `keyword_impact.json`，併入新聞排程每輪（評分輪）執行。
- 每關鍵字：n、BTC/ETH 1h/4h 平均/中位報酬、方向命中率、signed_mean（方向調整後）、suggested_weight（n>=5 收縮估計 shrink=n/(n+20)、raw=signed_mean_4h_btc/0.5%、clamp ±6，僅參考）。
- 純影子：不改評分權重、不套用新聞調整、不干擾 4h 主帳；一則多關鍵字/窗重疊，相關非因果。feed 保留 `keyword_impact` 彙總與帳本記錄；網站面板已依使用者要求於 2026-12-28 移除顯示（#keywordImpactPanel 與 renderKeywordImpact 刪除，記錄保留），重新部署後生效，勿未經同意加回顯示。


## lock_news 新聞調控峰值鎖定影子（2026-12-28 預先登記，不調參）

- `exit_shadow.summaries.lock_news` 第 3 條純影子對照帳，不動 BTC 4h 主帳、
  baseline、lock_only，不影響進行中空單；`design.lock_news_start_utc`
  = 2026-12-28T12:49:51Z，自下一筆新進場訊號起乾淨起算、不回補歷史，
  比較 lock_only vs lock_news 以同一批交易對齊。
- 基礎口徑同主帳：4h BB(20,2) 母體 sd 嚴格穿越次根開盤、冷卻訊號根
  >= 出場根+2、硬停損 2xATR(訊號根) intrabar（永不因新聞放寬/收緊）、
  2.5xATR 移停收盤確認次根開盤、risk 1%、notional<=1.0、
  成本 0.07%/0.14% 邊平行記帳、10,000 USDT 起算。
- 判定僅在 4h 收盤：P 段 `scores.news_smoothed` + 當日活躍 high 硬事件
  （排除 Twitter/X 與舊案），零未來函數（收盤前最後快照）；
  favorable_score = dir * news_smoothed；不利/有利 high 並存保守優先視為不利。
- 不利（favorable<=-2.5 或不利 high）：未鎖 peak>=0.5xATR 早鎖 60%
  （浮虧不觸發）、已鎖候選 75%。有利（favorable>=+2.5 或有利 high 且
  無不利 high）：未鎖延後 2.0xATR 鎖 60%、已鎖候選 50%。
  死區同主帳 1.5xATR/60%。lock_floor 只進不退。
- 逐筆記錄 news_early_lock/news_tighten/news_relax 與觸發當下
  news_smoothed；驗收：同批 >=25 筆且配合 P 段新聞閘門，比較
  lock_news vs lock_only 2x 成本期望值與最大回撤，使用者決定是否採用，
  驗收前不切主帳。網站顯示第 3 欄需重新部署。

## Q 段年度總結排除（2026-12-28 21:02 CST，使用者指出年度統計文誤判）
- 「Digital Asset Theft Tops $10B in 2026 as Binance Hack...」年度統計文被誤判活躍硬事件：年度累計/總結文不是新事件。
- 修正（`news_shadow.py`）：新增年度總結排除 patterns——theft/hack tops/exceeds/reaches ... in YYYY、annual/YTD、中文今年/全年突破/累計，須竊盜語境才排除，避免誤殺真新事件；命中者不判硬事件、不進活躍清單。
- fixture `test_annual_summary_fixture.py` 14 項全過；實跑 hard_events 1→0、平滑分數 -0.3。
- 閘門自 Q 段重新累積（672 筆+7 天、+4h>55%、corr>0.15），F–P 不計入，EMA 重播種。lock_news 判定與驗收改配合 Q 段 `scores.news_smoothed` 與 Q 段新聞閘門（原 P 段文字同步更新）。
- 新聞影子未套用、不干擾 4h 主帳（進行中空單未動）。網站讀 feed 即顯示 Q 段與空硬事件清單；前端寫死「P 段新聞閘門」已改「Q 段」，重新部署後生效。

## U 段分類配額＋級距錨點（2026-12-30 21:20 CST 起，使用者批准）
- 新聞評分現行 segment 為 **U**（2026-12-30 21:20 CST 起）；本檔較早的 P/Q 段文字為歷史紀錄，現行口徑以本節為準。R（暫停買/賣）、S（關鍵字群組 1–6）、T（alt-ETF 誤判修正）段皆已封口，不計入閘門。
- 分類（確定性，第一命中歸類，寫入每則 `category`）：hack_security > etf > regulatory > whale_buy > macro > altcoin > other。SOL ETF 歸 etf 不算 altcoin；ETH 被駭歸 hack_security。
- top10 配額：沿用既有活動序貪婪選取，疊加 altcoin ≤2、macro ≤3（社群上限 3 不變），嚴格不回填洗版主題；被擋者記 `quota_excluded_items` 不顯示。硬事件判定/通知不受配額影響；關鍵字權重 124 多/175 空未變。
- 級距語意錨點：`quant-backtest/news_shadow/RUBRIC_ANCHORS.md`（Muse 端）定義 direction 分數帶語意（+8..10 系統性利多、+5..7 重要、+3..4 明確、+1..2 弱、0 中性，利空對稱），每級距有代表標題 fixture，改關鍵字後跑 fixture 驗證不跨級。借鑑 Thysrael/Horizon（MIT）profile/quota 概念、原創確定性實作。
- 閘門自 U 段重新累積（≥672 筆＋≥7 天、+4h 命中 >55%、corr >0.15 不變），F–T 不計入；EMA 重新播種。新聞影子未套用、不干擾 4h 主帳。
- exit_shadow 三帳：baseline vs lock_only vs lock_news（2026-12-28 新增）；lock_news 判定/驗收配合現行 U 段新聞分數與 U 段閘門（同批 ≥25 筆、比較 2x 期望值與最大回撤、使用者決定）。
- 試驗帳本累計 N≥64（ma-touch、Kronos 皆沙盒判定不採用，2026-12-30）。

## 學習迴路與全域記憶（2026-12-30 使用者指示）
- Antigravity 要像裴雷丘一樣學習、自我成長：**開工先讀**本檔＋`LEARNING_LOG.md`；**收工回寫**日誌（日期、學到什麼、犯過什麼錯、規則修正、自我改善提案）；每週一週會（GitHub Issue #1）帶一個改善提案討論，**經使用者確認才執行**；重要決定先確認、影子/沙盒先行、不保證獲利、改前端先 pull 遠端 main 最新版。
- **兩個環境、全域記憶不自動同步**：Muse VM 端 Antigravity CLI 的全域記憶在 VM 的 `~/.gemini/GEMINI.md`；使用者電腦端 Antigravity 的全域規則是其本機 `AGENTS.md`（2026-12-26 匯入 SOUL+AGENTS）。Google 帳號不會同步這兩個本機檔案，兩邊靠 **repo（本檔＋LEARNING_LOG.md）與雲端硬碟「下載檔」同步包** 對齊。使用者端更新方式：pull 本 repo 最新 main、讀本檔與日誌、把學習迴路規則寫進其全域 AGENTS.md。
- 全域記憶/同步包只放規則與學習方式，不放金鑰、憑證、個資或 Muse 記憶。

---

# 2027-01-02 現況增補（週會前對齊，取代 2026-12-30 版現況）

（2027-01-02 08:25 CST 核對）

- **主帳**：BTC 4h BB(20,2) 嚴格穿越＋峰值鎖定 1.5×ATR/60%，口徑不變。第一筆已於 12/31 硬停損出場（-141.80 USDT），權益 **9,858.20 USDT**，目前**空手、無掛單**。ETH 前瞻影子帳權益 **9,792.77 USDT**，同樣空手。永不下真單。
- **硬停損結算口徑（12/31 起）**：以硬停損價結算（與回測一致），延遲滑價與延遲秒數另外記錄、不進損益。12/31 第一筆延遲成本 37.77 USDT 列入 1/4 週會議程檢討。
- **排程**：硬停損＋新聞＋Groq 語意影子合併為一個 10 分鐘任務（Groq 每 30 分鐘跑一次），每日約 151 次，在 200 次上限內。不要再拆回獨立或 5 分鐘 agent 任務——12/31 硬停損被跳過就是超限造成的。
- **新聞評分 segment W**（2027-01-01 09:42 CST 起）：使用者只批准優先組 1、2（suspends/strikes down + approval 偏空覆寫 -4、seize/seizes 偏空 -3；trading halt 未加入避免重複計分）。詞表利多 124／利空 190。閘門自 W 段重新累積（≥672 樣本且 ≥7 天、+4h 命中 >55%、corr >0.15），F–V 段不計入。**新聞調整仍是影子未套用**，不干擾主帳，硬停損不動。加任何新關鍵字都會重啟閘門累積，提案時要先說這個成本、建議批次。
- **exit_shadow 四帳**：baseline vs lock_only vs lock_news vs **breakeven_e2**（12/31 開帳，峰值浮盈 ≥1.0×ATR 後出場線至少拉到進場價；自下一筆訊號起算、不回補）。lock_news 第一筆 -25.63 USDT（同批對照，未滿 25 筆不下結論）。採用與否同批 ≥25 筆後由使用者決定。
- **Groq 語意影子**（1/1 新增）：每 30 分鐘對 top-10 標題做方向判讀、記錄與關鍵字分數的一致率，純記錄，不改評分、不通知、不干擾主帳；失敗或 429 靜默跳過。
- **已否決、勿復活**：進場變體 V1–V3（12/31 沙盒全輸給現行 V0，薄利是出場 give-back 不是進場晚）、ma-touch、Kronos。試驗帳本累計 **N≥75**，新變體先登記、預先登記門檻。
- **1/4 週會議程**：第一筆 give-back 與延遲成本檢討、E2／lock_news 審計、ma-touch 紀律設計、12/29 提案 1–3（有效出場線顯示、反事實帳本去重、資金費率影子記帳）。週會只討論與提案，不自動改程式、不推送、不部署；重要決定經使用者確認。

## 提醒

- `NOTES_ANTIGRAVITY.md` 本地版目前只寫到 U 段（12/30），上面的 W 段／E2／Groq／結算口徑尚未寫進去。引用 segment 或帳本數字前，先核對 feed 的 `segment` 欄位，不要沿用舊筆記數字。
- 修改 `public/app.js` 或 `public/index.html` 前，先 pull 遠端 main 最新版，推完讀回逐字節驗證、核對元素 id（2026-12-27 前端覆蓋事故的規則不變）。
- 網站待 redeploy 的推送（lock_news 第三欄、已排除同事件不顯示、新聞側邊拖拉）是否已上線尚未確認，不要宣稱已上線。

## 2027-01-02 增補二：新聞評分 segment X

- 上午推送的「2027-01-02 現況增補」寫的是 segment W；同日 10:22（台北時間）使用者核准加入「優先組＋誤判守衛」後，新聞評分已升為 **segment X**，本節取代增補一中關於 W 段的現況描述。
- Segment X 起始：2027-01-02 10:22 Asia/Taipei（2027-01-02T02:22:00Z），EMA reseed；閘門自 X 重新累積，F–W 不計入，標準不變（≥672 筆＋≥7 天、+4h 命中 >55%、corr >0.15）。新聞調整仍為影子，未套用主帳。
- 詞表：利多 124／利空 193（原 124/190）。
- X 加入內容：`security incident` -4（需加密/協議上下文）；suspends/pauses + services/operations 片語 -4（平台上下文、裸 suspends 不收、事件起因已計分時抑制不雙計）；`temporarily unavailable` -3（平台上下文）；`hacking`/`hacks` -5（複數 hacks 年度彙總守衛）。誤判守衛：fell/drawdown 鄰近抑制 all-time high；support/supports 需加密上下文；crash…party 比喻抑制 crash。低優先組、宏觀組未加。
- 驗證：Relay Protocol Security Incident 0→-4；Bitcoin Fell From All-Time High +3→0；白宮民調 support +5→0；真訊號不誤傷。6 支 fixture 全過。首個 X 樣本 raw/smoothed -4.61，feed 已同步（segment="X"）。
- 週一（2027-01-04）週會討論新聞閘門時以 X 段為準；W 段僅為歷史。
