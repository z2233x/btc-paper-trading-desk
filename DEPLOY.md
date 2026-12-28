# 部署說明（Cloud Run）

## 方式一：gcloud 直接部署

在專案根目錄（含 `package.json`、`server.js`、`public/`）執行：

```bash
gcloud run deploy sol-quant-desk \
  --source . \
  --region asia-east1 \
  --allow-unauthenticated
```

- 服務名稱與地區請依你現有 Cloud Run 服務調整（現行網址 `https://sol-quant-desk.cloud.run`）。
- Cloud Run 會自動注入 `PORT`，`server.js` 已處理（`K_SERVICE` 存在時綁 `0.0.0.0`）。
- 僅相依 `express`，無需 Dockerfile，Cloud Run buildpacks 會自動偵測 Node.js。

## 方式二：Antigravity 重新部署

把本 zip 解壓後的檔案交給 Antigravity，請它以現有專案覆蓋部署；或把修改後的 `public/app.js`、`public/index.html`、`server.js`、`README.md` 貼回原專案再部署。

## feed 來源與環境變數設定（repo 私人，授權抓取）

- repo 已改私人（2026-12-28），公開 raw 連結 `https://raw.githubusercontent.com/z2233x/btc-paper-trading-desk/feed/btc_feed.json` 回 404，網站改用 token 授權抓取：server 帶 `Authorization: Bearer <token>` 呼叫 GitHub Contents API 讀 `feed` 分支的 `btc_feed.json`。
- **部署必做**：在 Cloud Run 設定環境變數 `BTC_FEED_TOKEN`（或 `GITHUB_TOKEN`）。token 用 fine-grained PAT：只限 `btc-paper-trading-desk` 這個 repo、Contents **唯讀**（read-only）即可，不要用有寫入權限的 token 放網站。token 只放 Cloud Run 環境變數（建議用 Secret Manager 掛載），絕不寫進程式碼、repo、前端或聊天。
- 沒設 token 時 server 退回 raw 公開連結，私人 repo 會抓不到（網站顯示舊快取/錯誤）；部署後開 `/api/health` 確認 `feedAuthConfigured: true` 且 `feedError: null`。
- 上游每 15 分鐘自動推送最新數據至 `feed` 分支；前端每 60 秒重新抓取 `/api/btc-feed`。
- 如需更換端點不用改程式碼：`BTC_FEED_URL` 覆寫端點（有 token 且 host 為 `api.github.com`/`raw.githubusercontent.com` 時才會帶授權）、`BTC_FEED_API_URL` 覆寫授權端點。

```bash
# 設定唯讀 token（值不要貼進任何檔案或聊天；建議改用 Secret Manager）
gcloud run services update sol-quant-desk \
  --region asia-east1 \
  --set-env-vars BTC_FEED_TOKEN=<唯讀 PAT>
```

## 本機驗證

```bash
npm install
npm start            # http://localhost:8080
# 私人 repo 授權抓 feed（token 只放環境變數）：
BTC_FEED_TOKEN=<唯讀 PAT> npm start
# 或指定 feed 來源：
BTC_FEED_URL=<feed 連結> npm start
```
