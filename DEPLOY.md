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

## feed 來源與環境變數設定

- 目前預設 feed 端點為自動更新來源：`https://raw.githubusercontent.com/z2233x/btc-paper-trading-desk/feed/btc_feed.json`
- 上游每 15 分鐘自動推送最新數據至 `feed` 分支，不再有快照到期問題；前端每 60 秒重新抓取 `/api/btc-feed`。
- 未來如需更換端點不用改程式碼，設定環境變數 `BTC_FEED_URL` 即可：

```bash
gcloud run services update antigravity-quant-desk \
  --region asia-southeast1 \
  --set-env-vars BTC_FEED_URL=<新的 btc_feed.json 連結>
```

## 本機驗證

```bash
npm install
npm start            # http://localhost:8080
# 或指定 feed 來源：
BTC_FEED_URL=<feed 連結> npm start
```
