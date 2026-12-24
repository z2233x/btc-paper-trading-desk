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

## feed 連結到期換新（重要）

- 目前預設 feed 連結是快照：`https://muse.ai/files/1517294921466230/1852178482779151/beokvt578ji7mv7zfg5f3v1g/btc_feed.json`
- **2026-12-26 19:06（台北時間）到期失效**，且內容凍結在 2026-12-24 19:05 匯出，不會自動更新。新鮮度黃燈會在數據超過 20 分鐘時標示「數據可能凍結」。
- 換新連結不用改程式碼，設定環境變數即可：

```bash
gcloud run services update sol-quant-desk \
  --region asia-east1 \
  --set-env-vars BTC_FEED_URL=<新的 btc_feed.json 連結>
```

- 長期方案（擇一）：定期取得新快照連結更新 `BTC_FEED_URL`，或改接會自動更新的接口端點。

## 本機驗證

```bash
npm install
npm start            # http://localhost:8080
# 或指定 feed 來源：
BTC_FEED_URL=<feed 連結> npm start
```
