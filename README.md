# 光通訊產業週報｜Optical Interconnect Weekly

完全獨立的**光通訊產業情報與前景研究系統**，支援 **Vercel 24 小時雲端部署（Mac 關機後手機隨時瀏覽與操作）**、**iPhone / Android PWA 加入主畫面**，並內建 **GitHub Actions 每日 4 檔自動更新＋每週一 08:00 自動彙整上週週報**。

## 三大核心頁面
1. **`/`（`index.html`）— 週報 Executive Summary**
   - 依《Optical Interconnect Weekly | Executive Summary》結構呈現六大光通訊產業類別：
     1. **終端客戶**（雷射供應與AI雲端需求）
     2. **主動元件**（高功率光源與VCSEL）
     3. **被動元件**（FAU 與高精度光學件）
     4. **光引擎與光模組**（3.2T / 6.4T 進展）
     5. **製造與檢測**（高功測試與晶粒測試）
     6. **市場與技術**（需求預測與供應鏈布局）
   - 右側並列《本週產業觀察》四大維度（**需求面｜產品面｜製造面｜供應鏈**），支援手機單欄閱讀與平板／電腦 A4 橫式簡報列印。
   - **每週一 08:00（台北時間）** 自動彙整「上週一至上週日」重點並永久封存（支援歷週切換與「本週即時累積」預覽），且具備漏跑自動補齊機制。
2. **`/daily.html` — 每日光通訊新聞庫**
   - **每日 08:00 / 12:00 / 18:00 / 22:00（台北時間）** 自動由多源（Google News 繁中／簡中／英文 ＋ 鉅亨網）爬取最新光通訊新聞並自動去重分類，頁頂清楚標示今日 4 檔執行狀態。
   - 右上角提供 **「🔄 立即手動更新」**，按下即於雲端即時爬取合併最新新聞並更新畫面（Mac 關機也可用）。
3. **`/research.html` — 光通訊產業前景影響研究工作站**
   - 支援 **貼上一個或多個外部新聞連結（URL）**、**勾選已蒐集之每日／週報新聞**（可混搭使用），並可填寫研究焦點與補充筆記。
   - 一鍵產出完整《光通訊產業前景影響性研究報告》（含短／中／長期前景評級、六大供應鏈環節衝擊矩陣、需求／產品／製造／供應鏈四維深度剖析、技術商業成熟度檢核、台／美／中／日廠商影響對照、正反方論點與關鍵驗證時間窗），並同步支援 A4 PDF 列印與一鍵複製指令交由 Antigravity 深度精修。

## 3 步驟部署至獨立 Vercel 網址（免費、Mac 關機 24H 可用）
1. 開啟 **GitHub Desktop** → `File` → `Add Local Repository` → 選擇本資料夾 `optical-interconnect-weekly` → 點 **`Publish repository`**（建立全新獨立 Repo，例如 `optical-interconnect-weekly`）。
2. 登入 **Vercel** → `Add New…` → `Project` → 匯入剛剛新建的 `optical-interconnect-weekly` Repo → 直接按 **`Deploy`**（已自動配置 `vercel.json`、`pyproject.toml`、`api/app.py`）。
3. **（建議加選，讓手機 24H 手動更新＆研究報告永久雲端同步）**：
   - 在 Vercel 專案 → `Storage` → 連接免費 **Upstash Redis**（系統自動偵測環境變數，免改程式碼）。
   - 若想讓雲端每日摘要與研究報告自動升級為 Gemini AI 深度撰寫，可在 Vercel 與 GitHub Repo Secrets 填入 `GEMINI_API_KEY`（未填亦可零 API Key 完整運行）。
   - 手機 Safari 開啟專屬 Vercel 網址 → 點分享 → **「加入主畫面」** 即可像原生 App 一樣隨時瀏覽！
