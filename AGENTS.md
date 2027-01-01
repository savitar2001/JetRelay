# Agent 操作指南

JetRelay 是 Go + NATS JetStream 的任務派送與 DLQ／replay 練習專案。設定、命令、資料流與排錯以 `README.md` 為準，本檔只列 agent 額外須遵守的規則。

## 專案現況

- 任務經 producer 或 MCP server 發布；worker 依 policy 啟動 Claude Code agent，把結果發布到 `MISSION_RESULT` 後 ACK；listener 把耗盡投遞次數的任務隔離到 `MISSION_DLQ`。
- PostgreSQL 的資料由 recorder 寫入：任務送出時寫入 `tasks`，結果寫入 `task_results`，隔離紀錄寫入 `task_quarantines`（拿不到 `task_id` 的不寫入）。唯一例外是 `task_results.read_at`，由 MCP server 在結果被查詢時更新。
- 現有介面是終端命令與 MCP server（`http://localhost:8080/mcp`，工具 `submitTask`、`getTask`、`listTasks`）。
- **尚未實作，勿當成現有功能**：REST API、agent inbox、approval／decision 送交人類與核准後續跑的流程。

## 安全界線

- `CLAUDE_CODE_OAUTH_TOKEN`、`POSTGRES_PASSWORD`、`DATABASE_URL` 只放 `.env.dev`；不得印出、貼到對話、寫進 Dockerfile 或提交。確認時只檢查是否有值，例如 `sh -c '[ -n "$CLAUDE_CODE_OAUTH_TOKEN" ] && echo set'`。
- `.env.dev` 不存在才從 `.env.example` 複製；已存在就保留，不覆寫。
- 不清空 streams 或資料表、不刪 volume、不重設 consumer 來讓測試通過；破壞性操作須使用者授權。
- 原始訊息與 advisory 必須仍保存在 stream。MISSION 與 MISSION_RESULT 使用 LimitsPolicy，不得擅自改成 WorkQueuePolicy。
- 僅在使用者要求時 commit／push，訊息用 Conventional Commits；不提交憑證或本機環境檔。

## 執行環境

- 所有命令從 repository 根目錄執行；Go、Claude Code CLI、NATS CLI 與 `psql` 都在 Compose 容器內，主機不需安裝。
- 非互動終端用 `docker compose exec -T`，避免 TTY 錯誤。
- 查資料庫用 `docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "..."'`。
- 改環境檔後：`up -d --force-recreate` → bootstrap → 重啟常駐程序（`restart` 不會載入新環境）。
- 改 `Dockerfile` 後需 `up -d --build`。
- 重建 `app` 或執行 `docker compose stop app` 會中止容器內所有程序與使用者開的 shell，先確認範圍。
- 環境若原本由使用者啟動，結束任務時不要自行關閉。
- `docker-compose-prod.yml` 執行 production image。`up -d` 會自動啟動 worker，積壓在 `MISSION` 的任務會立刻執行並消耗額度，啟動前先告知使用者。
- production 環境使用本機的 `jetrelay:latest`，不會自動建置；驗證前先執行 `docker build --target prod -t jetrelay:latest .`，否則測到的是舊版本。

## 常駐程序

worker、listener、recorder 與 MCP server 不會自行結束。優先用終端工具的背景 session 並保留 session ID；不支援時改用容器背景執行並寫日誌：

```bash
docker compose exec -d app sh -c 'exec go run ./cmd/worker > /tmp/jetrelay-worker.log 2>&1'
docker compose exec -d app sh -c 'exec go run ./cmd/advisory-listener > /tmp/jetrelay-listener.log 2>&1'
docker compose exec -d app sh -c 'exec go run ./cmd/recorder > /tmp/jetrelay-recorder.log 2>&1'
docker compose exec -d app sh -c 'exec go run ./cmd/server > /tmp/jetrelay-server.log 2>&1'
docker compose exec -T app tail -n 100 /tmp/jetrelay-worker.log
```

- 啟動前先用 `docker compose exec -T app ps -eo pid,args` 確認是否已在運行，避免重複啟動或覆蓋日誌。
- 背景模式的輸出只在日誌檔，`docker compose logs app` 看不到。
- worker 運行時，每筆有效任務都會啟動 agent 並消耗使用者的 Claude 訂閱額度。
- 結束時告知使用者哪些程序仍在運行。

## 測試與判讀

### 選擇測試方式

- 用可辨識的 `task_id`（如 `DLQ-AGENT-001`），比對操作前後的狀態與 payload；不要假設環境是空的。MCP 的 `task_id` 由 server 產生，需辨識時把標記寫在 `prompt` 開頭。
- 測試 agent 優先用 `readonly` 與簡短 prompt。
- 只驗證重送／DLQ 時用空 `prompt` 等無效任務，worker 會在啟動 agent 前失敗，不消耗額度。
- 只驗證 recorder 或 MCP 查詢時不需啟動 worker；重啟 recorder 不會重讀已 ACK 的訊息。
- worker 停止時送出的任務會留在 `MISSION`，下次啟動 worker 就會執行並消耗額度；測試後告知使用者。
- `getTask`、`listTasks` 會把查到的結果標記為已讀。只想查看使用者的資料時改用 `psql`。

### 判斷是否完成

| 要確認的事 | 依據 | 不足以證明 |
| --- | --- | --- |
| 任務已處理 | worker 的 ACK 紀錄與 consumer 狀態 | producer 成功（只代表收到 PubAck）；`agent finished`（在發布結果之前記錄） |
| 任務已入庫 | recorder 的 `task recorded` 與 `tasks` 的資料 | `submitTask` 回傳 `task_id`（只代表收到 PubAck） |
| 結果已入庫 | recorder 的 `result recorded` 與 `task_results` 的資料 | `MISSION_RESULT` 有訊息 |
| 任務已隔離 | 投遞次數耗盡後，listener 的 `message quarantined` 與對應 DLQ envelope | worker 記錄處理失敗 |
| 隔離紀錄已入庫 | recorder 的 `quarantine recorded` 與 `task_quarantines` 的資料 | DLQ 有訊息 |

### Replay

- 先讀 DLQ；`-sequence` 是 DLQ sequence，不是來源 sequence 或 `task_id`。
- 同一操作重試沿用 request ID，新操作用新 ID。
- 無效任務（如空 `prompt`）replay 後仍會失敗，不得回報為任務恢復成功。

### 回報結果

- agent 最後的回覆從 `task_results.result` 或 `MISSION_RESULT` 的訊息讀取全文，不要只依 worker log 的 `result_chars` 推斷。
- 回報權限行為時，以容器內 session 檔 `/root/.claude/projects/-tmp-jetrelay-<task_id>/<session_id>.jsonl` （production 的 `worker` 容器在 `/home/app/.claude/` 下）的工具呼叫為準：`readonly` 實測仍會執行 `pwd`、`ls` 等唯讀 Bash，不得回報為只能用 Read／Grep／Glob。
- 回報實際執行的命令、觀察結果與未完成項目，明確指出環境阻擋或既有錯誤。

## 修改程式

### 程式放哪裡

入口在各 `cmd/*/main.go`，只負責建立連線、設定並接線；共用邏輯放 `internal/`，不建 `utils` 包：

| 套件 | 職責 |
| --- | --- |
| `config` | 環境設定 |
| `task` | 任務、結果與隔離 payload，policy |
| `messaging` | subject ↔ policy、結果 subject、發布任務 |
| `agent` | 解析任務、啟動 claude CLI、發布結果 |
| `store` | 讀寫 PostgreSQL |
| `mcp` | MCP 工具 |

### 不可破壞的行為

- worker 收到結果的 PubAck 後才 ACK 任務。發布失敗會重送並再執行一次 agent、消耗額度；改動結果發布流程時先確認 subject 符合 `result.mission.>`。
- worker 以 `consumer.Next()` 一次領一則，處理完才領下一則。不得改回 `Consume` 或 `Messages`（加上 `PullMaxMessages(1)` 也不行）：預先領取的訊息在排隊時沒有 heartbeat，會重複執行並誤入 DLQ。要同時處理更多任務時，多啟動幾個 worker。
- recorder 在資料庫 commit 成功後才 ACK；資料庫錯誤不 ACK，只有內容無法解析或缺少必要 ID 的訊息才 `Term`。寫入須可重複執行（`ON CONFLICT DO NOTHING`）。任務與結果的到達順序不固定，兩者都要能先寫入 `tasks`。
- 任務狀態先看結果、再看隔離紀錄：隔離後 replay 成功的任務是 `completed`。
- `submitTask` 在發布前檢查 `submitted_from`。資料庫存不下的值會讓任務照跑、結果卻無法入庫，不得移除檢查。
- MCP 輸出不得直接使用 `json.RawMessage`，SDK 會把它推導成整數陣列，導致輸出驗證失敗。
- agent 透過 `claude -p` 執行並以 `CLAUDE_CODE_OAUTH_TOKEN` 認證；不得加 `--bare`（bare mode 不讀此 token），不改用需要 API key 的 SDK。
- production image 以非 root 執行，`USER` 必須寫數字 UID，K8s 的 `runAsNonRoot` 才能確認。Claude CLI 安裝在家目錄，執行時也會寫入家目錄，所以安裝與執行須為同一個使用者，且家目錄必須存在。
- production image 的 Claude CLI 固定版本並關閉自動更新；升級時改 `Dockerfile` 的版本號，重新建置後用一個 `readonly` 任務驗證。

### 需要一起改的地方

| 改動 | 同步更新 |
| --- | --- |
| 新增 policy | `task/policy.go`、`messaging` 的 `SubjectFor` 與 `PolicyFromSubject`（兩者保持對稱）、`agent/policy.go` 的權限表、README |
| 資料表 | 新增下一個編號的 migration（`up` 與 `down` 成對），不改已套用的檔案；同步 `store` 與 README |
| 結果欄位 | `task.ResultMessage`、`agent`、`store`、`mcp` 的 `GetTaskOutput`、README |
| 設定 | `.env.example`、本機環境檔（保留使用者既有值）、README |
| image 的使用者或家目錄 | `Dockerfile` 的 `useradd`、`USER`、`PATH`，README 與本檔的 session 路徑 |

### 實作方式

- 使用者指定機制（如 NATS Go SDK）就照做，不以手動 CLI 建資源當前置步驟。
- 交付完整可編譯的程式與接入位置；只為重要架構或產品決策詢問，例行工具選擇直接決定。
- 連線與設定在入口建立後明確傳遞；網路操作與子程序帶 `context.Context`，共用邏輯回傳 error。
- 可重現設定放 Dockerfile、Compose 與環境檔，不用臨時容器或命令前綴環境變數替代。
- 遵循 `gofmt`，套件名小寫。
- 改完執行 `docker compose exec -T app go build ./cmd/...`，再依範圍跑 README 的實際流程；編譯成功不等於端對端驗證。
