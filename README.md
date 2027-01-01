# JetRelay

用 NATS JetStream 練習任務派送、失敗重送、隔離與重新發布，並由 Claude Code agent 實際執行任務。

1. producer 或 MCP server 把任務發布到 `MISSION`。
2. worker 依 subject 對應的 policy 啟動一個 Claude Code agent，把結果發布到 `MISSION_RESULT` 後才 ACK。
3. 一直失敗的任務耗盡投遞次數後，由 listener 隔離到 `MISSION_DLQ`，可再 replay。
4. recorder 把任務、結果與隔離紀錄寫進 PostgreSQL。
5. 送出任務的 agent 用 MCP 工具 `getTask`、`listTasks` 查回狀態與結果。

```mermaid
flowchart LR
    P[producer / MCP submitTask / NATS CLI] -->|mission.created.policy| M[MISSION]
    M --> W[worker]
    W -->|policy 對應權限| A[claude -p]
    A -->|完成| W
    W -->|result.mission.task_id| RS[MISSION_RESULT]
    W -->|未 ACK，逾時重送| M
    M -->|耗盡 MaxDeliver，server 發 advisory| E[MISSION_MAX_DELIVERY_EVENTS]
    E --> L[advisory-listener]
    M -->|依來源 sequence 取回原文| L
    L --> D[MISSION_DLQ]
    D --> R[replayer]
    R -->|原 subject / payload| M
    M -->|任務送出紀錄| RC[recorder]
    RS --> RC
    D --> RC
    RC --> PG[(PostgreSQL)]
    PG --> Q[MCP getTask / listTasks]
```

## 快速開始

需要 Docker Desktop（或 Docker Engine）與 Docker Compose。Go、Claude Code CLI、NATS CLI 與 `psql` 都在容器內，主機不需要另外安裝。所有命令都在 repository 根目錄執行。

### 1. 建立設定檔

已有 `.env.dev` 時保留原檔，只補齊缺少的設定。

```bash
cp .env.example .env.dev
```

填入 `CLAUDE_CODE_OAUTH_TOKEN`、`POSTGRES_*` 與 `DATABASE_URL`，各項說明見[設定](#設定)。

### 2. 啟動環境與初始化

```bash
docker compose up -d --build
docker compose ps -a
docker compose exec app go run ./cmd/bootstrap
```

`migrate` 完成後顯示 `Exited (0)` 是正常的。bootstrap 成功時輸出 `JetStream bootstrap completed`。首次執行會建置 image 並下載 Go dependencies，需要較久。

### 3. 啟動常駐程序

`up -d` **不會自動執行**下列程序。各開一個終端執行並保持運行，另留一個終端發布與查詢：

| 程序 | 命令 | 啟動成功的訊息 |
| --- | --- | --- |
| worker | `docker compose exec app go run ./cmd/worker` | `MISSION worker started` |
| listener | `docker compose exec app go run ./cmd/advisory-listener` | `advisory listener started` |
| recorder | `docker compose exec app go run ./cmd/recorder` | `recorder started` |
| MCP server | `docker compose exec app go run ./cmd/server` | `MCP HTTP server listening on :8080` |

只用 producer 或 NATS CLI 發任務時，可以不啟動 MCP server。`getTask`、`listTasks` 讀的是資料庫，需要 recorder 運行才查得到新資料。

### 4. 送出第一個任務

worker 運行時，每筆有效任務都會啟動 agent，並計入 Claude 帳號的用量。

```bash
docker compose exec nats-tools nats pub mission.created.readonly '{"task_id":"HELLO-001","prompt":"請只回覆 OK，不要使用任何工具。"}'
```

worker 依序出現 `processing task`、`agent finished`，recorder 出現 `result recorded` 後，即可[查看結果](#查看結果)。

## 發送任務

### 任務格式

```json
{"task_id":"A-1001","prompt":"今天天氣真好","attachment":[{"name":"spec","uri":"https://example.com/spec"}],"submitted_from":"<session_id>"}
```

| 欄位 | 規則 |
| --- | --- |
| `task_id` | 必填；只能包含英數字、`_`、`-`，同時作為 agent 工作目錄名稱 |
| `prompt` | 必填、非空白 |
| `attachment` | 選填；以「參考資料」清單附加在 prompt 後面，agent 不會自動下載 |
| `submitted_from` | 選填；送出任務的 Claude Code session ID，供 `listTasks` 查詢 |

經 producer 或 MCP 發送時，`task_id` 也是 JetStream 去重 ID，duplicate window 內重複發布不會產生新訊息。

### policy 與權限

policy 決定發布的 subject，也決定 agent 的權限：

| policy | subject | agent 權限 |
| --- | --- | --- |
| `readonly` | `mission.created.readonly` | 只讀：Read、Grep、Glob |
| `scoped` | `mission.created.scoped` | 可在任務工作目錄內讀寫：加上 Edit、Write |
| `approval` | `mission.created.approval` | 只讀；寫入、修改、執行會被攔下，記錄為待人類允許的操作 |
| `decision` | `mission.created.decision` | 只讀加 WebSearch、WebFetch；只整理請示，不自行決定 |

每個任務以容器內的 `/tmp/jetrelay/<task_id>` 為工作目錄，與 `/app` 的程式碼分開。

### 用 producer 發送

```bash
docker compose exec app go run ./cmd/producer
```

固定以 `decision` policy 發布 `task_id=A-1001`。輸出 `published task to MISSION seq=<n>` 代表已收到 JetStream PubAck。

### 用 MCP 發送

MCP server 以 Streamable HTTP 提供 `http://localhost:8080/mcp`。在主機的 Claude Code 加入此 server：

```bash
claude mcp add --transport http jetrelay http://localhost:8080/mcp
```

| 工具 | 用途 |
| --- | --- |
| `submitTask` | 送出任務 |
| `getTask` | 用 `task_id` 查詢一個任務的狀態與結果 |
| `listTasks` | 用 `submitted_from` 查詢同一個 session 送出的任務 |

查詢工具的用法見[用 MCP 查詢](#用-mcp-查詢)。`submitTask` 的 `task_id` 由 server 產生，回傳 `task_id`、`stream`、`sequence`：

| 參數 | 意義 |
| --- | --- |
| `prompt` | 必填；任務內容 |
| `policy` | 必填；`decision`、`approval`、`scoped`、`readonly` 其中之一，其他值回傳錯誤 |
| `attachment` | 選填；`[{"name":"...","uri":"..."}]` |
| `submitted_from` | 選填；呼叫者的 Claude Code session ID，只能包含英數字、`_`、`-`，最多 128 字元 |

MCP server 無法自行得知呼叫者的 session ID，須由 agent 用 Bash 執行 `printenv CLAUDE_CODE_SESSION_ID` 取得後填入。未填時任務照常執行，只是不會出現在 `listTasks`。

以 `claude -p` 非互動執行時，須先允許這條指令與工具，否則取不到 session ID：

```bash
claude -p "<prompt>" --allowedTools "mcp__jetrelay__submitTask,Bash(printenv CLAUDE_CODE_SESSION_ID)"
```

## 查看結果

發布成功不代表任務完成，請依序確認：

| 訊息 | 來源 | 代表 |
| --- | --- | --- |
| `task recorded` | recorder | 任務已寫入 `tasks`，此時起可用 MCP 查到 |
| `agent finished` | worker | agent 執行完畢，結果尚未發布 |
| `mission processed and acknowledged` | worker | 結果已存入 `MISSION_RESULT`，並已送出任務的 ACK |
| `result recorded` | recorder | 結果已寫入 PostgreSQL，結果訊息已 ACK |

### 用 MCP 查詢

`getTask` 傳入 `task_id`，`listTasks` 傳入 `submitted_from`。`listTasks` 回傳最新 20 筆，每筆欄位與 `getTask` 相同；還有更舊的任務時 `truncated` 為 `true`。

| `status` | 意義 |
| --- | --- |
| `completed` | 已完成，附上最新一次執行的結果 |
| `quarantined` | 已隔離，附上 `quarantine_ids`；需要人工 replay |
| `pending` | 排隊中或執行中，目前無法區分 |
| `not_found` | 查無任務；剛送出的任務可能短暫查不到（只有 `getTask` 會回傳） |

- 隔離後 replay 成功的任務顯示 `completed`。
- 查到結果就視為已讀，第一次查詢的時間記錄在 `task_results.read_at`。

### 用終端查詢

查詢資料庫中最近的結果：

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -x -c "SELECT * FROM task_results ORDER BY completed_at DESC LIMIT 5"'
```

直接讀取 stream 中的結果訊息（recorder 未啟動時也可用）：

```bash
docker compose exec nats-tools nats stream get MISSION_RESULT --last-for result.mission.<task_id>
```

列出完整執行過程（含工具呼叫）的 Claude Code session 檔：

```bash
docker compose exec app sh -c 'ls /root/.claude/projects/-tmp-jetrelay-<task_id>/'
```

查詢 worker 的 pending／ack pending 狀態：

```bash
docker compose exec nats-tools nats consumer info MISSION MISSION_WORKER
```

### 結果訊息欄位

| 欄位 | 意義 |
| --- | --- |
| `task_id` | 任務 ID |
| `executor_session_id` | 執行任務的 Claude Code session ID，同時是去重 ID 與 `task_results` 主鍵；同一任務重跑會產生另一筆結果 |
| `result` | agent 最後的回覆全文 |
| `total_cost_usd`、`num_turns` | 成本與回合數 |
| `permission_denials` | 被攔下的工具呼叫；沒有時為 `[]` |
| `submitted_at` | 任務存入 `MISSION` 的時間；replay 的任務是 replay 的時間 |
| `completed_at` | agent 完成的時間 |
| `submitted_from` | 送出任務的 session ID；未提供時訊息中省略，資料庫存為 NULL |

## 重送、隔離與 replay

### 觀察重送與 DLQ

發送一筆 `prompt` 為空的任務，讓 worker 在啟動 agent 前就失敗，不消耗 Claude 額度：

```bash
docker compose exec nats-tools nats pub mission.created.readonly '{"task_id":"DLQ-DEMO-001","prompt":""}'
```

1. worker 記錄 `process mission failed; message remains unacknowledged`，不 ACK。缺少 `task_id`、格式不符或 subject 無對應 policy 的訊息也走同一路徑。
2. 預設最多投遞 3 次，各次之間等待 `MISSION_ACK_WAIT`。
3. 次數耗盡後，listener 記錄 `message quarantined`，把訊息隔離到 DLQ。
4. recorder 記錄 `quarantine recorded`，寫入 `task_quarantines`。

```bash
docker compose exec nats-tools nats stream info MISSION_DLQ
docker compose exec nats-tools nats stream get MISSION_DLQ 1
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT * FROM task_quarantines"'
```

`1` 是 **DLQ stream 的 sequence**，與來源 `MISSION` 的 sequence 不一定相同；先從 `stream info` 確認 First／Last Sequence，再換成要查的編號。

DLQ envelope 包含 `quarantine_id`、`source`（stream、consumer、subject、`stream_seq`、時間、headers）與 `payload_base64`。比對來源與原始 payload，確認是本次送入的訊息。

原始 payload 沒有 `task_id` 或無法解析時，recorder 只記錄 `record quarantine failed`，不寫入資料庫也不再重送；原文仍可從 `MISSION_DLQ` 查看。

### Replay 單筆訊息

```bash
docker compose exec app go run ./cmd/replayer -sequence 1 -request-id replay-demo-001
```

| 參數 | 意義 |
| --- | --- |
| `-sequence` | 必填、正整數；要讀取的 `MISSION_DLQ` sequence |
| `-request-id` | 必填；同一次操作重試時維持相同值，新一次操作使用新值 |

成功時輸出 `DLQ message replayed`，包含原 subject、新的 stream sequence 與 replay ID。

- replay 把原始 payload 與 headers 發布回原 subject，**不刪除 DLQ 紀錄，也不修改 payload**。
- 原文若仍是無效任務（例如空的 `prompt`），worker 會再次失敗，並可能產生新的 DLQ 紀錄。這表示 replay 路徑運作，不表示任務已修復。
- 同一 request ID 的去重依賴 JetStream duplicate window，不是永久的 exactly-once 保證。

### 驗證 listener 停機後補處理

1. 用 `Ctrl+C` 停止 listener，保持 worker 與 NATS 運行。
2. 換一個新的 `task_id`，送入失敗訊息。
3. 等待重試耗盡，確認 event stream 有新增事件，此時 DLQ 不應出現該筆訊息。
4. 重新啟動 listener，確認出現 `message quarantined`，並在 DLQ 找到對應來源。

```bash
docker compose exec nats-tools nats stream info MISSION_MAX_DELIVERY_EVENTS
docker compose exec nats-tools nats stream info MISSION_DLQ
docker compose exec nats-tools nats consumer info MISSION_MAX_DELIVERY_EVENTS MISSION_DLQ_COLLECTOR
```

比較操作前後的 sequence、訊息數與 payload，避免把歷史資料當成本次結果。原始訊息與 advisory 必須仍保存在各自 stream，listener 才能補處理。

## 設定

| 變數 | 範例／預設值 | 用途 |
| --- | --- | --- |
| `APP_ENV` | `dev` | Compose 預設選用 `.env.dev` |
| `NATS_URL` | `nats://nats:4222` | 必填；容器透過服務名稱 `nats` 連線，NATS CLI 也使用此值 |
| `MISSION_ACK_WAIT` | `30s` | 每次投遞後等待 ACK 的期限；須為正的 Go duration，例如 `5s`、`1m`。agent 執行期間 worker 每半個 AckWait 送一次 in-progress，避免長任務被重送 |
| `MISSION_MAX_DELIVER` | `3` | 同一訊息最多投遞幾次，包含第一次；須為正整數 |
| `CLAUDE_CODE_OAUTH_TOKEN` | 空 | worker 啟動 agent 時使用的 Claude 訂閱 token |
| `POSTGRES_DB`、`POSTGRES_USER`、`POSTGRES_PASSWORD` | 空 | 必填；資料庫名稱、帳號、密碼 |
| `DATABASE_URL` | 空 | 必填；`postgres://<USER>:<PASSWORD>@postgres:5432/<DB>?sslmode=disable`，供 migrate、recorder 與 MCP server 連線，須與 `POSTGRES_*` 一致；密碼含 `@`、`/` 等符號時要做 URL 編碼 |

`POSTGRES_*` 只在 `postgres-data` volume 第一次初始化時生效；之後改這些值，不會更新既有資料庫的帳號或密碼。

環境檔包含憑證，只保留在本機。`.gitignore` 已忽略所有 `.env*`，只有 `.env.example` 會提交。

### 取得 Claude token

用 Claude 訂閱帳號（Pro、Max 等）產生，不需要 API key。在已安裝 Claude Code 的主機執行：

```bash
claude setup-token
```

依提示在瀏覽器授權後，終端會印出一組一年有效的 token。指令不會自動保存，請複製到 `.env.dev`。agent 的用量計入該帳號額度。說明見 [Claude Code Authentication](https://code.claude.com/docs/en/authentication#generate-a-long-lived-token)。

### 套用修改

修改 `.env.dev` 後，先停止常駐程序，再重建容器、執行 bootstrap，最後重啟常駐程序：

```bash
docker compose up -d --force-recreate app nats-tools
docker compose exec app go run ./cmd/bootstrap
```

- `docker compose restart` 不會載入新的環境設定。
- bootstrap 會更新 mission consumer 的政策；已存在的 streams 只確認存在，不會修改設定。
- 修改 `Dockerfile` 後改用 `docker compose up -d --build`。
- 想快一點看到重送，可把 `MISSION_ACK_WAIT` 改成 `5s`。

### 使用其他環境

以 `.env.testing` 為例，在檔案內設定 `APP_ENV=testing`，並在**每一條** Compose 命令加上相同的 `--env-file`：

```bash
docker compose --env-file .env.testing up -d
```

只在檔案內填入 `APP_ENV`，Compose 不會自動找到該檔案。

## 用 production image 執行

`Dockerfile` 的 `prod` stage 只包含編譯好的程式、migration SQL 與固定版本的 Claude Code CLI，以一般使用者 `app`（UID `10001`）執行。`docker-compose-prod.yml` 用它啟動整套服務，預設同樣讀取 `.env.dev`：

```bash
docker build --target prod -t jetrelay:latest .
docker compose -f docker-compose-prod.yml up -d
```

與開發環境的差異：

- bootstrap、migrate 與所有常駐程序都會自動執行，**包含會消耗 Claude 用量的 worker**。
- 使用本機的 `jetrelay:latest`，不會自動建置；修改程式或 `Dockerfile` 後，需重新執行上面兩條命令。
- 資料放在獨立的 `nats-lab-data-prod` 與 `postgres-data-prod` volume。
- 只有 MCP server 對主機開放，位址是 `127.0.0.1:8080`；開發環境的 `app` 也使用 `8080`，兩者不能同時啟動。

發送任務：

```bash
docker compose -f docker-compose-prod.yml exec nats-tools nats pub mission.created.readonly '{"task_id":"PROD-001","prompt":"請只回覆 OK，不要使用任何工具。"}'
```

Claude Code session 檔在 `worker` 容器的 `/home/app/.claude/projects/`。停止並保留資料：

```bash
docker compose -f docker-compose-prod.yml down
```

合併到 `main` 時，GitHub Actions 會建置 `linux/amd64` image 並推送到 `ghcr.io/savitar2001/jetrelay`，tag 為 `latest` 與 `sha-<commit>`。也可以在 Actions 頁面選擇分支手動建置；非 `main` 分支只會產生 `sha-<commit>`。

## 停止與排錯

用 `Ctrl+C` 停止各個前景程序，再關閉環境：

```bash
docker compose down
```

命名 volume 中的 JetStream 與 PostgreSQL 資料會保留，下次啟動仍可讀取。

| 現象 | 檢查方式 |
| --- | --- |
| 找不到 `.env.dev` | 從 `.env.example` 建立設定檔，確認位於 Compose 檔案旁 |
| `app` 沒有啟動 | `migrate` 失敗時 `app` 不會啟動；檢查 `docker compose logs migrate postgres`，並確認 `POSTGRES_*` 與 `DATABASE_URL` 一致 |
| 連不上 NATS | 檢查 `docker compose ps` 與 `docker compose logs nats`；容器內使用 `nats://nats:4222` |
| 從主機連 NATS | 使用 `nats://localhost:4222`；`http://localhost:8222` 是監控入口，不是業務 API |
| 找不到 stream／consumer | 先執行 bootstrap；listener 與 recorder 的 consumer 在各自啟動時建立 |
| 訊息沒被處理 | 確認 worker 正在運行，subject 為 `mission.created.<policy>`，且 `task_id`、`prompt` 符合規則 |
| `exec: "claude": executable file not found` | 容器仍是舊 image；執行 `docker compose up -d --build`，再用 `docker compose exec app claude --version` 確認 |
| agent 執行失敗、提示未登入 | 確認 `.env.dev` 已設定 `CLAUDE_CODE_OAUTH_TOKEN`，並已 `--force-recreate` 容器 |
| 同一任務重複執行 agent | 檢查 worker 是否出現 `publish task to ...` 錯誤；結果發布失敗時任務不會 ACK，重送後 agent 會再跑一次。任務執行中 NATS 重啟，也可能讓該任務再跑一次 |
| `getTask` 一直是 `not_found` 或 `pending` | `not_found` 先確認 recorder 正在運行；`pending` 再確認 worker 正在運行 |
| `listTasks` 查不到任務 | 送出時沒有填 `submitted_from`，或 session ID 不同；改用 `getTask` 查 |
| 沒進 DLQ | 確認訊息會讓 worker 失敗、已等到投遞次數耗盡、listener 正在運行 |
| recorder 或 MCP server 停在 `ping database` | 檢查 `DATABASE_URL` 與 `docker compose ps postgres` |
| 任務、結果或隔離紀錄沒寫進資料庫 | 確認 recorder 正在運行；出現 `record task failed`、`record result failed` 或 `record quarantine failed` 時，資料庫錯誤約 30 秒後重送，內容無法解析或缺少必要 ID 的訊息不再重送 |

## 架構

### 服務

| Compose 服務 | 功能 |
| --- | --- |
| `app` | Go 開發容器，含 Claude Code CLI；掛載本機程式碼，保持待命供執行 `go run`，`8080` 對外提供 MCP server |
| `nats` | 啟用 JetStream 的 NATS Server，資料在 `nats-lab-data` volume |
| `nats-tools` | 常駐的 NATS CLI 容器 |
| `postgres` | PostgreSQL，資料在 `postgres-data` volume；對主機開放 `5432` |
| `migrate` | `postgres` 就緒後套用 `migrations/`，完成即結束；成功後 `app` 才會啟動 |

### Streams 與 consumers

所有 stream 都使用 Limits retention，所有 consumer 都是 durable 並採 explicit ACK。

| Stream | 收錄 subject | 內容 |
| --- | --- | --- |
| `MISSION` | `mission.>` | 任務 |
| `MISSION_RESULT` | `result.mission.>` | agent 結果 |
| `MISSION_MAX_DELIVERY_EVENTS` | `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.MISSION.MISSION_WORKER` | 投遞次數耗盡的 advisory |
| `MISSION_DLQ` | `dlq.mission.>` | 隔離 envelope |

| Consumer | 讀取的 stream | 使用者 | ACK 時機 |
| --- | --- | --- | --- |
| `MISSION_WORKER` | `MISSION`，過濾 `mission.created.*` | worker | 結果發布成功後 |
| `MISSION_DLQ_COLLECTOR` | `MISSION_MAX_DELIVERY_EVENTS` | listener | 寫入 DLQ 後 |
| `MISSION_TASK_RECORDER` | `MISSION`，過濾 `mission.created.*` | recorder | 寫入資料庫後 |
| `MISSION_RESULT_COLLECTOR` | `MISSION_RESULT` | recorder | 寫入資料庫後 |
| `MISSION_DLQ_RECORDER` | `MISSION_DLQ` | recorder | 寫入資料庫後 |

只有 `MISSION_WORKER` 限制投遞次數。worker 一次只領一個任務，完成後才領下一個；需要同時處理多個任務時，可以啟動多個 worker。listener 或 recorder 停機期間，訊息會留在 stream，重啟後繼續處理。recorder 的 consumer 第一次建立時會從頭讀取，補寫 stream 中既有的紀錄。

### 資料表

| 資料表 | 內容 |
| --- | --- |
| `tasks` | 任務 ID、送出者與送出時間；任務送出時寫入，結果先到時由結果補寫 |
| `task_results` | 每次執行的結果，主鍵為 `executor_session_id`，`task_id` 參照 `tasks`；`read_at` 由 MCP server 在結果第一次被查詢時寫入 |
| `task_quarantines` | 被隔離的任務，主鍵為 `quarantine_id`；只收錄拿得到 `task_id` 的訊息 |

### 專案結構

```text
.
├── README.md                     # 使用、設定與排錯指南
├── AGENTS.md                     # agent 操作與修改本專案的規則
├── Dockerfile                    # dev stage：Go + Claude Code CLI；prod stage：編譯好的程式 + Claude Code CLI
├── docker-compose.yml            # 開發環境的服務與持久化 volume
├── docker-compose-prod.yml       # 用 production image 執行整套服務
├── .github/workflows/            # 建置 production image 並推送到 GHCR
├── .env.example                  # 可提交的設定範例
├── .env.dev                      # 本機設定，不提交
├── bootstrap.sh                  # 容器內 bootstrap 的簡易入口
├── go.mod / go.sum               # Go 版本與依賴
├── migrations/                   # PostgreSQL 資料表的建立與還原 SQL
├── cmd/
│   ├── bootstrap/                # 建立 streams 與 mission consumer
│   ├── producer/                 # 發布固定的 decision 任務
│   ├── server/                   # MCP HTTP server（:8080/mcp）
│   ├── worker/                   # 交給 agent 處理，發布結果後 ACK
│   ├── advisory-listener/        # 找回重試耗盡的訊息並發布至 DLQ
│   ├── recorder/                 # 將任務、結果與隔離紀錄寫入 PostgreSQL 後 ACK
│   └── replayer/                 # 依 DLQ sequence 發布回原 subject
└── internal/
    ├── config/                   # 載入與驗證 NATS、consumer 與資料庫設定
    ├── task/                     # 任務、結果與隔離 payload、policy 定義
    ├── messaging/                # policy ↔ subject 對應、結果 subject、發布任務
    ├── agent/                    # 解析任務、依 policy 啟動 claude CLI、發布結果
    ├── store/                    # 讀寫 PostgreSQL：任務、結果、隔離紀錄與狀態查詢
    └── mcp/                      # MCP server 與 submitTask、getTask、listTasks 工具
```

## 開發與目前限制

```bash
docker compose exec app go build ./cmd/...
```

此命令只確認所有入口可以編譯，實際行為請依前面的流程驗證。

- `pending` 不區分排隊中與執行中。
- `submitted_from` 由呼叫者自行填寫，只用於查詢，不能當作身分驗證；能連上 MCP server 的人都能查詢任何任務。
- `submitted_from` 的格式只在 `submitTask` 檢查；直接用 NATS CLI 發布資料庫存不下的值時，recorder 會持續重試而無法寫入。
- `listTasks` 不限制回應大小；資料庫錯誤會原樣回傳給呼叫者，內容包含資料庫帳號與主機名稱。
- `approval` 被攔下的操作會記錄在 `permission_denials`，但與 `decision` 的請示一樣尚未送交人類，也沒有核准後續跑的流程。
- `readonly` 實測下 Claude Code 仍會執行 `pwd`、`ls` 等唯讀 shell 指令，權限比工具清單寬。
- agent 工作目錄是空的，`attachment` 只以文字附在 prompt 中。
- 尚未提供 agent 身分／專屬 inbox、REST API 或批次 replay。
- 這是本機開發環境：NATS 與 MCP server 未設定驗證或 TLS，PostgreSQL 連線未加密。
