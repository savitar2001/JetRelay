package store

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"app/internal/task"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type TaskStatus string

const (
	TaskStatusCompleted   TaskStatus = "completed"
	TaskStatusQuarantined TaskStatus = "quarantined"
	TaskStatusPending     TaskStatus = "pending"
	TaskStatusNotFound    TaskStatus = "not_found"
)

const (
	markReadTimeout = 2 * time.Second
	listTasksLimit  = 20
)

type TaskState struct {
	TaskID        string
	Status        TaskStatus
	SubmittedAt   *time.Time  // 沒有 tasks 資料時為 nil
	Result        *TaskResult // 只有 completed 才有值
	QuarantineIDs []string    // 只有 quarantined 才有值
}

type TaskResult struct {
	ExecutorSessionID string
	Result            string
	TotalCostUSD      float64
	NumTurns          int
	PermissionDenials []task.Denial
	CompletedAt       time.Time
	ReadAt            *time.Time
}

// 接在提供 input(task_id) 的子查詢前後使用。以 input 為起點 LEFT JOIN，每個 ID 固定一列：
// 隔離紀錄可能沒有對應的 tasks 資料；合成單一查詢則讓三張表來自同一個快照，狀態不會前後矛盾。
const (
	selectTaskState = `SELECT input.task_id, t.submitted_at,
			r.executor_session_id, r.result, r.total_cost_usd, r.num_turns,
			r.permission_denials, r.completed_at, r.read_at,
			ARRAY(
				SELECT q.id FROM task_quarantines q
				WHERE q.task_id = input.task_id
				ORDER BY q.id
			)
		FROM `

	joinTaskState = ` input
		LEFT JOIN tasks t ON t.id = input.task_id
		LEFT JOIN LATERAL (
			SELECT * FROM task_results
			WHERE task_id = input.task_id
			ORDER BY completed_at DESC, executor_session_id DESC
			LIMIT 1
		) r ON true`
)

// GetTask 查詢任務狀態；completed 時附上最新一筆結果，並將該筆標記為已讀。
// 查無任務不是 error，而是回傳 TaskStatusNotFound。
func GetTask(ctx context.Context, pool *pgxpool.Pool, taskID string) (TaskState, error) {
	state, err := scanTaskState(pool.QueryRow(ctx,
		selectTaskState+`(SELECT $1::text AS task_id)`+joinTaskState,
		taskID,
	))
	if err != nil {
		return TaskState{}, fmt.Errorf("query task: %w", err)
	}

	markResultsRead(ctx, pool, []TaskState{state})

	return state, nil
}

// ListTasks 查詢同一個 submittedFrom 最新提交的任務（最多 listTasksLimit 筆），
// 並將回傳的結果標記為已讀；truncated 表示還有更舊的任務未列出。
func ListTasks(ctx context.Context, pool *pgxpool.Pool, submittedFrom string) (states []TaskState, truncated bool, err error) {
	rows, err := pool.Query(ctx,
		selectTaskState+`(
			SELECT id AS task_id FROM tasks
			WHERE submitted_from = $1
			ORDER BY submitted_at DESC, id DESC
			LIMIT $2
		)`+joinTaskState+`
		ORDER BY t.submitted_at DESC, t.id DESC`,
		submittedFrom, listTasksLimit+1, // 多取一筆，用來判斷是否還有更多
	)
	if err != nil {
		return nil, false, fmt.Errorf("query tasks: %w", err)
	}

	states, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (TaskState, error) {
		return scanTaskState(row)
	})
	if err != nil {
		return nil, false, fmt.Errorf("query tasks: %w", err)
	}

	if len(states) > listTasksLimit {
		states = states[:listTasksLimit]
		truncated = true
	}

	markResultsRead(ctx, pool, states)

	return states, truncated, nil
}

func scanTaskState(row pgx.Row) (TaskState, error) {
	var (
		state         TaskState
		sessionID     *string
		result        *string
		totalCostUSD  *float64
		numTurns      *int
		denials       []task.Denial
		completedAt   *time.Time
		readAt        *time.Time
		quarantineIDs []string
	)

	err := row.Scan(
		&state.TaskID, &state.SubmittedAt,
		&sessionID, &result, &totalCostUSD, &numTurns,
		&denials, &completedAt, &readAt,
		&quarantineIDs,
	)
	if err != nil {
		return TaskState{}, err
	}

	switch {
	case sessionID != nil:
		// 結果優先於隔離紀錄：被隔離的任務 replay 後可能成功
		state.Status = TaskStatusCompleted
		state.Result = &TaskResult{
			ExecutorSessionID: *sessionID,
			Result:            *result,
			TotalCostUSD:      *totalCostUSD,
			NumTurns:          *numTurns,
			PermissionDenials: denials,
			CompletedAt:       *completedAt,
			ReadAt:            readAt,
		}
	case len(quarantineIDs) > 0:
		state.Status = TaskStatusQuarantined
		state.QuarantineIDs = quarantineIDs
	case state.SubmittedAt != nil:
		state.Status = TaskStatusPending
	default:
		state.Status = TaskStatusNotFound
	}

	return state, nil
}

// markResultsRead 標記尚未讀過的結果，並把時間填回各 Result.ReadAt。
// 已讀標記只是附帶資訊，失敗時只記錄，呼叫端仍拿到已查到的結果（ReadAt 留空），下次查詢會再補標。
func markResultsRead(ctx context.Context, pool *pgxpool.Pool, states []TaskState) {
	unread := make(map[string]*TaskResult)
	var sessionIDs []string

	for _, state := range states {
		if state.Result != nil && state.Result.ReadAt == nil {
			unread[state.Result.ExecutorSessionID] = state.Result
			sessionIDs = append(sessionIDs, state.Result.ExecutorSessionID)
		}
	}

	if len(sessionIDs) == 0 {
		return
	}

	if err := updateReadAt(ctx, pool, sessionIDs, unread); err != nil {
		slog.Warn("mark results read failed", "error", err, "executor_session_ids", sessionIDs)
	}
}

func updateReadAt(
	ctx context.Context,
	pool *pgxpool.Pool,
	sessionIDs []string,
	unread map[string]*TaskResult,
) error {
	// 資料列被鎖住時不要讓呼叫端等到整個查詢逾時
	ctx, cancel := context.WithTimeout(ctx, markReadTimeout)
	defer cancel()

	// 先依固定順序上鎖，避免同時更新同一批資料列的查詢互相死鎖。
	// 用 COALESCE 而非 WHERE read_at IS NULL：後到的一方仍能取回先寫入的時間。
	rows, err := pool.Query(ctx,
		`WITH locked AS (
			SELECT executor_session_id FROM task_results
			WHERE executor_session_id = ANY($1)
			ORDER BY executor_session_id
			FOR UPDATE
		)
		UPDATE task_results r
		SET read_at = COALESCE(r.read_at, now())
		FROM locked
		WHERE r.executor_session_id = locked.executor_session_id
		RETURNING r.executor_session_id, r.read_at`,
		sessionIDs,
	)
	if err != nil {
		return fmt.Errorf("update read_at: %w", err)
	}

	type mark struct {
		SessionID string
		ReadAt    time.Time
	}

	// 全部讀完、確定更新成功後才填回，避免中途失敗卻回報部分已讀
	marks, err := pgx.CollectRows(rows, pgx.RowToStructByPos[mark])
	if err != nil {
		return fmt.Errorf("update read_at: %w", err)
	}

	for _, m := range marks {
		unread[m.SessionID].ReadAt = &m.ReadAt
	}

	return nil
}
