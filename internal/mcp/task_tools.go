package mcp

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"app/internal/messaging"
	"app/internal/store"
	"app/internal/task"
	"github.com/jackc/pgx/v5/pgxpool"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"
)

const queryTimeout = 10 * time.Second

// 資料庫存不下的值（過長或含 NUL）會讓任務照跑、結果卻無法入庫，因此在發布前擋下；
// 也能擋掉沒有展開的 $CLAUDE_CODE_SESSION_ID
var validSubmittedFrom = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

type SubmitTaskInput struct {
	Prompt string             `json:"prompt"`
	Policy string             `json:"policy"`
	Attach []task.Attachement `json:"attachment,omitempty"`

	SubmittedFrom string `json:"submitted_from,omitempty" jsonschema:"選填，你的 Claude Code session ID，用 Bash 執行 printenv CLAUDE_CODE_SESSION_ID 取得後填入實際的值；只有之後要用 listTasks 查回任務時才需要"`
}

type SubmitTaskOutput struct {
	TaskID   string `json:"task_id"`
	Stream   string `json:"stream"`
	Sequence uint64 `json:"sequence"`
}

func submitTask(js jetstream.JetStream) mcpsdk.ToolHandlerFor[SubmitTaskInput, SubmitTaskOutput] {
	return func(
		ctx context.Context,
		_ *mcpsdk.CallToolRequest,
		input SubmitTaskInput,
	) (*mcpsdk.CallToolResult, SubmitTaskOutput, error) {
		submittedFrom := strings.TrimSpace(input.SubmittedFrom)
		if submittedFrom != "" && !validSubmittedFrom.MatchString(submittedFrom) {
			return nil, SubmitTaskOutput{}, errors.New(
				"submitted_from must be the actual session ID (letters, digits, _ or -, at most 128 characters), not the variable name",
			)
		}

		taskID := nuid.Next()

		ack, err := messaging.PublishTask(ctx, js, task.Task{
			ID:     taskID,
			Prompt: input.Prompt,
			Attach: input.Attach,

			SubmittedFrom: submittedFrom,
		}, task.Policy(input.Policy))
		if err != nil {
			return nil, SubmitTaskOutput{}, fmt.Errorf("publish task: %w", err)
		}

		return nil, SubmitTaskOutput{
			TaskID:   taskID,
			Stream:   ack.Stream,
			Sequence: ack.Sequence,
		}, nil
	}
}

type GetTaskInput struct {
	TaskID string `json:"task_id" jsonschema:"submitTask 回傳的 task_id"`
}

// 數值與字串用指標，才能區分「不適用而省略」與「值剛好是 0 或空字串」
type GetTaskOutput struct {
	TaskID      string     `json:"task_id"`
	Status      string     `json:"status" jsonschema:"completed、quarantined、pending、not_found 其中之一"`
	SubmittedAt *time.Time `json:"submitted_at,omitempty"`

	Result            *string  `json:"result,omitempty"`
	ExecutorSessionID string   `json:"executor_session_id,omitempty"`
	TotalCostUSD      *float64 `json:"total_cost_usd,omitempty"`
	NumTurns          *int     `json:"num_turns,omitempty"`
	// omitzero 只省略 nil；completed 且沒有被拒絕的工具時仍輸出 []
	PermissionDenials []PermissionDenial `json:"permission_denials,omitzero"`
	CompletedAt       *time.Time         `json:"completed_at,omitempty"`
	ReadAt            *time.Time         `json:"read_at,omitempty"`

	QuarantineIDs []string `json:"quarantine_ids,omitempty"`
}

// 不直接用 task.Denial：json.RawMessage 會被 SDK 推導成整數陣列，輸出驗證必定失敗；
// any 則不限制型別
type PermissionDenial struct {
	ToolName  string `json:"tool_name"`
	ToolInput any    `json:"tool_input"`
}

func getTask(pool *pgxpool.Pool) mcpsdk.ToolHandlerFor[GetTaskInput, GetTaskOutput] {
	return func(
		ctx context.Context,
		_ *mcpsdk.CallToolRequest,
		input GetTaskInput,
	) (*mcpsdk.CallToolResult, GetTaskOutput, error) {
		if strings.TrimSpace(input.TaskID) == "" {
			return nil, GetTaskOutput{}, errors.New("task_id is required")
		}

		ctx, cancel := context.WithTimeout(ctx, queryTimeout)
		defer cancel()

		state, err := store.GetTask(ctx, pool, input.TaskID)
		if err != nil {
			return nil, GetTaskOutput{}, fmt.Errorf("get task: %w", err)
		}

		return nil, newGetTaskOutput(state), nil
	}
}

type ListTasksInput struct {
	SubmittedFrom string `json:"submitted_from" jsonschema:"提交任務時填入的 submitted_from（Claude Code session ID）"`
}

type ListTasksOutput struct {
	Tasks     []GetTaskOutput `json:"tasks"`
	Truncated bool            `json:"truncated" jsonschema:"true 表示還有更舊的任務未列出"`
}

func listTasks(pool *pgxpool.Pool) mcpsdk.ToolHandlerFor[ListTasksInput, ListTasksOutput] {
	return func(
		ctx context.Context,
		_ *mcpsdk.CallToolRequest,
		input ListTasksInput,
	) (*mcpsdk.CallToolResult, ListTasksOutput, error) {
		// submitTask 存入前已去除頭尾空白，查詢時要一致才對得上
		submittedFrom := strings.TrimSpace(input.SubmittedFrom)
		if submittedFrom == "" {
			return nil, ListTasksOutput{}, errors.New("submitted_from is required")
		}

		ctx, cancel := context.WithTimeout(ctx, queryTimeout)
		defer cancel()

		states, truncated, err := store.ListTasks(ctx, pool, submittedFrom)
		if err != nil {
			return nil, ListTasksOutput{}, fmt.Errorf("list tasks: %w", err)
		}

		// 不可為 nil：nil slice 會輸出 null 而不是 []
		tasks := make([]GetTaskOutput, 0, len(states))
		for _, state := range states {
			tasks = append(tasks, newGetTaskOutput(state))
		}

		return nil, ListTasksOutput{Tasks: tasks, Truncated: truncated}, nil
	}
}

func newGetTaskOutput(state store.TaskState) GetTaskOutput {
	output := GetTaskOutput{
		TaskID:        state.TaskID,
		Status:        string(state.Status),
		SubmittedAt:   state.SubmittedAt,
		QuarantineIDs: state.QuarantineIDs,
	}

	if result := state.Result; result != nil {
		output.Result = &result.Result
		output.ExecutorSessionID = result.ExecutorSessionID
		output.TotalCostUSD = &result.TotalCostUSD
		output.NumTurns = &result.NumTurns
		output.CompletedAt = &result.CompletedAt
		output.ReadAt = result.ReadAt

		output.PermissionDenials = make([]PermissionDenial, 0, len(result.PermissionDenials))
		for _, denial := range result.PermissionDenials {
			output.PermissionDenials = append(output.PermissionDenials, PermissionDenial{
				ToolName:  denial.ToolName,
				ToolInput: denial.ToolInput,
			})
		}
	}

	return output
}

func RegisterTools(server *mcpsdk.Server, js jetstream.JetStream, pool *pgxpool.Pool) {
	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name:        "submitTask",
		Description: "提交任務，policy 為 decision、approval、scoped、readonly 其中之一",
	}, submitTask(js))

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name: "getTask",
		Description: "用 submitTask 回傳的 task_id 查詢任務狀態與結果。" +
			"status 為 completed：已完成，附上最新一次執行的結果；" +
			"quarantined：多次處理失敗已被隔離，需人工 replay，不會自行完成；" +
			"pending：仍在排隊或執行中，請稍後再查；" +
			"not_found：查無此任務，但剛提交的任務可能短暫查不到，請稍候再查一次，仍查不到才視為 task_id 有誤",
	}, getTask(pool))

	mcpsdk.AddTool(server, &mcpsdk.Tool{
		Name: "listTasks",
		Description: "列出以相同 submitted_from 提交的最新 20 個任務，每筆的狀態與結果欄位同 getTask，不需再逐一查詢。" +
			"status 為 completed（附結果）、quarantined（已隔離，需人工處理）或 pending（排隊或執行中，稍後再查）；" +
			"剛提交的任務可能短暫不在清單中",
	}, listTasks(pool))
}
