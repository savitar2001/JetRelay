package task

import (
	"encoding/json"
	"time"
)

type Task struct {
	ID            string        `json:"task_id"`
	Prompt        string        `json:"prompt"`
	Attach        []Attachement `json:"attachment,omitempty"`
	SubmittedFrom string        `json:"submitted_from,omitempty"`
}

type Attachement struct {
	Name string `json:"name"`
	URI  string `json:"uri"`
}

type Denial struct {
	ToolName  string          `json:"tool_name"`
	ToolInput json.RawMessage `json:"tool_input"`
}

type ResultMessage struct {
	TaskID            string    `json:"task_id"`
	ExecutorSessionID string    `json:"executor_session_id"`
	Result            string    `json:"result"`
	TotalCostUSD      float64   `json:"total_cost_usd"`
	NumTurns          int       `json:"num_turns"`
	PermissionDenials []Denial  `json:"permission_denials"`
	CompletedAt       time.Time `json:"completed_at"`
	SubmittedAt       time.Time `json:"submitted_at"`
	SubmittedFrom     string    `json:"submitted_from,omitempty"`
}
