package store

import (
	"context"
	"fmt"

	"app/internal/task"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func SaveResult(ctx context.Context, pool *pgxpool.Pool, result task.ResultMessage) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, insertIntoTaskErr := tx.Exec(ctx,
			`INSERT INTO tasks (id, submitted_from, submitted_at)
			VALUES ($1, NULLIF($2, ''), $3)
			ON CONFLICT (id) DO NOTHING;`,
			result.TaskID, result.SubmittedFrom, result.SubmittedAt,
		)
		if insertIntoTaskErr != nil {
			return fmt.Errorf("insert task: %w", insertIntoTaskErr)
		}

		_, insertIntoTaskResultErr := tx.Exec(ctx,
			`INSERT INTO task_results
			(executor_session_id, task_id, result, total_cost_usd,
			num_turns, permission_denials, completed_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (executor_session_id) DO NOTHING;`,
			result.ExecutorSessionID, result.TaskID, result.Result, result.TotalCostUSD, result.NumTurns, result.PermissionDenials, result.CompletedAt,
		)

		if insertIntoTaskResultErr != nil {
			return fmt.Errorf("insert task result: %w", insertIntoTaskResultErr)
		}

		return nil
	})
}
