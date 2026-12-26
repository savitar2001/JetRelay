package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func SaveTask(ctx context.Context, pool *pgxpool.Pool, taskID, submittedFrom string, submittedAt time.Time) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO tasks (id, submitted_from, submitted_at)
		VALUES ($1, NULLIF($2, ''), $3)
		ON CONFLICT (id) DO NOTHING`,
		taskID, submittedFrom, submittedAt,
	)
	if err != nil {
		return fmt.Errorf("insert task: %w", err)
	}

	return nil
}
