package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

func SaveQuarantine(ctx context.Context, pool *pgxpool.Pool, quarantineID, taskID string) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO task_quarantines (id, task_id)
		VALUES ($1, $2)
		ON CONFLICT (id) DO NOTHING`,
		quarantineID, taskID,
	)
	if err != nil {
		return fmt.Errorf("insert task quarantine: %w", err)
	}

	return nil
}
