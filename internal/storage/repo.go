package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repo struct {
	pool *pgxpool.Pool
}

func NewRepo(pool *pgxpool.Pool) *Repo {
	return &Repo{pool: pool}
}

func (r *Repo) WithTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type NotificationRow struct {
	ID       int64
	EventID  string
	UserID   int64
	Channel  string
	Status   string
	Attempts int
	LastErr  *string
}

func (r *Repo) InsertPoisonMessage(ctx context.Context, topic string, partition int, messageOffset int64, raw []byte, parseErr error) error {
	q := `
		INSERT INTO poison_messages (topic, partition, message_offset, raw_value, error)
		VALUES ($1, $2, $3, $4, $5);
	`
	_, err := r.pool.Exec(ctx, q, topic, partition, messageOffset, raw, parseErr.Error())
	if err != nil {
		return fmt.Errorf("insert poison message: %w", err)
	}
	return nil
}

func (r *Repo) UpsertEventAndNotifications(
	ctx context.Context,
	eventID string,
	userID int64,
	eventType string,
	eventTS time.Time,
	payload json.RawMessage,
	channels []string,
) (createdEvent bool, notifications []NotificationRow, err error) {
	if len(channels) == 0 {
		return false, nil, errors.New("channels must not be empty")
	}

	err = r.WithTx(ctx, func(tx pgx.Tx) error {
		var inserted bool
		qEvent := `
			INSERT INTO events (event_id, user_id, event_type, event_ts, payload, status)
			VALUES ($1, $2, $3, $4, $5, 'processing')
			ON CONFLICT (event_id) DO NOTHING
			RETURNING true;
		`
		row := tx.QueryRow(ctx, qEvent, eventID, userID, eventType, eventTS, payload)
		if scanErr := row.Scan(&inserted); scanErr != nil {
			if errors.Is(scanErr, pgx.ErrNoRows) {
				inserted = false
			} else {
				return fmt.Errorf("insert event: %w", scanErr)
			}
		}
		createdEvent = inserted

		qNotif := `
			INSERT INTO notifications (event_id, user_id, channel, status, attempts)
			VALUES ($1, $2, $3, 'pending', 0)
			ON CONFLICT (event_id, channel) DO NOTHING;
		`
		for _, ch := range channels {
			if _, execErr := tx.Exec(ctx, qNotif, eventID, userID, ch); execErr != nil {
				return fmt.Errorf("insert notification (channel=%s): %w", ch, execErr)
			}
		}

		qSelect := `
			SELECT id, event_id, user_id, channel, status, attempts, last_error
			FROM notifications
			WHERE event_id = $1
			ORDER BY id ASC;
		`
		rows, qErr := tx.Query(ctx, qSelect, eventID)
		if qErr != nil {
			return fmt.Errorf("select notifications: %w", qErr)
		}
		defer rows.Close()

		var out []NotificationRow
		for rows.Next() {
			var n NotificationRow
			if err := rows.Scan(&n.ID, &n.EventID, &n.UserID, &n.Channel, &n.Status, &n.Attempts, &n.LastErr); err != nil {
				return fmt.Errorf("scan notifications: %w", err)
			}
			out = append(out, n)
		}
		if rows.Err() != nil {
			return fmt.Errorf("iterate notifications: %w", rows.Err())
		}
		notifications = out
		return nil
	})

	return createdEvent, notifications, err
}

func (r *Repo) ListPendingNotificationsByEvent(ctx context.Context, eventID string) ([]NotificationRow, error) {
	q := `
		SELECT id, event_id, user_id, channel, status, attempts, last_error
		FROM notifications
		WHERE event_id = $1
		  AND status IN ('pending', 'failed_temp')
		ORDER BY id ASC;
	`
	rows, err := r.pool.Query(ctx, q, eventID)
	if err != nil {
		return nil, fmt.Errorf("list pending notifications: %w", err)
	}
	defer rows.Close()

	var out []NotificationRow
	for rows.Next() {
		var n NotificationRow
		if err := rows.Scan(&n.ID, &n.EventID, &n.UserID, &n.Channel, &n.Status, &n.Attempts, &n.LastErr); err != nil {
			return nil, fmt.Errorf("scan pending notifications: %w", err)
		}
		out = append(out, n)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("iterate pending notifications: %w", rows.Err())
	}
	return out, nil
}

func (r *Repo) MarkAttempt(ctx context.Context, notificationID int64, status string, lastErr *string) error {
	q := `
		UPDATE notifications
		SET status = $2,
		    attempts = attempts + 1,
		    last_error = $3,
		    updated_at = now()
		WHERE id = $1;
	`
	ct, err := r.pool.Exec(ctx, q, notificationID, status, lastErr)
	if err != nil {
		return fmt.Errorf("mark attempt: %w", err)
	}
	if ct.RowsAffected() != 1 {
		return fmt.Errorf("mark attempt: expected 1 row, got %d", ct.RowsAffected())
	}
	return nil
}

func (r *Repo) UpdateEventStatusIfComplete(ctx context.Context, eventID string) (string, error) {
	q := `
		WITH agg AS (
			SELECT
				COALESCE(bool_or(status = 'failed_perm'), false) AS has_failed_perm,
				COALESCE(bool_and(status = 'sent'), false)       AS all_sent
			FROM notifications
			WHERE event_id = $1
		)
		UPDATE events e
		SET status = CASE
			WHEN (SELECT has_failed_perm FROM agg) THEN 'failed_permanent'
			WHEN (SELECT all_sent FROM agg) THEN 'done'
			ELSE e.status
		END,
		updated_at = now()
		WHERE e.event_id = $1
		RETURNING e.status;
	`
	var st string
	if err := r.pool.QueryRow(ctx, q, eventID).Scan(&st); err != nil {
		return "", fmt.Errorf("update event status: %w", err)
	}
	return st, nil
}
