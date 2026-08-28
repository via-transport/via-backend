// Package maintenancesvc provides PostgreSQL storage for maintenance reminders.
package maintenancesvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements maintenance storage using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a maintenance store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// ListReminders returns maintenance reminders for a vehicle ordered by status and due date.
func (s *PGStore) ListReminders(ctx context.Context, vehicleID string) ([]MaintenanceReminder, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, vehicle_id, reminder_type, interval_km, interval_months, last_done_km, last_done_at, due_km, due_at, status, created_at
		FROM maintenance_reminders
		WHERE vehicle_id = $1
		ORDER BY
			CASE status
				WHEN 'overdue' THEN 0
				WHEN 'due_soon' THEN 1
				WHEN 'upcoming' THEN 2
				ELSE 3
			END,
			due_at NULLS LAST,
			created_at DESC
	`, vehicleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	reminders := make([]MaintenanceReminder, 0)
	for rows.Next() {
		var r MaintenanceReminder
		if err := rows.Scan(
			&r.ID, &r.VehicleID, &r.ReminderType, &r.IntervalKM, &r.IntervalMonths,
			&r.LastDoneKM, &r.LastDoneAt, &r.DueKM, &r.DueAt, &r.Status, &r.CreatedAt,
		); err != nil {
			return nil, err
		}
		reminders = append(reminders, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return reminders, nil
}

// CreateReminder inserts a new maintenance reminder.
func (s *PGStore) CreateReminder(ctx context.Context, r *MaintenanceReminder) error {
	r.CreatedAt = time.Now().UTC()
	_, err := s.pool.Exec(ctx, `
		INSERT INTO maintenance_reminders (
			id, vehicle_id, reminder_type, interval_km, interval_months,
			last_done_km, last_done_at, due_km, due_at, status, created_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
	`, r.ID, r.VehicleID, r.ReminderType, r.IntervalKM, r.IntervalMonths,
		r.LastDoneKM, r.LastDoneAt, r.DueKM, r.DueAt, r.Status, r.CreatedAt)
	return err
}

// UpdateReminder updates an existing maintenance reminder.
func (s *PGStore) UpdateReminder(ctx context.Context, r *MaintenanceReminder) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE maintenance_reminders SET
			reminder_type = $2,
			interval_km = $3,
			interval_months = $4,
			last_done_km = $5,
			last_done_at = $6,
			due_km = $7,
			due_at = $8,
			status = $9
		WHERE id = $1
	`, r.ID, r.ReminderType, r.IntervalKM, r.IntervalMonths,
		r.LastDoneKM, r.LastDoneAt, r.DueKM, r.DueAt, r.Status)
	return err
}

// DeleteReminder removes a maintenance reminder.
func (s *PGStore) DeleteReminder(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM maintenance_reminders WHERE id = $1`, id)
	return err
}
