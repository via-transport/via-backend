package runssvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements Store using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a service run store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

var _ Store = (*PGStore)(nil)

// ListRunsForDate returns service runs for a fleet on a specific date.
func (s *PGStore) ListRunsForDate(ctx context.Context, fleetID string, runDate string) ([]ServiceRun, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.service_id, r.fleet_id, r.route_id, r.service_route_schedule_id,
		       to_char(r.run_date, 'YYYY-MM-DD') as run_date,
		       r.scheduled_start, r.scheduled_end, r.status,
		       r.cancellation_reason, r.override_note,
		       COALESCE(route.name, '') as route_name,
		       COALESCE(service.name, '') as service_name,
		       COALESCE(schedule.label, '') as schedule_label,
		       r.created_at, r.updated_at
		FROM service_runs r
		JOIN services service ON service.id = r.service_id
		JOIN routes route ON route.id = r.route_id
		LEFT JOIN service_route_schedules schedule ON schedule.id = r.service_route_schedule_id
		WHERE r.fleet_id = $1 AND r.run_date = $2::date
		ORDER BY r.scheduled_start, service.name
	`, fleetID, runDate)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	runs := make([]ServiceRun, 0)
	for rows.Next() {
		var run ServiceRun
		var scheduledStart, scheduledEnd *time.Time
		if err := rows.Scan(
			&run.ID,
			&run.ServiceID,
			&run.FleetID,
			&run.RouteID,
			&run.ServiceRouteScheduleID,
			&run.RunDate,
			&scheduledStart,
			&scheduledEnd,
			&run.Status,
			&run.CancellationReason,
			&run.OverrideNote,
			&run.RouteName,
			&run.ServiceName,
			&run.ScheduleLabel,
			&run.CreatedAt,
			&run.UpdatedAt,
		); err != nil {
			return nil, err
		}
		run.ScheduledStart = scheduledStart
		run.ScheduledEnd = scheduledEnd
		runs = append(runs, run)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return runs, nil
}

// GetRunByID returns a single service run by ID.
func (s *PGStore) GetRunByID(ctx context.Context, runID string) (*ServiceRun, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT r.id, r.service_id, r.fleet_id, r.route_id, r.service_route_schedule_id,
		       to_char(r.run_date, 'YYYY-MM-DD') as run_date,
		       r.scheduled_start, r.scheduled_end, r.status,
		       r.cancellation_reason, r.override_note,
		       COALESCE(route.name, '') as route_name,
		       COALESCE(service.name, '') as service_name,
		       COALESCE(schedule.label, '') as schedule_label,
		       r.created_at, r.updated_at
		FROM service_runs r
		JOIN services service ON service.id = r.service_id
		JOIN routes route ON route.id = r.route_id
		LEFT JOIN service_route_schedules schedule ON schedule.id = r.service_route_schedule_id
		WHERE r.id = $1
	`, runID)

	var run ServiceRun
	var scheduledStart, scheduledEnd *time.Time
	if err := row.Scan(
		&run.ID,
		&run.ServiceID,
		&run.FleetID,
		&run.RouteID,
		&run.ServiceRouteScheduleID,
		&run.RunDate,
		&scheduledStart,
		&scheduledEnd,
		&run.Status,
		&run.CancellationReason,
		&run.OverrideNote,
		&run.RouteName,
		&run.ServiceName,
		&run.ScheduleLabel,
		&run.CreatedAt,
		&run.UpdatedAt,
	); err != nil {
		return nil, err
	}
	run.ScheduledStart = scheduledStart
	run.ScheduledEnd = scheduledEnd
	return &run, nil
}

// UpsertRun creates or updates a service run.
func (s *PGStore) UpsertRun(ctx context.Context, run *ServiceRun) error {
	now := time.Now().UTC()
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	run.UpdatedAt = now

	var scheduledStart, scheduledEnd interface{}
	if run.ScheduledStart != nil {
		scheduledStart = *run.ScheduledStart
	}
	if run.ScheduledEnd != nil {
		scheduledEnd = *run.ScheduledEnd
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO service_runs (id, service_id, fleet_id, route_id, service_route_schedule_id, run_date, scheduled_start, scheduled_end,
		                          status, cancellation_reason, override_note, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6::date, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (id) DO UPDATE SET
		    service_id = EXCLUDED.service_id,
		    fleet_id = EXCLUDED.fleet_id,
		    route_id = EXCLUDED.route_id,
		    service_route_schedule_id = EXCLUDED.service_route_schedule_id,
		    run_date = EXCLUDED.run_date,
		    scheduled_start = EXCLUDED.scheduled_start,
		    scheduled_end = EXCLUDED.scheduled_end,
		    status = EXCLUDED.status,
		    cancellation_reason = EXCLUDED.cancellation_reason,
		    override_note = EXCLUDED.override_note,
		    updated_at = EXCLUDED.updated_at
	`, run.ID, run.ServiceID, run.FleetID, run.RouteID, run.ServiceRouteScheduleID, run.RunDate, scheduledStart, scheduledEnd,
		run.Status, run.CancellationReason, run.OverrideNote, run.CreatedAt, run.UpdatedAt)
	return err
}

// UpdateRunStatus updates only the status and note of a run.
func (s *PGStore) UpdateRunStatus(ctx context.Context, runID, status, reason, note string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE service_runs
		SET status = $2,
		    cancellation_reason = COALESCE($3, cancellation_reason),
		    override_note = COALESCE($4, override_note),
		    updated_at = now()
		WHERE id = $1
	`, runID, status, reason, note)
	return err
}

// GenerateRunsForDate creates service runs from active Service Route Schedules
// that should operate on a given date. Each run records its source schedule.
func (s *PGStore) GenerateRunsForDate(ctx context.Context, fleetID string, runDate string) error {
	dayOfWeek := int(time.Now().UTC().Weekday())
	if runDate != "" {
		t, err := time.Parse("2006-01-02", runDate)
		if err == nil {
			dayOfWeek = int(t.Weekday())
		}
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `
		INSERT INTO service_runs (id, service_id, fleet_id, route_id, service_route_schedule_id, run_date, scheduled_start, scheduled_end,
		                          status, created_at, updated_at)
		SELECT gen_random_uuid(), schedule.service_id, schedule.fleet_id, schedule.route_id, schedule.id, $2::date,
		       ($2::date || ' ' || schedule.start_time)::timestamptz,
		       CASE WHEN schedule.end_time IS NOT NULL THEN ($2::date || ' ' || schedule.end_time)::timestamptz ELSE NULL END,
		       'scheduled', now(), now()
		FROM service_route_schedules schedule
		JOIN services s ON s.id = schedule.service_id
		WHERE schedule.fleet_id = $1
		  AND s.is_active = true
		  AND schedule.is_active = true
		  AND schedule.effective_from <= $2::date
		  AND (schedule.effective_until IS NULL OR schedule.effective_until >= $2::date)
		  AND $3 = ANY(schedule.active_days)
		  AND NOT EXISTS (
		      SELECT 1 FROM service_runs r
		      WHERE r.service_route_schedule_id = schedule.id AND r.run_date = $2::date
		  )
	`, fleetID, runDate, dayOfWeek)
	if err != nil {
		return err
	}

	return tx.Commit(ctx)
}
