// Package calendarssvc provides PostgreSQL storage for calendars.
package calendarssvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements Store using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a calendar store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

var _ Store = (*PGStore)(nil)

// ListCalendars returns calendars for a fleet plus system-wide defaults.
func (s *PGStore) ListCalendars(ctx context.Context, fleetID string) ([]Calendar, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, fleet_id, name, country_code, is_default, is_system, created_at, updated_at
		FROM calendars
		WHERE fleet_id = $1 OR is_system = true OR is_default = true
		ORDER BY is_system DESC, is_default DESC, name
	`, fleetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	calendars := make([]Calendar, 0)
	for rows.Next() {
		var cal Calendar
		if err := rows.Scan(
			&cal.ID,
			&cal.FleetID,
			&cal.Name,
			&cal.CountryCode,
			&cal.IsDefault,
			&cal.IsSystem,
			&cal.CreatedAt,
			&cal.UpdatedAt,
		); err != nil {
			return nil, err
		}
		calendars = append(calendars, cal)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return calendars, nil
}

// CreateCalendar inserts a new calendar.
func (s *PGStore) CreateCalendar(ctx context.Context, cal *Calendar) error {
	now := time.Now().UTC()
	cal.CreatedAt = now
	cal.UpdatedAt = now
	_, err := s.pool.Exec(ctx, `
		INSERT INTO calendars (id, fleet_id, name, country_code, is_default, is_system, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, cal.ID, cal.FleetID, cal.Name, cal.CountryCode, cal.IsDefault, cal.IsSystem, cal.CreatedAt, cal.UpdatedAt)
	return err
}

// ListCalendarDays returns special days for a calendar within an optional date range.
func (s *PGStore) ListCalendarDays(ctx context.Context, calendarID string, from, to string) ([]CalendarDay, error) {
	query := `
		SELECT id, calendar_id, to_char(date, 'YYYY-MM-DD') as date, day_type, label, created_at
		FROM calendar_days
		WHERE calendar_id = $1
	`
	args := []interface{}{calendarID}
	argCount := 1
	if from != "" {
		argCount++
		query += ` AND date >= $` + itoa(argCount)
		args = append(args, from)
	}
	if to != "" {
		argCount++
		query += ` AND date <= $` + itoa(argCount)
		args = append(args, to)
	}
	query += ` ORDER BY date`

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	days := make([]CalendarDay, 0)
	for rows.Next() {
		var day CalendarDay
		if err := rows.Scan(
			&day.ID,
			&day.CalendarID,
			&day.Date,
			&day.DayType,
			&day.Label,
			&day.CreatedAt,
		); err != nil {
			return nil, err
		}
		days = append(days, day)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return days, nil
}

// CreateCalendarDay inserts a special day override.
func (s *PGStore) CreateCalendarDay(ctx context.Context, day *CalendarDay) error {
	day.CreatedAt = time.Now().UTC()
	_, err := s.pool.Exec(ctx, `
		INSERT INTO calendar_days (id, calendar_id, date, day_type, label, created_at)
		VALUES ($1, $2, $3::date, $4, $5, $6)
	`, day.ID, day.CalendarID, day.Date, day.DayType, day.Label, day.CreatedAt)
	return err
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits []byte
	for n > 0 {
		digits = append([]byte{byte('0' + n%10)}, digits...)
		n /= 10
	}
	return string(digits)
}
