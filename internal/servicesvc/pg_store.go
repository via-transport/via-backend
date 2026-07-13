package servicesvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements ServiceStore using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a service store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// ListServices returns active services for a fleet, ordered by service number.
func (s *PGStore) ListServices(ctx context.Context, fleetID string) ([]Service, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, fleet_id, route_id, calendar_id, name, service_number, description,
		       to_char(start_time, 'HH24:MI:SS') as start_time,
		       to_char(end_time, 'HH24:MI:SS') as end_time,
		       active_days,
		       is_active,
		       to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		       to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		       default_vehicle_id,
		       created_at, updated_at
		FROM services
		WHERE fleet_id = $1 AND is_active = true
		ORDER BY service_number, name
	`, fleetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	services := make([]Service, 0)
	for rows.Next() {
		var svc serviceRow
		if err := rows.Scan(
			&svc.ID,
			&svc.FleetID,
			&svc.RouteID,
			&svc.CalendarID,
			&svc.Name,
			&svc.ServiceNumber,
			&svc.Description,
			&svc.StartTime,
			&svc.EndTime,
			&svc.ActiveDays,
			&svc.IsActive,
			&svc.EffectiveFrom,
			&svc.EffectiveUntil,
			&svc.DefaultVehicleID,
			&svc.CreatedAt,
			&svc.UpdatedAt,
		); err != nil {
			return nil, err
		}
		services = append(services, svc.toModel())
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return services, nil
}

// CreateService inserts a new service.
func (s *PGStore) CreateService(ctx context.Context, svc *Service) error {
	now := time.Now().UTC()
	svc.CreatedAt = now
	svc.UpdatedAt = now
	if !svc.IsActive {
		svc.IsActive = true
	}
	if svc.EffectiveFrom == "" {
		svc.EffectiveFrom = now.Format("2006-01-02")
	}

	var endTime, effectiveUntil interface{}
	if svc.EndTime != nil && *svc.EndTime != "" {
		endTime = *svc.EndTime
	} else {
		endTime = nil
	}
	if svc.EffectiveUntil != nil && *svc.EffectiveUntil != "" {
		effectiveUntil = *svc.EffectiveUntil
	} else {
		effectiveUntil = nil
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO services (id, fleet_id, route_id, calendar_id, name, service_number, description,
		                      start_time, end_time, active_days, is_active, effective_from, effective_until,
		                      default_vehicle_id, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7,
		        $8::time, $9::time, $10, $11, $12::date, $13::date,
		        $14, $15, $16)
	`, svc.ID, svc.FleetID, svc.RouteID, svc.CalendarID, svc.Name, svc.ServiceNumber, svc.Description,
		svc.StartTime, endTime, pgtype.Array[int32]{Elements: intSliceToInt32(svc.ActiveDays), Dims: []pgtype.ArrayDimension{{Length: int32(len(svc.ActiveDays)), LowerBound: 1}}}, svc.IsActive,
		svc.EffectiveFrom, effectiveUntil, svc.DefaultVehicleID, svc.CreatedAt, svc.UpdatedAt)
	return err
}

type serviceRow struct {
	ID               string
	FleetID          string
	RouteID          string
	CalendarID       *string
	Name             string
	ServiceNumber    string
	Description      string
	StartTime        string
	EndTime          *string
	ActiveDays       []int32
	IsActive         bool
	EffectiveFrom    string
	EffectiveUntil   *string
	DefaultVehicleID *string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

func (r serviceRow) toModel() Service {
	return Service{
		ID:               r.ID,
		FleetID:          r.FleetID,
		RouteID:          r.RouteID,
		CalendarID:       r.CalendarID,
		Name:             r.Name,
		ServiceNumber:    r.ServiceNumber,
		Description:      r.Description,
		StartTime:        r.StartTime,
		EndTime:          r.EndTime,
		ActiveDays:       int32SliceToInt(r.ActiveDays),
		IsActive:         r.IsActive,
		EffectiveFrom:    r.EffectiveFrom,
		EffectiveUntil:   r.EffectiveUntil,
		DefaultVehicleID: r.DefaultVehicleID,
		CreatedAt:        r.CreatedAt,
		UpdatedAt:        r.UpdatedAt,
	}
}

func int32SliceToInt(in []int32) []int {
	out := make([]int, len(in))
	for i, v := range in {
		out[i] = int(v)
	}
	return out
}

func intSliceToInt32(in []int) []int32 {
	out := make([]int32, len(in))
	for i, v := range in {
		out[i] = int32(v)
	}
	return out
}
