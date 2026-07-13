package routesvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements RouteStore using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a route store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// ListRoutes returns active routes for a fleet, ordered by route number.
func (s *PGStore) ListRoutes(ctx context.Context, fleetID string) ([]Route, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, fleet_id, name, route_number, description, is_active,
		       total_distance_km, estimated_duration_minutes, created_at, updated_at
		FROM routes
		WHERE fleet_id = $1 AND is_active = true
		ORDER BY route_number, name
	`, fleetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	routes := make([]Route, 0)
	for rows.Next() {
		var r Route
		if err := rows.Scan(
			&r.ID,
			&r.FleetID,
			&r.Name,
			&r.RouteNumber,
			&r.Description,
			&r.IsActive,
			&r.TotalDistanceKm,
			&r.EstimatedDurationMinutes,
			&r.CreatedAt,
			&r.UpdatedAt,
		); err != nil {
			return nil, err
		}
		routes = append(routes, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return routes, nil
}

// CreateRoute inserts a new route.
func (s *PGStore) CreateRoute(ctx context.Context, r *Route) error {
	now := time.Now().UTC()
	r.CreatedAt = now
	r.UpdatedAt = now
	_, err := s.pool.Exec(ctx, `
		INSERT INTO routes (id, fleet_id, name, route_number, description, is_active,
		                   total_distance_km, estimated_duration_minutes, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, r.ID, r.FleetID, r.Name, r.RouteNumber, r.Description, r.IsActive,
		r.TotalDistanceKm, r.EstimatedDurationMinutes, r.CreatedAt, r.UpdatedAt)
	return err
}
