package routesvc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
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
		return nil, routeStoreUnavailable("query routes", err)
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
			return nil, routeStoreUnavailable("scan route", err)
		}
		r.Stops = make([]RouteStop, 0)
		routes = append(routes, r)
	}
	if err := rows.Err(); err != nil {
		return nil, routeStoreUnavailable("iterate routes", err)
	}
	if len(routes) == 0 {
		return routes, nil
	}

	routeIDs := make([]string, len(routes))
	routeIndexes := make(map[string]int, len(routes))
	for index := range routes {
		routeIDs[index] = routes[index].ID
		routeIndexes[routes[index].ID] = index
	}
	stopRows, err := s.pool.Query(ctx, `
		SELECT id, route_id, name, stop_order, kind, allows_boarding, allows_alighting,
		       latitude, longitude, estimated_minutes_from_start, is_active, created_at
		FROM route_stops
		WHERE route_id = ANY($1) AND is_active = true
		ORDER BY route_id, stop_order
	`, routeIDs)
	if err != nil {
		return nil, routeStoreUnavailable("query route stops", err)
	}
	defer stopRows.Close()

	for stopRows.Next() {
		var stop RouteStop
		if err := stopRows.Scan(
			&stop.ID,
			&stop.RouteID,
			&stop.Name,
			&stop.StopOrder,
			&stop.Kind,
			&stop.AllowsBoarding,
			&stop.AllowsAlighting,
			&stop.Latitude,
			&stop.Longitude,
			&stop.EstimatedMinutesFromStart,
			&stop.IsActive,
			&stop.CreatedAt,
		); err != nil {
			return nil, routeStoreUnavailable("scan route stop", err)
		}
		if index, ok := routeIndexes[stop.RouteID]; ok {
			routes[index].Stops = append(routes[index].Stops, stop)
		}
	}
	if err := stopRows.Err(); err != nil {
		return nil, routeStoreUnavailable("iterate route stops", err)
	}
	return routes, nil
}

// CreateRoute inserts a route and all ordered stops atomically.
func (s *PGStore) CreateRoute(ctx context.Context, r *Route) error {
	now := time.Now().UTC()
	r.CreatedAt = now
	r.UpdatedAt = now

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return routeStoreUnavailable("begin create route transaction", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = tx.Exec(ctx, `
		INSERT INTO routes (id, fleet_id, name, route_number, description, is_active,
		                   total_distance_km, estimated_duration_minutes, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, r.ID, r.FleetID, r.Name, r.RouteNumber, r.Description, r.IsActive,
		r.TotalDistanceKm, r.EstimatedDurationMinutes, r.CreatedAt, r.UpdatedAt)
	if err != nil {
		return classifyCreateRouteError("insert route", err)
	}

	stopCount := len(r.Stops)
	for index := range r.Stops {
		stop := &r.Stops[index]
		stop.RouteID = r.ID
		stop.CreatedAt = now
		if stop.Kind == "" {
			switch index {
			case 0:
				stop.Kind = string(RouteStopKindOrigin)
			case stopCount - 1:
				stop.Kind = string(RouteStopKindDestination)
			default:
				stop.Kind = string(RouteStopKindBoardingStop)
			}
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO route_stops (
				id, route_id, name, stop_order, kind, allows_boarding, allows_alighting,
				latitude, longitude, estimated_minutes_from_start, is_active, created_at
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		`, stop.ID, stop.RouteID, stop.Name, stop.StopOrder, stop.Kind, stop.AllowsBoarding, stop.AllowsAlighting,
			stop.Latitude, stop.Longitude, stop.EstimatedMinutesFromStart, stop.IsActive, stop.CreatedAt)
		if err != nil {
			return classifyCreateRouteError("insert route stop", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return routeStoreUnavailable("commit create route transaction", err)
	}
	return nil
}

func classifyCreateRouteError(operation string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "idx_routes_fleet_number" {
		return fmt.Errorf("%w: %s", ErrRouteNumberConflict, operation)
	}
	return routeStoreUnavailable(operation, err)
}

func routeStoreUnavailable(operation string, err error) error {
	return fmt.Errorf("%w: %s: %v", ErrRouteStoreUnavailable, operation, err)
}
