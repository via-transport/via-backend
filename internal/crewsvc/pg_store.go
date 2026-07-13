// Package crewsvc provides PostgreSQL storage for crew management.
package crewsvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements crew storage using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a crew store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// ListCrewMembers returns active driver profiles for a fleet that can act as crew.
func (s *PGStore) ListCrewMembers(ctx context.Context, fleetID string) ([]CrewMember, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT dp.id, dp.fleet_id, dp.full_name, dp.email, dp.phone, 'driver', dp.is_active, dp.created_at
		FROM driver_profiles dp
		WHERE dp.fleet_id = $1 AND dp.is_active = true
		ORDER BY dp.full_name
	`, fleetID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	members := make([]CrewMember, 0)
	for rows.Next() {
		var m CrewMember
		if err := rows.Scan(&m.ID, &m.FleetID, &m.FullName, &m.Email, &m.Phone, &m.Role, &m.IsActive, &m.CreatedAt); err != nil {
			return nil, err
		}
		members = append(members, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return members, nil
}

// ListRunCrew returns crew assignments for a service run.
func (s *PGStore) ListRunCrew(ctx context.Context, runID string) ([]RunCrewAssignment, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT src.id, src.service_run_id, src.driver_profile_id, src.vehicle_id, src.role, src.is_primary, src.assigned_at,
		       dp.full_name, COALESCE(v.nickname, v.registration_number, src.vehicle_id)
		FROM service_run_crew src
		JOIN driver_profiles dp ON dp.id = src.driver_profile_id
		JOIN vehicles v ON v.id = src.vehicle_id
		WHERE src.service_run_id = $1
		ORDER BY src.role, src.is_primary DESC, dp.full_name
	`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	assignments := make([]RunCrewAssignment, 0)
	for rows.Next() {
		var a RunCrewAssignment
		if err := rows.Scan(
			&a.ID, &a.ServiceRunID, &a.CrewMemberID, &a.VehicleID, &a.Role, &a.IsPrimary, &a.AssignedAt,
			&a.CrewMemberName, &a.VehicleLabel,
		); err != nil {
			return nil, err
		}
		assignments = append(assignments, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return assignments, nil
}

// AssignRunCrew creates a crew assignment for a service run.
func (s *PGStore) AssignRunCrew(ctx context.Context, a *RunCrewAssignment, assignedBy string) error {
	a.AssignedAt = time.Now().UTC()
	_, err := s.pool.Exec(ctx, `
		INSERT INTO service_run_crew (id, service_run_id, driver_profile_id, vehicle_id, role, is_primary, assigned_at, assigned_by_user_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (service_run_id, role) WHERE is_primary = true
		DO UPDATE SET driver_profile_id = EXCLUDED.driver_profile_id, vehicle_id = EXCLUDED.vehicle_id, assigned_at = EXCLUDED.assigned_at, assigned_by_user_id = EXCLUDED.assigned_by_user_id
	`, a.ID, a.ServiceRunID, a.CrewMemberID, a.VehicleID, a.Role, a.IsPrimary, a.AssignedAt, assignedBy)
	return err
}

// RemoveRunCrew removes a crew assignment from a service run.
func (s *PGStore) RemoveRunCrew(ctx context.Context, assignmentID string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM service_run_crew WHERE id = $1`, assignmentID)
	return err
}

// ListServiceDefaultCrew returns default crew configured for a service.
func (s *PGStore) ListServiceDefaultCrew(ctx context.Context, serviceID string) ([]ServiceDefaultCrew, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT sdc.id, sdc.service_id, sdc.driver_profile_id, sdc.role, sdc.priority, sdc.is_active, sdc.created_at,
		       dp.full_name
		FROM service_default_crew sdc
		JOIN driver_profiles dp ON dp.id = sdc.driver_profile_id
		WHERE sdc.service_id = $1 AND sdc.is_active = true
		ORDER BY sdc.role, sdc.priority DESC, dp.full_name
	`, serviceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	crew := make([]ServiceDefaultCrew, 0)
	for rows.Next() {
		var c ServiceDefaultCrew
		if err := rows.Scan(
			&c.ID, &c.ServiceID, &c.CrewMemberID, &c.Role, &c.Priority, &c.IsActive, &c.CreatedAt,
			&c.CrewMemberName,
		); err != nil {
			return nil, err
		}
		crew = append(crew, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return crew, nil
}

// AddServiceDefaultCrew adds a default crew member to a service.
func (s *PGStore) AddServiceDefaultCrew(ctx context.Context, c *ServiceDefaultCrew) error {
	c.CreatedAt = time.Now().UTC()
	_, err := s.pool.Exec(ctx, `
		INSERT INTO service_default_crew (id, service_id, driver_profile_id, role, priority, is_active, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (service_id, role, driver_profile_id) DO UPDATE SET
			priority = EXCLUDED.priority, is_active = EXCLUDED.is_active
	`, c.ID, c.ServiceID, c.CrewMemberID, c.Role, c.Priority, c.IsActive, c.CreatedAt)
	return err
}
