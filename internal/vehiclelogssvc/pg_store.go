// Package vehiclelogssvc provides PostgreSQL storage for vehicle logs.
package vehiclelogssvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements vehicle logs storage using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a vehicle logs store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// ListOdometerReadings returns odometer readings for a vehicle ordered newest first.
func (s *PGStore) ListOdometerReadings(ctx context.Context, vehicleID string) ([]OdometerReading, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, vehicle_id, read_at, kilometers, source, recorded_by_user_id, created_at
		FROM vehicle_odometer_readings
		WHERE vehicle_id = $1
		ORDER BY read_at DESC, created_at DESC
	`, vehicleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	readings := make([]OdometerReading, 0)
	for rows.Next() {
		var r OdometerReading
		if err := rows.Scan(&r.ID, &r.VehicleID, &r.ReadAt, &r.Kilometers, &r.Source, &r.RecordedByUserID, &r.CreatedAt); err != nil {
			return nil, err
		}
		readings = append(readings, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return readings, nil
}

// CreateOdometerReading inserts a new odometer reading.
func (s *PGStore) CreateOdometerReading(ctx context.Context, r *OdometerReading) error {
	r.CreatedAt = time.Now().UTC()
	_, err := s.pool.Exec(ctx, `
		INSERT INTO vehicle_odometer_readings (id, vehicle_id, read_at, kilometers, source, recorded_by_user_id, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, r.ID, r.VehicleID, r.ReadAt, r.Kilometers, r.Source, r.RecordedByUserID, r.CreatedAt)
	return err
}

// ListFuelLogs returns fuel logs for a vehicle ordered newest first.
func (s *PGStore) ListFuelLogs(ctx context.Context, vehicleID string) ([]FuelLog, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, vehicle_id, service_run_id, filled_at, liters, cost, currency, odometer_km, station_name, created_at
		FROM fuel_logs
		WHERE vehicle_id = $1
		ORDER BY filled_at DESC, created_at DESC
	`, vehicleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	logs := make([]FuelLog, 0)
	for rows.Next() {
		var f FuelLog
		if err := rows.Scan(&f.ID, &f.VehicleID, &f.ServiceRunID, &f.FilledAt, &f.Liters, &f.Cost, &f.Currency, &f.OdometerKM, &f.StationName, &f.CreatedAt); err != nil {
			return nil, err
		}
		logs = append(logs, f)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return logs, nil
}

// CreateFuelLog inserts a new fuel log.
func (s *PGStore) CreateFuelLog(ctx context.Context, f *FuelLog) error {
	f.CreatedAt = time.Now().UTC()
	_, err := s.pool.Exec(ctx, `
		INSERT INTO fuel_logs (id, vehicle_id, service_run_id, filled_at, liters, cost, currency, odometer_km, station_name, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, f.ID, f.VehicleID, f.ServiceRunID, f.FilledAt, f.Liters, f.Cost, f.Currency, f.OdometerKM, f.StationName, f.CreatedAt)
	return err
}
