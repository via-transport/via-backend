// Package vehiclelogssvc manages vehicle odometer readings and fuel logs.
package vehiclelogssvc

import "time"

// OdometerReading is a single odometer snapshot for a vehicle.
type OdometerReading struct {
	ID              string    `json:"id"`
	VehicleID       string    `json:"vehicle_id"`
	ReadAt          time.Time `json:"read_at"`
	Kilometers      float64   `json:"kilometers"`
	Source          string    `json:"source"`
	RecordedByUserID string   `json:"recorded_by_user_id"`
	CreatedAt       time.Time `json:"created_at"`
}

// FuelLog is a single fuel purchase/refill event for a vehicle.
type FuelLog struct {
	ID          string     `json:"id"`
	VehicleID   string     `json:"vehicle_id"`
	ServiceRunID *string   `json:"service_run_id,omitempty"`
	FilledAt    time.Time  `json:"filled_at"`
	Liters      float64    `json:"liters"`
	Cost        *float64   `json:"cost,omitempty"`
	Currency    string     `json:"currency"`
	OdometerKM  *float64   `json:"odometer_km,omitempty"`
	StationName string     `json:"station_name,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
}
