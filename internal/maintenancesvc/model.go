// Package maintenancesvc manages vehicle maintenance reminders.
package maintenancesvc

import "time"

// MaintenanceReminder tracks upcoming or due maintenance for a vehicle.
type MaintenanceReminder struct {
	ID             string     `json:"id"`
	VehicleID      string     `json:"vehicle_id"`
	ReminderType   string     `json:"reminder_type"`
	IntervalKM     *int       `json:"interval_km,omitempty"`
	IntervalMonths *int       `json:"interval_months,omitempty"`
	LastDoneKM     *float64   `json:"last_done_km,omitempty"`
	LastDoneAt     *time.Time `json:"last_done_at,omitempty"`
	DueKM          *float64   `json:"due_km,omitempty"`
	DueAt          *time.Time `json:"due_at,omitempty"`
	Status         string     `json:"status"`
	CreatedAt      time.Time  `json:"created_at"`
}
