package servicesvc

import "time"

// Service represents a recurring scheduled run for a route.
type Service struct {
	ID                 string     `json:"id"`
	FleetID            string     `json:"fleet_id"`
	RouteID            string     `json:"route_id"`
	CalendarID         *string    `json:"calendar_id,omitempty"`
	Name               string     `json:"name"`
	ServiceNumber      string     `json:"service_number"`
	Description        string     `json:"description"`
	StartTime          string     `json:"start_time"`
	EndTime            *string    `json:"end_time,omitempty"`
	ActiveDays         []int      `json:"active_days"`
	IsActive           bool       `json:"is_active"`
	EffectiveFrom      string     `json:"effective_from"`
	EffectiveUntil     *string    `json:"effective_until,omitempty"`
	DefaultVehicleID   *string    `json:"default_vehicle_id,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}
