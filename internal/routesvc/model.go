// Package routesvc manages route paths and stops.
package routesvc

import "time"

// Route represents a transport path library entry.
type Route struct {
	ID                      string    `json:"id"`
	FleetID                 string    `json:"fleet_id"`
	Name                    string    `json:"name"`
	RouteNumber             string    `json:"route_number"`
	Description             string    `json:"description,omitempty"`
	IsActive                bool      `json:"is_active"`
	TotalDistanceKm         *float64  `json:"total_distance_km,omitempty"`
	EstimatedDurationMinutes *int     `json:"estimated_duration_minutes,omitempty"`
	CreatedAt               time.Time `json:"created_at"`
	UpdatedAt               time.Time `json:"updated_at"`
}
