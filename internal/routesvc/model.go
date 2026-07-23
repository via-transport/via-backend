// Package routesvc manages route paths and stops.
package routesvc

import "time"

// RouteStop is an ordered location on a route path.
type RouteStop struct {
	ID                        string    `json:"id,omitempty"`
	RouteID                   string    `json:"route_id,omitempty"`
	Name                      string    `json:"name"`
	StopOrder                 int       `json:"stop_order"`
	Latitude                  *float64  `json:"latitude,omitempty"`
	Longitude                 *float64  `json:"longitude,omitempty"`
	EstimatedMinutesFromStart *int      `json:"estimated_minutes_from_start,omitempty"`
	IsActive                  bool      `json:"is_active"`
	CreatedAt                 time.Time `json:"created_at,omitempty"`
}

// Route represents a transport path library entry.
type Route struct {
	ID                       string      `json:"id"`
	FleetID                  string      `json:"fleet_id"`
	Name                     string      `json:"name"`
	RouteNumber              string      `json:"route_number"`
	Description              string      `json:"description,omitempty"`
	IsActive                 bool        `json:"is_active"`
	Stops                    []RouteStop `json:"stops"`
	TotalDistanceKm          *float64    `json:"total_distance_km,omitempty"`
	EstimatedDurationMinutes *int        `json:"estimated_duration_minutes,omitempty"`
	CreatedAt                time.Time   `json:"created_at"`
	UpdatedAt                time.Time   `json:"updated_at"`
}
