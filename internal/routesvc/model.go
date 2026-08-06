// Package routesvc manages route paths and stops.
package routesvc

import "time"

// RouteStopKind describes the role of a point on a route path.
type RouteStopKind string

const (
	RouteStopKindOrigin          RouteStopKind = "origin"
	RouteStopKindBoardingStop    RouteStopKind = "boarding_stop"
	RouteStopKindRallyPoint      RouteStopKind = "rally_point"
	RouteStopKindJunction        RouteStopKind = "junction"
	RouteStopKindDropoffStop     RouteStopKind = "dropoff_stop"
	RouteStopKindDestination     RouteStopKind = "destination"
	RouteStopKindParkingOrStaging RouteStopKind = "parking_or_staging"
)

// RouteStop is an ordered location on a route path.
type RouteStop struct {
	ID                        string      `json:"id,omitempty"`
	RouteID                   string      `json:"route_id,omitempty"`
	Name                      string      `json:"name"`
	StopOrder                 int         `json:"stop_order"`
	Kind                      string      `json:"kind,omitempty"`
	AllowsBoarding            bool        `json:"allows_boarding"`
	AllowsAlighting           bool        `json:"allows_alighting"`
	Latitude                  *float64    `json:"latitude,omitempty"`
	Longitude                 *float64    `json:"longitude,omitempty"`
	EstimatedMinutesFromStart *int        `json:"estimated_minutes_from_start,omitempty"`
	IsActive                  bool        `json:"is_active"`
	CreatedAt                 time.Time   `json:"created_at,omitempty"`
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
