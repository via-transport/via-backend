package servicesvc

import "time"

// ReadinessReason describes one actionable issue for a Service or Run.
type ReadinessReason struct {
	Code   string `json:"code"`
	Label  string `json:"label"`
	Action string `json:"action"`
}

// Readiness holds the computed health of a Service separate from lifecycle.
type Readiness struct {
	State   string            `json:"state"`
	Reasons []ReadinessReason `json:"reasons"`
}

// Service represents a passenger-facing business offering owned by a fleet.
// It is deliberately decoupled from routes, schedules, vehicles, and crew.
type Service struct {
	ID                       string    `json:"id"`
	FleetID                  string    `json:"fleet_id"`
	Name                     string    `json:"name"`
	ServiceNumber            string    `json:"service_number"`
	Description              string    `json:"description"`
	CalendarID               *string   `json:"calendar_id,omitempty"`
	SubscriptionApprovalMode *string   `json:"subscription_approval_mode,omitempty"`
	LifecycleStatus          string    `json:"lifecycle_status"`
	Readiness                Readiness `json:"readiness"`
	CreatedAt                time.Time `json:"created_at"`
	UpdatedAt                time.Time `json:"updated_at"`

	// Legacy fields retained for dual-read compatibility during rollout.
	RouteID          *string `json:"route_id,omitempty"`
	StartTime        *string `json:"start_time,omitempty"`
	EndTime          *string `json:"end_time,omitempty"`
	ActiveDays       []int   `json:"active_days,omitempty"`
	EffectiveFrom    *string `json:"effective_from,omitempty"`
	EffectiveUntil   *string `json:"effective_until,omitempty"`
	DefaultVehicleID *string `json:"default_vehicle_id,omitempty"`
	IsActive         bool    `json:"is_active"`
}

// ServiceRouteSchedule is the join entity between a Service and a Route,
// carrying the schedule for that specific association.
type ServiceRouteSchedule struct {
	ID             string     `json:"id"`
	ServiceID      string     `json:"service_id"`
	RouteID        string     `json:"route_id"`
	FleetID        string     `json:"fleet_id"`
	Label          string     `json:"label"`
	StartTime      string     `json:"start_time"`
	EndTime        *string    `json:"end_time,omitempty"`
	ActiveDays     []int      `json:"active_days"`
	EffectiveFrom  string     `json:"effective_from"`
	EffectiveUntil *string    `json:"effective_until,omitempty"`
	DisplayOrder   int        `json:"display_order"`
	IsActive       bool       `json:"is_active"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// CreateServiceRequest is the canonical payload for creating a Service.
type CreateServiceRequest struct {
	Name                     string  `json:"name"`
	Description              string  `json:"description"`
	CalendarID               *string `json:"calendar_id,omitempty"`
	SubscriptionApprovalMode *string `json:"subscription_approval_mode,omitempty"`
}

// UpdateServiceRequest is the canonical payload for updating Service-owned fields.
type UpdateServiceRequest struct {
	Name                     *string `json:"name,omitempty"`
	Description              *string `json:"description,omitempty"`
	CalendarID               *string `json:"calendar_id,omitempty"`
	SubscriptionApprovalMode *string `json:"subscription_approval_mode,omitempty"`
	LifecycleStatus          *string `json:"lifecycle_status,omitempty"`
}

// CreateServiceRouteScheduleRequest creates a schedule association.
type CreateServiceRouteScheduleRequest struct {
	RouteID        string  `json:"route_id"`
	Label          string  `json:"label"`
	StartTime      string  `json:"start_time"`
	EndTime        *string `json:"end_time,omitempty"`
	ActiveDays     []int   `json:"active_days"`
	EffectiveFrom  string  `json:"effective_from"`
	EffectiveUntil *string `json:"effective_until,omitempty"`
}

// UpdateServiceRouteScheduleRequest updates an existing schedule association.
type UpdateServiceRouteScheduleRequest struct {
	RouteID        *string `json:"route_id,omitempty"`
	Label          *string `json:"label,omitempty"`
	StartTime      *string `json:"start_time,omitempty"`
	EndTime        *string `json:"end_time,omitempty"`
	ActiveDays     []int   `json:"active_days,omitempty"`
	EffectiveFrom  *string `json:"effective_from,omitempty"`
	EffectiveUntil *string `json:"effective_until,omitempty"`
	DisplayOrder   *int    `json:"display_order,omitempty"`
	IsActive       *bool   `json:"is_active,omitempty"`
}
