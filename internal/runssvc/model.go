package runssvc

import "time"

// ServiceRun represents a generated daily instance of a service.
type ServiceRun struct {
	ID                      string     `json:"id"`
	ServiceID               string     `json:"service_id"`
	FleetID                 string     `json:"fleet_id"`
	RouteID                 string     `json:"route_id"`
	ServiceRouteScheduleID  string     `json:"service_route_schedule_id"`
	RunDate                 string     `json:"run_date"`
	ScheduledStart          *time.Time `json:"scheduled_start,omitempty"`
	ScheduledEnd            *time.Time `json:"scheduled_end,omitempty"`
	Status                  string     `json:"status"`
	CancellationReason      *string    `json:"cancellation_reason,omitempty"`
	OverrideNote            *string    `json:"override_note,omitempty"`
	RouteName               string     `json:"route_name,omitempty"`
	ServiceName             string     `json:"service_name,omitempty"`
	ScheduleLabel           string     `json:"schedule_label,omitempty"`
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
}
