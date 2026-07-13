// Package crewsvc manages crew members and service/run crew assignments.
package crewsvc

import "time"

// CrewMember is a driver profile that can be assigned to services or runs.
type CrewMember struct {
	ID        string `json:"id"`
	FleetID   string `json:"fleet_id"`
	FullName  string `json:"full_name"`
	Email     string `json:"email"`
	Phone     string `json:"phone,omitempty"`
	Role      string `json:"role"`
	IsActive  bool   `json:"is_active"`
	CreatedAt time.Time `json:"created_at"`
}

// ServiceDefaultCrew links a crew member to a service as default crew.
type ServiceDefaultCrew struct {
	ID             string    `json:"id"`
	ServiceID      string    `json:"service_id"`
	CrewMemberID   string    `json:"crew_member_id"`
	Role           string    `json:"role"`
	Priority       int       `json:"priority"`
	IsActive       bool      `json:"is_active"`
	CreatedAt      time.Time `json:"created_at"`
	CrewMemberName string    `json:"crew_member_name,omitempty"`
}

// RunCrewAssignment links a crew member and vehicle to a service run.
type RunCrewAssignment struct {
	ID             string    `json:"id"`
	ServiceRunID   string    `json:"service_run_id"`
	CrewMemberID   string    `json:"crew_member_id"`
	VehicleID      string    `json:"vehicle_id"`
	Role           string    `json:"role"`
	IsPrimary      bool      `json:"is_primary"`
	AssignedAt     time.Time `json:"assigned_at"`
	CrewMemberName string    `json:"crew_member_name,omitempty"`
	VehicleLabel   string    `json:"vehicle_label,omitempty"`
}
