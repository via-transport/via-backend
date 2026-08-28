// Package calendarssvc manages fleet calendars and special calendar days.
package calendarssvc

import "time"

// Calendar represents a named collection of special days for a fleet.
type Calendar struct {
	ID           string    `json:"id"`
	FleetID      *string   `json:"fleet_id,omitempty"`
	Name         string    `json:"name"`
	CountryCode  *string   `json:"country_code,omitempty"`
	IsDefault    bool      `json:"is_default"`
	IsSystem     bool      `json:"is_system"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

// CalendarDay represents an override for a specific date within a calendar.
type CalendarDay struct {
	ID         string    `json:"id"`
	CalendarID string    `json:"calendar_id"`
	Date       string    `json:"date"`
	DayType    string    `json:"day_type"`
	Label      string    `json:"label"`
	CreatedAt  time.Time `json:"created_at"`
}
