package calendarssvc

import (
	"context"
	"sync"
	"time"
)

// MemoryStore is an in-memory implementation of Store for development and
// NATS-only deployments. It is safe for concurrent use but does not persist
// data across process restarts.
type MemoryStore struct {
	mu         sync.RWMutex
	calendars  []Calendar
	calDays    []CalendarDay
	seededOnce bool
}

// NewMemoryStore creates an empty in-memory calendar store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

var _ Store = (*MemoryStore)(nil)

// ListCalendars returns calendars for a fleet plus system-wide defaults.
func (s *MemoryStore) ListCalendars(_ context.Context, fleetID string) ([]Calendar, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]Calendar, 0)
	seen := make(map[string]bool)
	for _, cal := range s.calendars {
		key := cal.ID
		if seen[key] {
			continue
		}
		if cal.IsSystem || cal.IsDefault || (cal.FleetID != nil && *cal.FleetID == fleetID) {
			out = append(out, cal)
			seen[key] = true
		}
	}
	return out, nil
}

// CreateCalendar inserts a new calendar.
func (s *MemoryStore) CreateCalendar(_ context.Context, cal *Calendar) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	cal.CreatedAt = now
	cal.UpdatedAt = now
	s.calendars = append(s.calendars, *cal)
	return nil
}

// ListCalendarDays returns special days for a calendar within an optional date range.
func (s *MemoryStore) ListCalendarDays(_ context.Context, calendarID string, from, to string) ([]CalendarDay, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]CalendarDay, 0)
	for _, day := range s.calDays {
		if day.CalendarID != calendarID {
			continue
		}
		if from != "" && day.Date < from {
			continue
		}
		if to != "" && day.Date > to {
			continue
		}
		out = append(out, day)
	}
	return out, nil
}

// CreateCalendarDay adds a special day override.
func (s *MemoryStore) CreateCalendarDay(_ context.Context, day *CalendarDay) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	day.CreatedAt = time.Now().UTC()
	s.calDays = append(s.calDays, *day)
	return nil
}
