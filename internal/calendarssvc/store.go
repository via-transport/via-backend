package calendarssvc

import "context"

// Store is the persistence boundary used by the calendar HTTP handlers.
type Store interface {
	ListCalendars(ctx context.Context, fleetID string) ([]Calendar, error)
	CreateCalendar(ctx context.Context, cal *Calendar) error
	ListCalendarDays(ctx context.Context, calendarID string, from, to string) ([]CalendarDay, error)
	CreateCalendarDay(ctx context.Context, day *CalendarDay) error
}
