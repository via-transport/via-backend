package servicesvc

import "errors"

var (
	// ErrServiceNotFound means the requested service does not exist or is not
	// accessible in the authenticated fleet.
	ErrServiceNotFound = errors.New("service not found")

	// ErrRouteScheduleNotFound means the requested schedule does not exist or
	// is not accessible in the authenticated fleet.
	ErrRouteScheduleNotFound = errors.New("route schedule not found")

	// ErrRouteNotFound means the referenced route does not exist or is not owned
	// by the authenticated fleet.
	ErrRouteNotFound = errors.New("route not found")

	// ErrServiceNumberConflict means the generated fleet service number already
	// exists. The fleet counter is the source of truth.
	ErrServiceNumberConflict = errors.New("service number conflict")

	// ErrRouteScheduleConflict means the requested schedule shape (same service,
	// route, time, days, and effective range) is already active.
	ErrRouteScheduleConflict = errors.New("route schedule conflict")

	// ErrServiceStoreUnavailable means PostgreSQL could not complete the service
	// operation. Handlers expose this as a safe retryable service failure.
	ErrServiceStoreUnavailable = errors.New("service store unavailable")
)
