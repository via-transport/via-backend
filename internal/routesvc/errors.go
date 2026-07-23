package routesvc

import "errors"

var (
	// ErrRouteNumberConflict means the fleet already owns the requested route
	// number. The database uniqueness constraint remains the source of truth.
	ErrRouteNumberConflict = errors.New("route number already exists")

	// ErrRouteStoreUnavailable means PostgreSQL could not complete the route
	// operation. Handlers expose this as a safe retryable service failure.
	ErrRouteStoreUnavailable = errors.New("route store unavailable")
)
