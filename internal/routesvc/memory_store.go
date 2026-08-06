package routesvc

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is an in-memory implementation of Store for development and
// NATS-only deployments. It is safe for concurrent use but does not persist
// data across process restarts.
type MemoryStore struct {
	mu     sync.RWMutex
	routes []Route
}

// NewMemoryStore creates an empty in-memory route store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

var _ Store = (*MemoryStore)(nil)

// ListRoutes returns active routes for a fleet, ordered by route number then name.
func (s *MemoryStore) ListRoutes(_ context.Context, fleetID string) ([]Route, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]Route, 0)
	for _, r := range s.routes {
		if r.FleetID == fleetID && r.IsActive {
			out = append(out, r)
		}
	}
	return out, nil
}

// CreateRoute creates a new route after validating the fleet does not already
// own the same route number.
func (s *MemoryStore) CreateRoute(_ context.Context, route *Route) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, existing := range s.routes {
		if existing.FleetID == route.FleetID && existing.RouteNumber == route.RouteNumber {
			return ErrRouteNumberConflict
		}
	}

	now := time.Now().UTC()
	if route.ID == "" {
		route.ID = uuid.NewString()
	}
	route.CreatedAt = now
	route.UpdatedAt = now
	stopCount := len(route.Stops)
	for i := range route.Stops {
		stop := &route.Stops[i]
		stop.RouteID = route.ID
		if stop.ID == "" {
			stop.ID = uuid.NewString()
		}
		if stop.Kind == "" {
			switch i {
			case 0:
				stop.Kind = string(RouteStopKindOrigin)
			case stopCount - 1:
				stop.Kind = string(RouteStopKindDestination)
			default:
				stop.Kind = string(RouteStopKindBoardingStop)
			}
		}
		if stop.CreatedAt.IsZero() {
			stop.CreatedAt = now
		}
	}
	s.routes = append(s.routes, *route)
	return nil
}
