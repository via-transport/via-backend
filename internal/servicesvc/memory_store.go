package servicesvc

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is an in-memory implementation of Store for development and
// NATS-only deployments. It is safe for concurrent use but does not persist
// data across process restarts.
type MemoryStore struct {
	mu       sync.RWMutex
	services []Service
	schedules []ServiceRouteSchedule
	counters map[string]int64
}

// NewMemoryStore creates an empty in-memory service store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		counters: make(map[string]int64),
	}
}

var _ Store = (*MemoryStore)(nil)

// ListServices returns active services for a fleet, ordered by service number.
func (s *MemoryStore) ListServices(_ context.Context, fleetID string) ([]Service, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]Service, 0)
	for _, svc := range s.services {
		if svc.FleetID == fleetID && svc.IsActive {
			model := svc
			model.Readiness = s.readinessNoLock(svc.ID)
			out = append(out, model)
		}
	}
	return out, nil
}

// GetService returns a single active service by ID.
func (s *MemoryStore) GetService(_ context.Context, serviceID string) (*Service, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, svc := range s.services {
		if svc.ID == serviceID && svc.IsActive {
			model := svc
			model.Readiness = s.readinessNoLock(svc.ID)
			return &model, nil
		}
	}
	return nil, ErrServiceNotFound
}

// CreateService stores a new service.
func (s *MemoryStore) CreateService(_ context.Context, svc *Service) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	if svc.ID == "" {
		svc.ID = uuid.NewString()
	}
	svc.CreatedAt = now
	svc.UpdatedAt = now
	if svc.LifecycleStatus == "" {
		svc.LifecycleStatus = "draft"
	}
	svc.IsActive = true
	svc.Readiness = readinessFromSchedules(0)
	s.services = append(s.services, *svc)
	return nil
}

// UpdateService updates Service-owned fields.
func (s *MemoryStore) UpdateService(_ context.Context, serviceID string, req UpdateServiceRequest) (*Service, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.services {
		if s.services[i].ID == serviceID && s.services[i].IsActive {
			if req.Name != nil {
				s.services[i].Name = *req.Name
			}
			if req.Description != nil {
				s.services[i].Description = *req.Description
			}
			if req.CalendarID != nil {
				s.services[i].CalendarID = req.CalendarID
			}
			if req.SubscriptionApprovalMode != nil {
				s.services[i].SubscriptionApprovalMode = req.SubscriptionApprovalMode
			}
			if req.LifecycleStatus != nil {
				s.services[i].LifecycleStatus = *req.LifecycleStatus
			}
			s.services[i].UpdatedAt = time.Now().UTC()
			s.services[i].Readiness = s.readinessNoLock(serviceID)
			model := s.services[i]
			return &model, nil
		}
	}
	return nil, ErrServiceNotFound
}

// DeleteService soft-deletes a service.
func (s *MemoryStore) DeleteService(_ context.Context, serviceID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.services {
		if s.services[i].ID == serviceID {
			s.services[i].IsActive = false
			s.services[i].UpdatedAt = time.Now().UTC()
			return nil
		}
	}
	return ErrServiceNotFound
}

// NextServiceNumber returns the next fleet-scoped service number.
func (s *MemoryStore) NextServiceNumber(_ context.Context, fleetID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.counters[fleetID]++
	return formatServiceNumber(s.counters[fleetID]), nil
}

// ListServiceRouteSchedules returns schedules for a service.
func (s *MemoryStore) ListServiceRouteSchedules(_ context.Context, serviceID string) ([]ServiceRouteSchedule, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]ServiceRouteSchedule, 0)
	for _, sched := range s.schedules {
		if sched.ServiceID == serviceID {
			out = append(out, sched)
		}
	}
	return out, nil
}

// GetServiceRouteSchedule returns a schedule by ID.
func (s *MemoryStore) GetServiceRouteSchedule(_ context.Context, scheduleID string) (*ServiceRouteSchedule, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for i := range s.schedules {
		if s.schedules[i].ID == scheduleID {
			model := s.schedules[i]
			return &model, nil
		}
	}
	return nil, ErrRouteScheduleNotFound
}

// CreateServiceRouteSchedule creates a schedule association.
func (s *MemoryStore) CreateServiceRouteSchedule(_ context.Context, serviceID, fleetID string, req CreateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	found := false
	for _, svc := range s.services {
		if svc.ID == serviceID && svc.FleetID == fleetID && svc.IsActive {
			found = true
			break
		}
	}
	if !found {
		return nil, ErrServiceNotFound
	}

	now := time.Now().UTC()
	sched := ServiceRouteSchedule{
		ID:        uuid.NewString(),
		ServiceID: serviceID,
		RouteID:   req.RouteID,
		FleetID:   fleetID,
		Label:     strings.TrimSpace(req.Label),
		StartTime: req.StartTime,
		EndTime:   req.EndTime,
		IsActive:  true,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if len(req.ActiveDays) > 0 {
		sched.ActiveDays = req.ActiveDays
	} else {
		sched.ActiveDays = []int{1, 2, 3, 4, 5}
	}
	if req.EffectiveFrom != "" {
		sched.EffectiveFrom = req.EffectiveFrom
	} else {
		sched.EffectiveFrom = now.Format("2006-01-02")
	}
	if req.EffectiveUntil != nil && *req.EffectiveUntil != "" {
		sched.EffectiveUntil = req.EffectiveUntil
	}
	s.schedules = append(s.schedules, sched)

	// Refresh parent service readiness.
	for i := range s.services {
		if s.services[i].ID == serviceID {
			s.services[i].Readiness = s.readinessNoLock(serviceID)
		}
	}
	return &sched, nil
}

// UpdateServiceRouteSchedule updates an existing schedule.
func (s *MemoryStore) UpdateServiceRouteSchedule(_ context.Context, scheduleID string, req UpdateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.schedules {
		if s.schedules[i].ID != scheduleID {
			continue
		}
		if req.RouteID != nil {
			s.schedules[i].RouteID = *req.RouteID
		}
		if req.Label != nil {
			s.schedules[i].Label = strings.TrimSpace(*req.Label)
		}
		if req.StartTime != nil {
			s.schedules[i].StartTime = *req.StartTime
		}
		if req.EndTime != nil {
			if *req.EndTime == "" {
				s.schedules[i].EndTime = nil
			} else {
				s.schedules[i].EndTime = req.EndTime
			}
		}
		if req.ActiveDays != nil {
			s.schedules[i].ActiveDays = req.ActiveDays
		}
		if req.EffectiveFrom != nil {
			s.schedules[i].EffectiveFrom = *req.EffectiveFrom
		}
		if req.EffectiveUntil != nil {
			if *req.EffectiveUntil == "" {
				s.schedules[i].EffectiveUntil = nil
			} else {
				s.schedules[i].EffectiveUntil = req.EffectiveUntil
			}
		}
		if req.DisplayOrder != nil {
			s.schedules[i].DisplayOrder = *req.DisplayOrder
		}
		if req.IsActive != nil {
			s.schedules[i].IsActive = *req.IsActive
		}
		s.schedules[i].UpdatedAt = time.Now().UTC()
		for j := range s.services {
			if s.services[j].ID == s.schedules[i].ServiceID {
				s.services[j].Readiness = s.readinessNoLock(s.services[j].ID)
			}
		}
		model := s.schedules[i]
		return &model, nil
	}
	return nil, ErrRouteScheduleNotFound
}

// DeleteServiceRouteSchedule soft-deletes a schedule.
func (s *MemoryStore) DeleteServiceRouteSchedule(_ context.Context, scheduleID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.schedules {
		if s.schedules[i].ID == scheduleID {
			s.schedules[i].IsActive = false
			s.schedules[i].UpdatedAt = time.Now().UTC()
			for j := range s.services {
				if s.services[j].ID == s.schedules[i].ServiceID {
					s.services[j].Readiness = s.readinessNoLock(s.services[j].ID)
				}
			}
			return nil
		}
	}
	return ErrRouteScheduleNotFound
}

func (s *MemoryStore) readinessNoLock(serviceID string) Readiness {
	count := 0
	for _, sched := range s.schedules {
		if sched.ServiceID == serviceID && sched.IsActive {
			count++
		}
	}
	return readinessFromSchedules(count)
}

// unused helpers kept to satisfy linters and future consumers.
var _ = fmt.Sprintf
