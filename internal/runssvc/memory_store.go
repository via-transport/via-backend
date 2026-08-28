package runssvc

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryStore is an in-memory implementation of Store for development and
// NATS-only deployments. It is safe for concurrent use but does not persist
// data across process restarts.
type MemoryStore struct {
	mu   sync.RWMutex
	runs []ServiceRun
}

// NewMemoryStore creates an empty in-memory service run store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

var _ Store = (*MemoryStore)(nil)

// ListRunsForDate returns service runs for a fleet on a specific date.
func (s *MemoryStore) ListRunsForDate(_ context.Context, fleetID string, runDate string) ([]ServiceRun, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]ServiceRun, 0)
	for _, run := range s.runs {
		if run.FleetID == fleetID && run.RunDate == runDate {
			out = append(out, run)
		}
	}
	return out, nil
}

// GetRunByID returns a single service run by ID.
func (s *MemoryStore) GetRunByID(_ context.Context, runID string) (*ServiceRun, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for i := range s.runs {
		if s.runs[i].ID == runID {
			return &s.runs[i], nil
		}
	}
	return nil, fmt.Errorf("run not found")
}

// UpsertRun creates or updates a service run.
func (s *MemoryStore) UpsertRun(_ context.Context, run *ServiceRun) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UTC()
	for i := range s.runs {
		if s.runs[i].ID == run.ID {
			run.CreatedAt = s.runs[i].CreatedAt
			run.UpdatedAt = now
			s.runs[i] = *run
			return nil
		}
	}
	if run.ID == "" {
		run.ID = uuid.NewString()
	}
	if run.CreatedAt.IsZero() {
		run.CreatedAt = now
	}
	run.UpdatedAt = now
	s.runs = append(s.runs, *run)
	return nil
}

// UpdateRunStatus updates only the status and note of a run.
func (s *MemoryStore) UpdateRunStatus(_ context.Context, runID, status, reason, note string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.runs {
		if s.runs[i].ID == runID {
			s.runs[i].Status = status
			if reason != "" {
				s.runs[i].CancellationReason = &reason
			}
			if note != "" {
				s.runs[i].OverrideNote = &note
			}
			s.runs[i].UpdatedAt = time.Now().UTC()
			return nil
		}
	}
	return fmt.Errorf("run not found")
}

// GenerateRunsForDate is a no-op for the memory store. In a production store
// this would generate runs from active services; here runs are created on
// demand via UpsertRun/ListRunsForDate or left empty so the UI still loads.
func (s *MemoryStore) GenerateRunsForDate(_ context.Context, _ string, _ string) error {
	return nil
}
