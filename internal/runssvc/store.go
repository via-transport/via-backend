package runssvc

import "context"

// Store is the persistence boundary used by the service run HTTP handlers.
type Store interface {
	ListRunsForDate(ctx context.Context, fleetID string, runDate string) ([]ServiceRun, error)
	GetRunByID(ctx context.Context, runID string) (*ServiceRun, error)
	UpsertRun(ctx context.Context, run *ServiceRun) error
	UpdateRunStatus(ctx context.Context, runID, status, reason, note string) error
	GenerateRunsForDate(ctx context.Context, fleetID string, runDate string) error
}
