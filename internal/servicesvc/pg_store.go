package servicesvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements Store using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a service store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

var _ Store = (*PGStore)(nil)

// ListServices returns active services for a fleet, ordered by service number.
func (s *PGStore) ListServices(ctx context.Context, fleetID string) ([]Service, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, fleet_id, name, service_number, description, calendar_id, subscription_approval_mode,
		       lifecycle_status, readiness_state, readiness_reasons, is_active,
		       route_id, to_char(start_time, 'HH24:MI:SS') as start_time,
		       to_char(end_time, 'HH24:MI:SS') as end_time,
		       active_days,
		       to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		       to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		       default_vehicle_id,
		       created_at, updated_at
		FROM services
		WHERE fleet_id = $1 AND is_active = true
		ORDER BY service_number, name
	`, fleetID)
	if err != nil {
		return nil, serviceStoreUnavailable("query services", err)
	}
	defer rows.Close()

	services := make([]Service, 0)
	for rows.Next() {
		var svc serviceRow
		if err := scanService(rows, &svc); err != nil {
			return nil, serviceStoreUnavailable("scan service", err)
		}
		services = append(services, svc.toModel())
	}
	if err := rows.Err(); err != nil {
		return nil, serviceStoreUnavailable("iterate services", err)
	}
	if len(services) == 0 {
		return services, nil
	}

	activeCounts, err := s.activeScheduleCounts(ctx, fleetID)
	if err != nil {
		return nil, err
	}
	for i := range services {
		services[i].Readiness = readinessFromSchedules(activeCounts[services[i].ID])
	}
	return services, nil
}

// GetService returns a single active service by ID.
func (s *PGStore) GetService(ctx context.Context, serviceID string) (*Service, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT id, fleet_id, name, service_number, description, calendar_id, subscription_approval_mode,
		       lifecycle_status, readiness_state, readiness_reasons, is_active,
		       route_id, to_char(start_time, 'HH24:MI:SS') as start_time,
		       to_char(end_time, 'HH24:MI:SS') as end_time,
		       active_days,
		       to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		       to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		       default_vehicle_id,
		       created_at, updated_at
		FROM services
		WHERE id = $1 AND is_active = true
	`, serviceID)

	var svc serviceRow
	if err := scanService(row, &svc); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrServiceNotFound
		}
		return nil, serviceStoreUnavailable("scan service", err)
	}

	model := svc.toModel()
	activeCount, err := s.activeScheduleCount(ctx, serviceID)
	if err != nil {
		return nil, err
	}
	model.Readiness = readinessFromSchedules(activeCount)
	return &model, nil
}

// CreateService inserts a new service. It generates an ID if missing, assigns
// lifecycle "draft", and computes initial readiness from the schedules table.
func (s *PGStore) CreateService(ctx context.Context, svc *Service) error {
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

	readiness := readinessFromSchedules(0)
	svc.Readiness = readiness

	_, err := s.pool.Exec(ctx, `
		INSERT INTO services (id, fleet_id, name, service_number, description, calendar_id, subscription_approval_mode,
		                    lifecycle_status, readiness_state, readiness_reasons,
		                    is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`, svc.ID, svc.FleetID, svc.Name, svc.ServiceNumber, svc.Description,
		svc.CalendarID, svc.SubscriptionApprovalMode, svc.LifecycleStatus,
		readiness.State, readinessReasonsToJSON(readiness.Reasons),
		svc.IsActive, svc.CreatedAt, svc.UpdatedAt)
	if err != nil {
		return serviceStoreUnavailable("insert service", err)
	}
	return nil
}

// UpdateService updates Service-owned fields and returns the updated service.
func (s *PGStore) UpdateService(ctx context.Context, serviceID string, req UpdateServiceRequest) (*Service, error) {
	now := time.Now().UTC()
	setParts := []string{}
	args := []interface{}{serviceID}
	argCount := 1

	addSet := func(field string, value interface{}) {
		argCount++
		setParts = append(setParts, fmt.Sprintf("%s = $%d", field, argCount))
		args = append(args, value)
	}

	if req.Name != nil {
		addSet("name", *req.Name)
	}
	if req.Description != nil {
		addSet("description", *req.Description)
	}
	if req.CalendarID != nil {
		addSet("calendar_id", *req.CalendarID)
	}
	if req.SubscriptionApprovalMode != nil {
		addSet("subscription_approval_mode", *req.SubscriptionApprovalMode)
	}
	if req.LifecycleStatus != nil {
		addSet("lifecycle_status", *req.LifecycleStatus)
	}
	if len(setParts) == 0 {
		return s.GetService(ctx, serviceID)
	}

	addSet("updated_at", now)
	query := fmt.Sprintf(`
		UPDATE services
		SET %s
		WHERE id = $1 AND is_active = true
		RETURNING id, fleet_id, name, service_number, description, calendar_id, subscription_approval_mode,
		          lifecycle_status, readiness_state, readiness_reasons, is_active,
		          route_id, to_char(start_time, 'HH24:MI:SS') as start_time,
		          to_char(end_time, 'HH24:MI:SS') as end_time,
		          active_days,
		          to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		          to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		          default_vehicle_id,
		          created_at, updated_at
	`, strings.Join(setParts, ", "))

	var svc serviceRow
	if err := scanService(s.pool.QueryRow(ctx, query, args...), &svc); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrServiceNotFound
		}
		return nil, serviceStoreUnavailable("update service", err)
	}

	model := svc.toModel()
	activeCount, err := s.activeScheduleCount(ctx, serviceID)
	if err != nil {
		return nil, err
	}
	model.Readiness = readinessFromSchedules(activeCount)
	_ = s.persistReadiness(ctx, serviceID, model.Readiness)
	return &model, nil
}

// DeleteService soft-deletes a service and its schedules by fleet scope.
func (s *PGStore) DeleteService(ctx context.Context, serviceID string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE services
		SET is_active = false, updated_at = now()
		WHERE id = $1 AND is_active = true
	`, serviceID)
	if err != nil {
		return serviceStoreUnavailable("delete service", err)
	}
	return nil
}

// NextServiceNumber atomically increments the fleet counter and returns the
// next formatted service number such as SVC-000042.
func (s *PGStore) NextServiceNumber(ctx context.Context, fleetID string) (string, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO fleet_service_number_counters (fleet_id, next_number, updated_at)
		VALUES ($1, 1, now())
		ON CONFLICT (fleet_id) DO UPDATE SET
		    next_number = fleet_service_number_counters.next_number + 1,
		    updated_at = now()
		RETURNING next_number
	`, fleetID).Scan(&n)
	if err != nil {
		return "", serviceStoreUnavailable("next service number", err)
	}
	return formatServiceNumber(n), nil
}

// ListServiceRouteSchedules returns schedules for a service, ordered for display.
func (s *PGStore) ListServiceRouteSchedules(ctx context.Context, serviceID string) ([]ServiceRouteSchedule, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, service_id, route_id, fleet_id, label,
		       to_char(start_time, 'HH24:MI:SS') as start_time,
		       to_char(end_time, 'HH24:MI:SS') as end_time,
		       active_days, to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		       to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		       display_order, is_active, created_at, updated_at
		FROM service_route_schedules
		WHERE service_id = $1
		ORDER BY display_order, start_time, id
	`, serviceID)
	if err != nil {
		return nil, serviceStoreUnavailable("query route schedules", err)
	}
	defer rows.Close()

	schedules := make([]ServiceRouteSchedule, 0)
	for rows.Next() {
		var sched scheduleRow
		if err := scanSchedule(rows, &sched); err != nil {
			return nil, serviceStoreUnavailable("scan route schedule", err)
		}
		schedules = append(schedules, sched.toModel())
	}
	if err := rows.Err(); err != nil {
		return nil, serviceStoreUnavailable("iterate route schedules", err)
	}
	return schedules, nil
}

// GetServiceRouteSchedule returns a single schedule by ID, enforcing fleet scope.
func (s *PGStore) GetServiceRouteSchedule(ctx context.Context, scheduleID string) (*ServiceRouteSchedule, error) {
	row := s.pool.QueryRow(ctx, `
		SELECT id, service_id, route_id, fleet_id, label,
		       to_char(start_time, 'HH24:MI:SS') as start_time,
		       to_char(end_time, 'HH24:MI:SS') as end_time,
		       active_days, to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		       to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		       display_order, is_active, created_at, updated_at
		FROM service_route_schedules
		WHERE id = $1
	`, scheduleID)

	var sched scheduleRow
	if err := scanSchedule(row, &sched); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRouteScheduleNotFound
		}
		return nil, serviceStoreUnavailable("scan route schedule", err)
	}
	model := sched.toModel()
	return &model, nil
}

// CreateServiceRouteSchedule creates the join entity between a Service and a Route.
// It verifies that both Service and Route belong to the requested fleet.
func (s *PGStore) CreateServiceRouteSchedule(ctx context.Context, serviceID, fleetID string, req CreateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error) {
	if err := s.requireServiceOwned(ctx, serviceID, fleetID); err != nil {
		return nil, err
	}
	if err := s.requireRouteOwned(ctx, req.RouteID, fleetID); err != nil {
		return nil, err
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

	var endTime interface{}
	if sched.EndTime != nil && *sched.EndTime != "" {
		endTime = *sched.EndTime
	}
	var effectiveUntil interface{}
	if sched.EffectiveUntil != nil && *sched.EffectiveUntil != "" {
		effectiveUntil = *sched.EffectiveUntil
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO service_route_schedules (id, service_id, route_id, fleet_id, label, start_time, end_time,
		                                     active_days, effective_from, effective_until,
		                                     display_order, is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6::time, $7::time, $8, $9::date, $10::date, $11, $12, $13, $14)
	`, sched.ID, sched.ServiceID, sched.RouteID, sched.FleetID, sched.Label, sched.StartTime, endTime,
		pgtype.Array[int32]{Elements: intSliceToInt32(sched.ActiveDays), Dims: []pgtype.ArrayDimension{{Length: int32(len(sched.ActiveDays)), LowerBound: 1}}},
		sched.EffectiveFrom, effectiveUntil, sched.DisplayOrder, sched.IsActive, sched.CreatedAt, sched.UpdatedAt)
	if err != nil {
		return nil, classifyScheduleError("insert route schedule", err)
	}

	_ = s.refreshServiceReadiness(ctx, serviceID)
	return &sched, nil
}

// UpdateServiceRouteSchedule updates an existing schedule. Nil request fields
// leave the existing value unchanged.
func (s *PGStore) UpdateServiceRouteSchedule(ctx context.Context, scheduleID string, req UpdateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error) {
	existing, err := s.GetServiceRouteSchedule(ctx, scheduleID)
	if err != nil {
		return nil, err
	}

	setParts := []string{}
	args := []interface{}{scheduleID}
	argCount := 1

	addSet := func(field string, value interface{}) {
		argCount++
		setParts = append(setParts, fmt.Sprintf("%s = $%d", field, argCount))
		args = append(args, value)
	}

	if req.RouteID != nil {
		if err := s.requireRouteOwned(ctx, *req.RouteID, existing.FleetID); err != nil {
			return nil, err
		}
		addSet("route_id", *req.RouteID)
	}
	if req.Label != nil {
		addSet("label", strings.TrimSpace(*req.Label))
	}
	if req.StartTime != nil {
		addSet("start_time", *req.StartTime)
	}
	if req.EndTime != nil {
		if *req.EndTime == "" {
			addSet("end_time", nil)
		} else {
			addSet("end_time", *req.EndTime)
		}
	}
	if req.ActiveDays != nil {
		addSet("active_days", pgtype.Array[int32]{
			Elements: intSliceToInt32(req.ActiveDays),
			Dims:     []pgtype.ArrayDimension{{Length: int32(len(req.ActiveDays)), LowerBound: 1}},
		})
	}
	if req.EffectiveFrom != nil {
		addSet("effective_from", *req.EffectiveFrom)
	}
	if req.EffectiveUntil != nil {
		if *req.EffectiveUntil == "" {
			addSet("effective_until", nil)
		} else {
			addSet("effective_until", *req.EffectiveUntil)
		}
	}
	if req.DisplayOrder != nil {
		addSet("display_order", *req.DisplayOrder)
	}
	if req.IsActive != nil {
		addSet("is_active", *req.IsActive)
	}
	if len(setParts) == 0 {
		return s.GetServiceRouteSchedule(ctx, scheduleID)
	}

	addSet("updated_at", time.Now().UTC())
	query := fmt.Sprintf(`
		UPDATE service_route_schedules
		SET %s
		WHERE id = $1
		RETURNING id, service_id, route_id, fleet_id, label,
		          to_char(start_time, 'HH24:MI:SS') as start_time,
		          to_char(end_time, 'HH24:MI:SS') as end_time,
		          active_days, to_char(effective_from, 'YYYY-MM-DD') as effective_from,
		          to_char(effective_until, 'YYYY-MM-DD') as effective_until,
		          display_order, is_active, created_at, updated_at
	`, strings.Join(setParts, ", "))

	var sched scheduleRow
	if err := scanSchedule(s.pool.QueryRow(ctx, query, args...), &sched); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRouteScheduleNotFound
		}
		return nil, classifyScheduleError("update route schedule", err)
	}

	model := sched.toModel()
	_ = s.refreshServiceReadiness(ctx, model.ServiceID)
	return &model, nil
}

// DeleteServiceRouteSchedule soft-deletes a schedule by ID.
func (s *PGStore) DeleteServiceRouteSchedule(ctx context.Context, scheduleID string) error {
	var serviceID string
	if err := s.pool.QueryRow(ctx, `SELECT service_id FROM service_route_schedules WHERE id = $1`, scheduleID).Scan(&serviceID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRouteScheduleNotFound
		}
		return serviceStoreUnavailable("lookup schedule for delete", err)
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE service_route_schedules
		SET is_active = false, updated_at = now()
		WHERE id = $1
	`, scheduleID)
	if err != nil {
		return serviceStoreUnavailable("delete route schedule", err)
	}
	_ = s.refreshServiceReadiness(ctx, serviceID)
	return nil
}

// -----------------------------------------------------------------------------
// Internal helpers
// -----------------------------------------------------------------------------

type serviceRow struct {
	ID                       string
	FleetID                  string
	Name                     string
	ServiceNumber            string
	Description              string
	CalendarID               *string
	SubscriptionApprovalMode *string
	LifecycleStatus          string
	ReadinessState           string
	ReadinessReasons         []byte
	IsActive                 bool
	RouteID                  *string
	StartTime                *string
	EndTime                  *string
	ActiveDays               []int32
	EffectiveFrom            *string
	EffectiveUntil           *string
	DefaultVehicleID         *string
	CreatedAt                time.Time
	UpdatedAt                time.Time
}

func scanService(scanner interface {
	Scan(dest ...interface{}) error
}, r *serviceRow) error {
	return scanner.Scan(
		&r.ID,
		&r.FleetID,
		&r.Name,
		&r.ServiceNumber,
		&r.Description,
		&r.CalendarID,
		&r.SubscriptionApprovalMode,
		&r.LifecycleStatus,
		&r.ReadinessState,
		&r.ReadinessReasons,
		&r.IsActive,
		&r.RouteID,
		&r.StartTime,
		&r.EndTime,
		&r.ActiveDays,
		&r.EffectiveFrom,
		&r.EffectiveUntil,
		&r.DefaultVehicleID,
		&r.CreatedAt,
		&r.UpdatedAt,
	)
}

func (r serviceRow) toModel() Service {
	readiness := Readiness{State: r.ReadinessState, Reasons: []ReadinessReason{}}
	if len(r.ReadinessReasons) > 0 {
		_ = json.Unmarshal(r.ReadinessReasons, &readiness.Reasons)
	}
	return Service{
		ID:                       r.ID,
		FleetID:                  r.FleetID,
		Name:                     r.Name,
		ServiceNumber:            r.ServiceNumber,
		Description:              r.Description,
		CalendarID:               r.CalendarID,
		SubscriptionApprovalMode: r.SubscriptionApprovalMode,
		LifecycleStatus:          r.LifecycleStatus,
		Readiness:                readiness,
		CreatedAt:                r.CreatedAt,
		UpdatedAt:                r.UpdatedAt,
		RouteID:                  r.RouteID,
		StartTime:                r.StartTime,
		EndTime:                  r.EndTime,
		ActiveDays:               int32SliceToInt(r.ActiveDays),
		EffectiveFrom:            r.EffectiveFrom,
		EffectiveUntil:           r.EffectiveUntil,
		DefaultVehicleID:         r.DefaultVehicleID,
		IsActive:                 r.IsActive,
	}
}

type scheduleRow struct {
	ID             string
	ServiceID      string
	RouteID        string
	FleetID        string
	Label          string
	StartTime      string
	EndTime        *string
	ActiveDays     []int32
	EffectiveFrom  string
	EffectiveUntil *string
	DisplayOrder   int
	IsActive       bool
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func scanSchedule(scanner interface {
	Scan(dest ...interface{}) error
}, r *scheduleRow) error {
	return scanner.Scan(
		&r.ID,
		&r.ServiceID,
		&r.RouteID,
		&r.FleetID,
		&r.Label,
		&r.StartTime,
		&r.EndTime,
		&r.ActiveDays,
		&r.EffectiveFrom,
		&r.EffectiveUntil,
		&r.DisplayOrder,
		&r.IsActive,
		&r.CreatedAt,
		&r.UpdatedAt,
	)
}

func (r scheduleRow) toModel() ServiceRouteSchedule {
	return ServiceRouteSchedule{
		ID:             r.ID,
		ServiceID:      r.ServiceID,
		RouteID:        r.RouteID,
		FleetID:        r.FleetID,
		Label:          r.Label,
		StartTime:      r.StartTime,
		EndTime:        r.EndTime,
		ActiveDays:     int32SliceToInt(r.ActiveDays),
		EffectiveFrom:  r.EffectiveFrom,
		EffectiveUntil: r.EffectiveUntil,
		DisplayOrder:   r.DisplayOrder,
		IsActive:       r.IsActive,
		CreatedAt:      r.CreatedAt,
		UpdatedAt:      r.UpdatedAt,
	}
}

func (s *PGStore) activeScheduleCounts(ctx context.Context, fleetID string) (map[string]int, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT service_id, count(*)::int
		FROM service_route_schedules
		WHERE fleet_id = $1 AND is_active = true
		GROUP BY service_id
	`, fleetID)
	if err != nil {
		return nil, serviceStoreUnavailable("count active schedules", err)
	}
	defer rows.Close()

	counts := make(map[string]int)
	for rows.Next() {
		var serviceID string
		var count int
		if err := rows.Scan(&serviceID, &count); err != nil {
			return nil, serviceStoreUnavailable("scan schedule count", err)
		}
		counts[serviceID] = count
	}
	if err := rows.Err(); err != nil {
		return nil, serviceStoreUnavailable("iterate schedule counts", err)
	}
	return counts, nil
}

func (s *PGStore) activeScheduleCount(ctx context.Context, serviceID string) (int, error) {
	var count int
	if err := s.pool.QueryRow(ctx, `
		SELECT count(*)::int
		FROM service_route_schedules
		WHERE service_id = $1 AND is_active = true
	`, serviceID).Scan(&count); err != nil {
		return 0, serviceStoreUnavailable("count service schedules", err)
	}
	return count, nil
}

func (s *PGStore) refreshServiceReadiness(ctx context.Context, serviceID string) error {
	count, err := s.activeScheduleCount(ctx, serviceID)
	if err != nil {
		return err
	}
	return s.persistReadiness(ctx, serviceID, readinessFromSchedules(count))
}

func (s *PGStore) persistReadiness(ctx context.Context, serviceID string, readiness Readiness) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE services
		SET readiness_state = $2,
		    readiness_reasons = $3,
		    updated_at = now()
		WHERE id = $1
	`, serviceID, readiness.State, readinessReasonsToJSON(readiness.Reasons))
	return err
}

func (s *PGStore) requireServiceOwned(ctx context.Context, serviceID, fleetID string) error {
	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT true FROM services WHERE id = $1 AND fleet_id = $2 AND is_active = true
	`, serviceID, fleetID).Scan(&exists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrServiceNotFound
		}
		return serviceStoreUnavailable("verify service ownership", err)
	}
	return nil
}

func (s *PGStore) requireRouteOwned(ctx context.Context, routeID, fleetID string) error {
	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT true FROM routes WHERE id = $1 AND fleet_id = $2 AND is_active = true
	`, routeID, fleetID).Scan(&exists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRouteNotFound
		}
		return serviceStoreUnavailable("verify route ownership", err)
	}
	return nil
}

func classifyScheduleError(operation string, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return fmt.Errorf("%w: %s", ErrRouteScheduleConflict, operation)
	}
	return serviceStoreUnavailable(operation, err)
}

func serviceStoreUnavailable(operation string, err error) error {
	return fmt.Errorf("%w: %s: %v", ErrServiceStoreUnavailable, operation, err)
}

func int32SliceToInt(in []int32) []int {
	out := make([]int, len(in))
	for i, v := range in {
		out[i] = int(v)
	}
	return out
}

func intSliceToInt32(in []int) []int32 {
	out := make([]int32, len(in))
	for i, v := range in {
		out[i] = int32(v)
	}
	return out
}
