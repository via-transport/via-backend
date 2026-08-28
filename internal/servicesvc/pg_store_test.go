package servicesvc

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPGStoreCreateMinimalServiceAndReadiness(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetID := "svc-test-minimal-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetID)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = $1`, fleetID)
	})

	store := NewPGStore(pool)
	svc := &Service{
		FleetID:         fleetID,
		Name:            "Colombo North School Transport",
		Description:     "Weekday school transport",
		LifecycleStatus: "draft",
	}
	if err := store.CreateService(ctx, svc); err != nil {
		t.Fatalf("create service: %v", err)
	}
	if svc.ServiceNumber != "" {
		t.Fatalf("CreateService should not generate the number; store should have returned an unnumbered service")
	}
	if svc.Readiness.State != "needs_action" {
		t.Fatalf("expected needs_action readiness on create, got %q", svc.Readiness.State)
	}

	number, err := store.NextServiceNumber(ctx, fleetID)
	if err != nil {
		t.Fatalf("next service number: %v", err)
	}
	if !strings.HasPrefix(number, "SVC-") {
		t.Fatalf("expected SVC number, got %q", number)
	}

	// List should return the created service with computed readiness.
	services, err := store.ListServices(ctx, fleetID)
	if err != nil {
		t.Fatalf("list services: %v", err)
	}
	if len(services) != 1 {
		t.Fatalf("expected 1 service, got %d", len(services))
	}
	if services[0].Readiness.State != "needs_action" || len(services[0].Readiness.Reasons) != 1 || services[0].Readiness.Reasons[0].Code != "route_schedule_missing" {
		t.Fatalf("expected route_schedule_missing readiness, got %#v", services[0].Readiness)
	}

	got, err := store.GetService(ctx, services[0].ID)
	if err != nil {
		t.Fatalf("get service: %v", err)
	}
	if got.Readiness.State != "needs_action" {
		t.Fatalf("get service readiness wrong: %#v", got.Readiness)
	}
}

func TestPGStoreNextServiceNumberUniqueUnderConcurrency(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetID := "svc-test-concurrent-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetID)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = $1`, fleetID)
	})

	store := NewPGStore(pool)
	const workers = 10
	var wg sync.WaitGroup
	numbers := make([]string, workers)
	var mu sync.Mutex
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			n, err := store.NextServiceNumber(ctx, fleetID)
			if err != nil {
				t.Errorf("worker %d: %v", idx, err)
				return
			}
			mu.Lock()
			numbers[idx] = n
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	seen := make(map[string]struct{})
	for i, n := range numbers {
		if n == "" {
			t.Fatalf("worker %d produced empty number", i)
		}
		if _, exists := seen[n]; exists {
			t.Fatalf("duplicate service number %q", n)
		}
		seen[n] = struct{}{}
	}
}

func TestPGStoreFleetIsolation(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetA := "svc-test-fleet-a-" + uuid.NewString()
	fleetB := "svc-test-fleet-b-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetA)
	insertIntegrationFleet(t, ctx, pool, fleetB)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = ANY($1)`, []string{fleetA, fleetB})
	})

	store := NewPGStore(pool)
	svcA := &Service{FleetID: fleetA, Name: "Service A"}
	if err := store.CreateService(ctx, svcA); err != nil {
		t.Fatalf("create fleet A service: %v", err)
	}
	svcB := &Service{FleetID: fleetB, Name: "Service B"}
	if err := store.CreateService(ctx, svcB); err != nil {
		t.Fatalf("create fleet B service: %v", err)
	}

	servicesA, err := store.ListServices(ctx, fleetA)
	if err != nil {
		t.Fatalf("list fleet A: %v", err)
	}
	if len(servicesA) != 1 || servicesA[0].FleetID != fleetA {
		t.Fatalf("fleet A list leaked or lost: %#v", servicesA)
	}

	servicesB, err := store.ListServices(ctx, fleetB)
	if err != nil {
		t.Fatalf("list fleet B: %v", err)
	}
	if len(servicesB) != 1 || servicesB[0].FleetID != fleetB {
		t.Fatalf("fleet B list leaked or lost: %#v", servicesB)
	}
}

func TestPGStoreRouteSchedulesSameRouteDifferentTimes(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetID := "svc-test-same-route-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetID)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = $1`, fleetID)
	})

	store := NewPGStore(pool)
	routeID := insertIntegrationRoute(t, ctx, pool, fleetID, "R-101", "Kadawatha to Royal")

	svc := &Service{FleetID: fleetID, Name: "School Transport"}
	if err := store.CreateService(ctx, svc); err != nil {
		t.Fatalf("create service: %v", err)
	}

	morning, err := store.CreateServiceRouteSchedule(ctx, svc.ID, fleetID, CreateServiceRouteScheduleRequest{
		RouteID:       routeID,
		Label:         "Morning - Kadawatha",
		StartTime:     "06:00",
		EndTime:       ptr("07:20"),
		ActiveDays:    []int{1, 2, 3, 4, 5},
		EffectiveFrom: "2026-09-01",
	})
	if err != nil {
		t.Fatalf("create morning schedule: %v", err)
	}
	afternoon, err := store.CreateServiceRouteSchedule(ctx, svc.ID, fleetID, CreateServiceRouteScheduleRequest{
		RouteID:       routeID,
		Label:         "Afternoon - Kadawatha",
		StartTime:     "13:45",
		EndTime:       ptr("15:00"),
		ActiveDays:    []int{1, 2, 3, 4, 5},
		EffectiveFrom: "2026-09-01",
	})
	if err != nil {
		t.Fatalf("create afternoon schedule: %v", err)
	}

	schedules, err := store.ListServiceRouteSchedules(ctx, svc.ID)
	if err != nil {
		t.Fatalf("list schedules: %v", err)
	}
	if len(schedules) != 2 {
		t.Fatalf("expected 2 schedules, got %d", len(schedules))
	}
	ids := map[string]bool{morning.ID: true, afternoon.ID: true}
	for _, sched := range schedules {
		if !ids[sched.ID] {
			t.Fatalf("unexpected schedule id %q", sched.ID)
		}
		if sched.RouteID != routeID {
			t.Fatalf("schedule route mismatch: %q", sched.RouteID)
		}
	}

	got, err := store.GetService(ctx, svc.ID)
	if err != nil {
		t.Fatalf("get service: %v", err)
	}
	if got.Readiness.State != "ready" {
		t.Fatalf("expected ready readiness with schedules, got %#v", got.Readiness)
	}
}

func TestPGStoreSameRouteReusedAcrossServices(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetID := "svc-test-reuse-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetID)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = $1`, fleetID)
	})

	store := NewPGStore(pool)
	routeID := insertIntegrationRoute(t, ctx, pool, fleetID, "R-102", "Reusable route")

	svcA := &Service{FleetID: fleetID, Name: "Service A"}
	if err := store.CreateService(ctx, svcA); err != nil {
		t.Fatalf("create service A: %v", err)
	}
	svcB := &Service{FleetID: fleetID, Name: "Service B"}
	if err := store.CreateService(ctx, svcB); err != nil {
		t.Fatalf("create service B: %v", err)
	}

	if _, err := store.CreateServiceRouteSchedule(ctx, svcA.ID, fleetID, CreateServiceRouteScheduleRequest{
		RouteID:       routeID,
		Label:         "A Schedule",
		StartTime:     "08:00",
		ActiveDays:    []int{1, 2, 3, 4, 5},
		EffectiveFrom: "2026-09-01",
	}); err != nil {
		t.Fatalf("schedule for A: %v", err)
	}
	if _, err := store.CreateServiceRouteSchedule(ctx, svcB.ID, fleetID, CreateServiceRouteScheduleRequest{
		RouteID:       routeID,
		Label:         "B Schedule",
		StartTime:     "09:00",
		ActiveDays:    []int{1, 2, 3, 4, 5},
		EffectiveFrom: "2026-09-01",
	}); err != nil {
		t.Fatalf("schedule for B: %v", err)
	}

	for _, svcID := range []string{svcA.ID, svcB.ID} {
		schedules, err := store.ListServiceRouteSchedules(ctx, svcID)
		if err != nil {
			t.Fatalf("list schedules for %s: %v", svcID, err)
		}
		if len(schedules) != 1 {
			t.Fatalf("expected 1 schedule for %s, got %d", svcID, len(schedules))
		}
	}
}

func TestPGStoreRejectsCrossFleetRouteLink(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetA := "svc-test-xfleet-a-" + uuid.NewString()
	fleetB := "svc-test-xfleet-b-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetA)
	insertIntegrationFleet(t, ctx, pool, fleetB)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = ANY($1)`, []string{fleetA, fleetB})
	})

	store := NewPGStore(pool)
	routeB := insertIntegrationRoute(t, ctx, pool, fleetB, "R-X", "Other fleet route")

	svcA := &Service{FleetID: fleetA, Name: "Service A"}
	if err := store.CreateService(ctx, svcA); err != nil {
		t.Fatalf("create service A: %v", err)
	}

	_, err := store.CreateServiceRouteSchedule(ctx, svcA.ID, fleetA, CreateServiceRouteScheduleRequest{
		RouteID:       routeB,
		Label:         "Cross-fleet schedule",
		StartTime:     "08:00",
		ActiveDays:    []int{1, 2, 3, 4, 5},
		EffectiveFrom: "2026-09-01",
	})
	if err == nil {
		t.Fatal("expected cross-fleet route link to be rejected")
	}
	if !errors.Is(err, ErrRouteNotFound) {
		t.Fatalf("expected route not found error, got %v", err)
	}
}

func TestPGStoreClosedPoolIsUnavailable(t *testing.T) {
	if os.Getenv("VIA_RUN_PG_INTEGRATION") != "1" {
		t.Skip("set VIA_RUN_PG_INTEGRATION=1 to run PostgreSQL integration tests")
	}
	url := os.Getenv("VIA_TEST_DATABASE_URL")
	if url == "" {
		url = "postgres://via:via-dev-password@127.0.0.1:5432/via?sslmode=disable"
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatalf("create postgres pool: %v", err)
	}
	pool.Close()

	_, err = NewPGStore(pool).ListServices(context.Background(), "fleet")
	if !errors.Is(err, ErrServiceStoreUnavailable) {
		t.Fatalf("expected unavailable error from closed pool, got %v", err)
	}
}

func integrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Getenv("VIA_RUN_PG_INTEGRATION") != "1" {
		t.Skip("set VIA_RUN_PG_INTEGRATION=1 to run PostgreSQL integration tests")
	}
	url := os.Getenv("VIA_TEST_DATABASE_URL")
	if url == "" {
		url = "postgres://via:via-dev-password@127.0.0.1:5432/via?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("create postgres pool: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping postgres: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func insertIntegrationFleet(t *testing.T, ctx context.Context, pool *pgxpool.Pool, fleetID string) {
	t.Helper()
	_, err := pool.Exec(ctx, `INSERT INTO fleet_accounts (id, name) VALUES ($1, $2)`, fleetID, "Service Integration Test")
	if err != nil {
		t.Fatalf("insert test fleet: %v", err)
	}
}

func insertIntegrationRoute(t *testing.T, ctx context.Context, pool *pgxpool.Pool, fleetID, routeNumber, name string) string {
	t.Helper()
	routeID := uuid.NewString()
	_, err := pool.Exec(ctx, `
		INSERT INTO routes (id, fleet_id, name, route_number, description, is_active, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, true, now(), now())
	`, routeID, fleetID, name, routeNumber, "Integration test route")
	if err != nil {
		t.Fatalf("insert test route: %v", err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO route_stops (id, route_id, name, stop_order, kind, allows_boarding, allows_alighting, is_active, created_at)
		VALUES ($1, $2, $3, 0, 'boarding_stop', true, true, true, now()),
		       ($4, $2, $5, 1, 'boarding_stop', true, true, true, now())
	`, uuid.NewString(), routeID, "Start", uuid.NewString(), "End")
	if err != nil {
		t.Fatalf("insert test route stops: %v", err)
	}
	return routeID
}

func ptr(s string) *string {
	return &s
}
