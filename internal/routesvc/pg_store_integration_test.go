package routesvc

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPGStoreRouteTransactionAndTenantIsolation(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetA := "route-test-fleet-a-" + uuid.NewString()
	fleetB := "route-test-fleet-b-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetA)
	insertIntegrationFleet(t, ctx, pool, fleetB)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = ANY($1)`, []string{fleetA, fleetB})
	})

	store := NewPGStore(pool)
	routeA := integrationRoute(fleetA, "R-100", "Fleet A Route")
	routeA.Stops = []RouteStop{
		{ID: uuid.NewString(), Name: "End", StopOrder: 1, IsActive: true},
		{ID: uuid.NewString(), Name: "Start", StopOrder: 0, IsActive: true},
	}
	if err := store.CreateRoute(ctx, routeA); err != nil {
		t.Fatalf("create fleet A route: %v", err)
	}

	routeB := integrationRoute(fleetB, "R-100", "Fleet B Route")
	routeB.Stops = []RouteStop{
		{ID: uuid.NewString(), Name: "B Start", StopOrder: 0, IsActive: true},
		{ID: uuid.NewString(), Name: "B End", StopOrder: 1, IsActive: true},
	}
	if err := store.CreateRoute(ctx, routeB); err != nil {
		t.Fatalf("same route number in second fleet should succeed: %v", err)
	}

	duplicate := integrationRoute(fleetA, "R-100", "Duplicate")
	duplicate.Stops = []RouteStop{
		{ID: uuid.NewString(), Name: "Start", StopOrder: 0, IsActive: true},
		{ID: uuid.NewString(), Name: "End", StopOrder: 1, IsActive: true},
	}
	if err := store.CreateRoute(ctx, duplicate); !errors.Is(err, ErrRouteNumberConflict) {
		t.Fatalf("expected per-fleet route number conflict, got %v", err)
	}

	routesA, err := store.ListRoutes(ctx, fleetA)
	if err != nil {
		t.Fatalf("list fleet A routes: %v", err)
	}
	if len(routesA) != 1 || routesA[0].FleetID != fleetA || routesA[0].ID != routeA.ID {
		t.Fatalf("fleet A list leaked or lost routes: %#v", routesA)
	}
	if len(routesA[0].Stops) != 2 || routesA[0].Stops[0].Name != "Start" || routesA[0].Stops[1].Name != "End" {
		t.Fatalf("stops were not loaded in order: %#v", routesA[0].Stops)
	}
	for _, stop := range routesA[0].Stops {
		if stop.RouteID != routeA.ID || !stop.IsActive || stop.CreatedAt.IsZero() {
			t.Fatalf("stop persistence fields missing: %#v", stop)
		}
	}

	routesB, err := store.ListRoutes(ctx, fleetB)
	if err != nil {
		t.Fatalf("list fleet B routes: %v", err)
	}
	if len(routesB) != 1 || routesB[0].FleetID != fleetB || routesB[0].ID != routeB.ID {
		t.Fatalf("fleet B list leaked or lost routes: %#v", routesB)
	}
}

func TestPGStoreCreateRouteRollsBackFailedStops(t *testing.T) {
	pool := integrationPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	fleetID := "route-test-rollback-" + uuid.NewString()
	insertIntegrationFleet(t, ctx, pool, fleetID)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, `DELETE FROM fleet_accounts WHERE id = $1`, fleetID)
	})

	duplicateStopID := uuid.NewString()
	route := integrationRoute(fleetID, "ROLLBACK-1", "Rollback Route")
	route.Stops = []RouteStop{
		{ID: duplicateStopID, Name: "Start", StopOrder: 0, IsActive: true},
		{ID: duplicateStopID, Name: "End", StopOrder: 1, IsActive: true},
	}
	if err := NewPGStore(pool).CreateRoute(ctx, route); !errors.Is(err, ErrRouteStoreUnavailable) {
		t.Fatalf("expected failed stop insert, got %v", err)
	}

	var routeCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM routes WHERE id = $1`, route.ID).Scan(&routeCount); err != nil {
		t.Fatalf("count rolled-back route: %v", err)
	}
	var stopCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM route_stops WHERE route_id = $1`, route.ID).Scan(&stopCount); err != nil {
		t.Fatalf("count rolled-back stops: %v", err)
	}
	if routeCount != 0 || stopCount != 0 {
		t.Fatalf("transaction left partial data: routes=%d stops=%d", routeCount, stopCount)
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

	_, err = NewPGStore(pool).ListRoutes(context.Background(), "fleet")
	if !errors.Is(err, ErrRouteStoreUnavailable) {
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
	_, err := pool.Exec(ctx, `INSERT INTO fleet_accounts (id, name) VALUES ($1, $2)`, fleetID, "Route Integration Test")
	if err != nil {
		t.Fatalf("insert test fleet: %v", err)
	}
}

func integrationRoute(fleetID, routeNumber, name string) *Route {
	return &Route{
		ID:          uuid.NewString(),
		FleetID:     fleetID,
		Name:        name,
		RouteNumber: routeNumber,
		Description: "Integration test route",
		IsActive:    true,
	}
}
