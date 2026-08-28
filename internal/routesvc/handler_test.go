package routesvc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"via-backend/internal/auth"
	"via-backend/internal/logx"
)

type routeHandlerStore struct {
	routes        []Route
	created       *Route
	listedFleetID string
	err           error
}

func (s *routeHandlerStore) ListRoutes(_ context.Context, fleetID string) ([]Route, error) {
	s.listedFleetID = fleetID
	return s.routes, s.err
}

func (s *routeHandlerStore) CreateRoute(_ context.Context, route *Route) error {
	s.created = route
	return s.err
}

func TestCreateRouteRoundTripsCanonicalPayload(t *testing.T) {
	store := &routeHandlerStore{}
	handler := NewHandler(store)
	body := `{
		"name":" Coastal Express ",
		"route_number":" R-42 ",
		"description":" Morning route ",
		"id":"client-route-id",
		"is_active":false,
		"stops":[
			{"id":"client-stop-id","name":" Matara ","stop_order":1,"latitude":5.9549,"longitude":80.5550,"estimated_minutes_from_start":35},
			{"name":"Galle","stop_order":0,"latitude":6.0329,"longitude":80.2168,"estimated_minutes_from_start":0}
		]
	}`
	recorder := performRouteRequest(handler.CreateRoute, http.MethodPost, "/api/v1/routes?fleet_id=fleet-1", body)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", recorder.Code, recorder.Body.String())
	}
	if store.created == nil {
		t.Fatal("expected route to be passed to store")
	}
	if store.created.Name != "Coastal Express" || store.created.RouteNumber != "R-42" {
		t.Fatalf("route fields were not normalized: %#v", store.created)
	}
	if store.created.ID == "client-route-id" || store.created.IsActive {
		t.Fatalf("expected server route ID and false active state, got %#v", store.created)
	}
	if len(store.created.Stops) != 2 || store.created.Stops[0].Name != "Galle" || store.created.Stops[1].Name != "Matara" {
		t.Fatalf("expected ordered normalized stops, got %#v", store.created.Stops)
	}
	for _, stop := range store.created.Stops {
		if stop.ID == "" || stop.RouteID != store.created.ID || !stop.IsActive {
			t.Fatalf("expected server-owned stop fields, got %#v", stop)
		}
		if stop.ID == "client-stop-id" {
			t.Fatal("client-owned stop ID was accepted")
		}
	}
	if store.created.Stops[0].Kind != string(RouteStopKindOrigin) || !store.created.Stops[0].AllowsBoarding || store.created.Stops[0].AllowsAlighting {
		t.Fatalf("expected first stop to infer origin with boarding only, got %#v", store.created.Stops[0])
	}
	if store.created.Stops[1].Kind != string(RouteStopKindDestination) || store.created.Stops[1].AllowsBoarding || !store.created.Stops[1].AllowsAlighting {
		t.Fatalf("expected last stop to infer destination with alighting only, got %#v", store.created.Stops[1])
	}

	var response Route
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.Name != "Coastal Express" || response.RouteNumber != "R-42" || response.Description != "Morning route" || response.IsActive || len(response.Stops) != 2 {
		t.Fatalf("response did not round-trip route payload: %#v", response)
	}
	if response.Stops[0].Name != "Galle" || response.Stops[0].StopOrder != 0 || response.Stops[0].Kind != string(RouteStopKindOrigin) || !response.Stops[0].AllowsBoarding || response.Stops[0].AllowsAlighting || response.Stops[0].Latitude == nil || *response.Stops[0].Latitude != 6.0329 || response.Stops[0].EstimatedMinutesFromStart == nil || *response.Stops[0].EstimatedMinutesFromStart != 0 {
		t.Fatalf("first stop lost contract fields: %#v", response.Stops[0])
	}
	if response.Stops[1].Name != "Matara" || response.Stops[1].StopOrder != 1 || response.Stops[1].Kind != string(RouteStopKindDestination) || response.Stops[1].AllowsBoarding || !response.Stops[1].AllowsAlighting || response.Stops[1].Longitude == nil || *response.Stops[1].Longitude != 80.555 || response.Stops[1].EstimatedMinutesFromStart == nil || *response.Stops[1].EstimatedMinutesFromStart != 35 {
		t.Fatalf("second stop lost contract fields: %#v", response.Stops[1])
	}
}

func TestCreateRouteValidationErrors(t *testing.T) {
	validStops := `"stops":[{"name":"Start","stop_order":0},{"name":"End","stop_order":1}]`
	tests := []struct {
		name string
		body string
		code string
	}{
		{name: "invalid json", body: `{`, code: "invalid_request_body"},
		{name: "trailing garbage", body: `{"name":"Route","route_number":"R-1",` + validStops + `} garbage`, code: "invalid_request_body"},
		{name: "second json value", body: `{"name":"Route","route_number":"R-1",` + validStops + `}{}`, code: "invalid_request_body"},
		{name: "blank name", body: `{"name":" ","route_number":"R-1",` + validStops + `}`, code: "route_name_required"},
		{name: "blank number", body: `{"name":"Route","route_number":" ",` + validStops + `}`, code: "route_number_required"},
		{name: "fewer than two stops", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Only","stop_order":0}]}`, code: "route_minimum_stops"},
		{name: "blank stop name", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0},{"name":" ","stop_order":1}]}`, code: "route_stop_name_required"},
		{name: "missing order", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start"},{"name":"End","stop_order":1}]}`, code: "route_stop_order_required"},
		{name: "negative order", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":-1},{"name":"End","stop_order":1}]}`, code: "route_stop_order_invalid"},
		{name: "duplicate order", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0},{"name":"End","stop_order":0}]}`, code: "route_stop_order_duplicate"},
		{name: "partial coordinates", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0,"latitude":6.0},{"name":"End","stop_order":1}]}`, code: "route_stop_coordinates_invalid"},
		{name: "invalid latitude", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0,"latitude":91,"longitude":80},{"name":"End","stop_order":1}]}`, code: "route_stop_coordinates_invalid"},
		{name: "negative estimate", body: `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0,"estimated_minutes_from_start":-1},{"name":"End","stop_order":1}]}`, code: "route_stop_estimate_invalid"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &routeHandlerStore{}
			handler := NewHandler(store)
			recorder := performRouteRequest(handler.CreateRoute, http.MethodPost, "/api/v1/routes?fleet_id=fleet-1", test.body)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d: %s", recorder.Code, recorder.Body.String())
			}
			var response map[string]string
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response["code"] != test.code {
				t.Fatalf("expected code %q, got %#v", test.code, response)
			}
			if response["request_id"] != "route-contract-test" {
				t.Fatalf("expected request id propagation, got %#v", response)
			}
			if store.created != nil {
				t.Fatal("invalid route reached the store")
			}
		})
	}
}

func TestRouteMountEnforcesRolePermissions(t *testing.T) {
	store := &routeHandlerStore{routes: []Route{}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)
	body := `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0},{"name":"End","stop_order":1}]}`

	driverRequest := httptest.NewRequest(http.MethodPost, "/api/v1/routes?fleet_id=fleet-1", strings.NewReader(body))
	driverRequest = driverRequest.WithContext(auth.ContextWithIdentity(driverRequest.Context(), auth.Identity{
		UserID: "driver-1", Role: auth.RoleDriver, FleetID: "fleet-1",
	}))
	driverRecorder := httptest.NewRecorder()
	mux.ServeHTTP(driverRecorder, driverRequest)
	if driverRecorder.Code != http.StatusForbidden {
		t.Fatalf("expected driver create to be forbidden, got %d", driverRecorder.Code)
	}

	ownerRequest := httptest.NewRequest(http.MethodPost, "/api/v1/routes?fleet_id=fleet-1", strings.NewReader(body))
	ownerRequest = ownerRequest.WithContext(auth.ContextWithIdentity(ownerRequest.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "fleet-1",
	}))
	ownerRecorder := httptest.NewRecorder()
	mux.ServeHTTP(ownerRecorder, ownerRequest)
	if ownerRecorder.Code != http.StatusCreated {
		t.Fatalf("expected owner create to succeed, got %d: %s", ownerRecorder.Code, ownerRecorder.Body.String())
	}
}

func TestRouteHandlerPrefersAuthenticatedFleetOverQuery(t *testing.T) {
	store := &routeHandlerStore{routes: []Route{}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/routes?fleet_id=other-fleet", nil)
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "owner-fleet",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected list success, got %d: %s", recorder.Code, recorder.Body.String())
	}
	if store.listedFleetID != "owner-fleet" {
		t.Fatalf("query fleet overrode authenticated fleet: %q", store.listedFleetID)
	}
}

func TestListRoutesIncludesStructuredStops(t *testing.T) {
	store := &routeHandlerStore{routes: []Route{{
		ID:          "route-1",
		FleetID:     "fleet-1",
		Name:        "Main Route",
		RouteNumber: "R-1",
		IsActive:    true,
		Stops: []RouteStop{
			{ID: "stop-1", RouteID: "route-1", Name: "Start", StopOrder: 0, IsActive: true},
			{ID: "stop-2", RouteID: "route-1", Name: "End", StopOrder: 1, IsActive: true},
		},
	}}}
	handler := NewHandler(store)
	recorder := performRouteRequest(handler.ListRoutes, http.MethodGet, "/api/v1/routes?fleet_id=fleet-1", "")

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	var routes []Route
	if err := json.Unmarshal(recorder.Body.Bytes(), &routes); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(routes) != 1 || len(routes[0].Stops) != 2 || routes[0].Stops[1].StopOrder != 1 {
		t.Fatalf("expected structured stops in list response, got %#v", routes)
	}
}

func TestRouteStoreFailureUsesStableErrorCode(t *testing.T) {
	handler := NewHandler(&routeHandlerStore{err: errors.New("database unavailable")})
	body := `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0},{"name":"End","stop_order":1}]}`
	recorder := performRouteRequest(handler.CreateRoute, http.MethodPost, "/api/v1/routes?fleet_id=fleet-1", body)

	if recorder.Code != http.StatusInternalServerError || !strings.Contains(recorder.Body.String(), `"code":"route_create_failed"`) {
		t.Fatalf("expected stable store error, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func TestRouteCreateClassifiesConflictAndUnavailableStore(t *testing.T) {
	body := `{"name":"Route","route_number":"R-1","stops":[{"name":"Start","stop_order":0},{"name":"End","stop_order":1}]}`
	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "duplicate route number",
			err:        ErrRouteNumberConflict,
			wantStatus: http.StatusConflict,
			wantCode:   "route_number_conflict",
		},
		{
			name:       "database unavailable",
			err:        ErrRouteStoreUnavailable,
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "route_store_unavailable",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := NewHandler(&routeHandlerStore{err: test.err})
			recorder := performRouteRequest(handler.CreateRoute, http.MethodPost, "/api/v1/routes?fleet_id=fleet-1", body)
			if recorder.Code != test.wantStatus {
				t.Fatalf("expected %d, got %d: %s", test.wantStatus, recorder.Code, recorder.Body.String())
			}
			var response map[string]string
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if response["code"] != test.wantCode || response["request_id"] != "route-contract-test" {
				t.Fatalf("unexpected error envelope: %#v", response)
			}
		})
	}
}

func TestRouteListClassifiesUnavailableStore(t *testing.T) {
	handler := NewHandler(&routeHandlerStore{err: ErrRouteStoreUnavailable})
	recorder := performRouteRequest(handler.ListRoutes, http.MethodGet, "/api/v1/routes?fleet_id=fleet-1", "")
	if recorder.Code != http.StatusServiceUnavailable || !strings.Contains(recorder.Body.String(), `"code":"route_store_unavailable"`) {
		t.Fatalf("expected safe 503 envelope, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func performRouteRequest(handler http.HandlerFunc, method, target, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	request = request.WithContext(logx.WithRequestID(request.Context(), "route-contract-test"))
	recorder := httptest.NewRecorder()
	handler(recorder, request)
	return recorder
}
