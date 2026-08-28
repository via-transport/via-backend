package servicesvc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"via-backend/internal/auth"
	"via-backend/internal/logx"
)

type serviceHandlerStore struct {
	mu        sync.Mutex
	services  []Service
	schedules []ServiceRouteSchedule
	counter   int64
	fleetID   string
	err       error
}

func (s *serviceHandlerStore) ListServices(_ context.Context, fleetID string) ([]Service, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fleetID = fleetID
	if s.err != nil {
		return nil, s.err
	}
	out := make([]Service, 0)
	for _, svc := range s.services {
		if svc.FleetID == fleetID && svc.IsActive {
			model := svc
			model.Readiness = readinessFromSchedules(s.activeCountNoLock(svc.ID))
			out = append(out, model)
		}
	}
	return out, nil
}

func (s *serviceHandlerStore) GetService(_ context.Context, serviceID string) (*Service, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	for _, svc := range s.services {
		if svc.ID == serviceID && svc.IsActive {
			model := svc
			model.Readiness = readinessFromSchedules(s.activeCountNoLock(serviceID))
			return &model, nil
		}
	}
	return nil, ErrServiceNotFound
}

func (s *serviceHandlerStore) CreateService(_ context.Context, svc *Service) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	now := time.Now().UTC()
	svc.CreatedAt = now
	svc.UpdatedAt = now
	svc.IsActive = true
	svc.Readiness = readinessFromSchedules(0)
	s.services = append(s.services, *svc)
	return nil
}

func (s *serviceHandlerStore) UpdateService(_ context.Context, serviceID string, req UpdateServiceRequest) (*Service, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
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
			s.services[i].Readiness = readinessFromSchedules(s.activeCountNoLock(serviceID))
			model := s.services[i]
			return &model, nil
		}
	}
	return nil, ErrServiceNotFound
}

func (s *serviceHandlerStore) DeleteService(_ context.Context, serviceID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	for i := range s.services {
		if s.services[i].ID == serviceID {
			s.services[i].IsActive = false
			return nil
		}
	}
	return ErrServiceNotFound
}

func (s *serviceHandlerStore) NextServiceNumber(_ context.Context, fleetID string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counter++
	return formatServiceNumber(s.counter), nil
}

func (s *serviceHandlerStore) ListServiceRouteSchedules(_ context.Context, serviceID string) ([]ServiceRouteSchedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ServiceRouteSchedule, 0)
	for _, sched := range s.schedules {
		if sched.ServiceID == serviceID {
			out = append(out, sched)
		}
	}
	return out, s.err
}

func (s *serviceHandlerStore) GetServiceRouteSchedule(_ context.Context, scheduleID string) (*ServiceRouteSchedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sched := range s.schedules {
		if sched.ID == scheduleID {
			model := sched
			return &model, nil
		}
	}
	return nil, ErrRouteScheduleNotFound
}

func (s *serviceHandlerStore) CreateServiceRouteSchedule(_ context.Context, serviceID, fleetID string, req CreateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	found := false
	for _, svc := range s.services {
		if svc.ID == serviceID && svc.FleetID == fleetID {
			found = true
			break
		}
	}
	if !found {
		return nil, ErrServiceNotFound
	}
	now := time.Now().UTC()
	sched := ServiceRouteSchedule{
		ID:            fmt.Sprintf("sched-%d", len(s.schedules)+1),
		ServiceID:     serviceID,
		RouteID:       req.RouteID,
		FleetID:       fleetID,
		Label:         req.Label,
		StartTime:     req.StartTime,
		EndTime:       req.EndTime,
		ActiveDays:    req.ActiveDays,
		EffectiveFrom: req.EffectiveFrom,
		IsActive:      true,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	s.schedules = append(s.schedules, sched)
	return &sched, nil
}

func (s *serviceHandlerStore) UpdateServiceRouteSchedule(_ context.Context, scheduleID string, req UpdateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.schedules {
		if s.schedules[i].ID == scheduleID {
			if req.Label != nil {
				s.schedules[i].Label = *req.Label
			}
			if req.StartTime != nil {
				s.schedules[i].StartTime = *req.StartTime
			}
			if req.IsActive != nil {
				s.schedules[i].IsActive = *req.IsActive
			}
			s.schedules[i].UpdatedAt = time.Now().UTC()
			model := s.schedules[i]
			return &model, nil
		}
	}
	return nil, ErrRouteScheduleNotFound
}

func (s *serviceHandlerStore) DeleteServiceRouteSchedule(_ context.Context, scheduleID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.schedules {
		if s.schedules[i].ID == scheduleID {
			s.schedules[i].IsActive = false
			return nil
		}
	}
	return ErrRouteScheduleNotFound
}

func (s *serviceHandlerStore) activeCountNoLock(serviceID string) int {
	count := 0
	for _, sched := range s.schedules {
		if sched.ServiceID == serviceID && sched.IsActive {
			count++
		}
	}
	return count
}

func TestCreateServiceReturnsGeneratedNumberAndReadiness(t *testing.T) {
	store := &serviceHandlerStore{}
	handler := NewHandler(store)
	body := `{"name":"Colombo North School Transport","description":"Weekday school transport"}`
	recorder := performServiceRequest(handler.CreateService, http.MethodPost, "/api/v1/services?fleet_id=fleet-1", body)

	if recorder.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", recorder.Code, recorder.Body.String())
	}

	var svc Service
	if err := json.Unmarshal(recorder.Body.Bytes(), &svc); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if svc.Name != "Colombo North School Transport" {
		t.Fatalf("name mismatch: %s", svc.Name)
	}
	if svc.ServiceNumber == "" || !strings.HasPrefix(svc.ServiceNumber, "SVC-") {
		t.Fatalf("expected generated SVC number, got %q", svc.ServiceNumber)
	}
	if svc.LifecycleStatus != "draft" {
		t.Fatalf("expected draft lifecycle, got %q", svc.LifecycleStatus)
	}
	if svc.Readiness.State != "needs_action" {
		t.Fatalf("expected needs_action readiness, got %q", svc.Readiness.State)
	}
	if len(svc.Readiness.Reasons) != 1 || svc.Readiness.Reasons[0].Code != "route_schedule_missing" {
		t.Fatalf("expected route_schedule_missing reason, got %#v", svc.Readiness.Reasons)
	}
}

func TestCreateServiceRejectsClientServiceNumber(t *testing.T) {
	store := &serviceHandlerStore{}
	handler := NewHandler(store)
	body := `{"name":"Test","service_number":"SVC-999999"}`
	recorder := performServiceRequest(handler.CreateService, http.MethodPost, "/api/v1/services?fleet_id=fleet-1", body)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for client service number, got %d: %s", recorder.Code, recorder.Body.String())
	}
	assertErrorCode(t, recorder, "service_number_server_generated")
}

func TestCreateServiceRequiresName(t *testing.T) {
	store := &serviceHandlerStore{}
	handler := NewHandler(store)
	body := `{"description":"No name"}`
	recorder := performServiceRequest(handler.CreateService, http.MethodPost, "/api/v1/services?fleet_id=fleet-1", body)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", recorder.Code, recorder.Body.String())
	}
	assertErrorCode(t, recorder, "service_name_required")
}

func TestListServicesFleetIsolation(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{
		{ID: "svc-a", FleetID: "fleet-a", Name: "A", ServiceNumber: "SVC-000001", IsActive: true, LifecycleStatus: "draft"},
		{ID: "svc-b", FleetID: "fleet-b", Name: "B", ServiceNumber: "SVC-000002", IsActive: true, LifecycleStatus: "draft"},
	}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/services?fleet_id=fleet-a", nil)
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-a", Role: auth.RoleOwner, FleetID: "fleet-a",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	var services []Service
	if err := json.Unmarshal(recorder.Body.Bytes(), &services); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(services) != 1 || services[0].FleetID != "fleet-a" {
		t.Fatalf("fleet isolation failed: %#v", services)
	}
}

func TestGetServiceCrossFleetIsNotFound(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{
		{ID: "svc-b", FleetID: "fleet-b", Name: "B", ServiceNumber: "SVC-000001", IsActive: true, LifecycleStatus: "draft"},
	}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/services/svc-b?fleet_id=fleet-a", nil)
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-a", Role: auth.RoleOwner, FleetID: "fleet-a",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for cross-fleet service, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func TestUpdateServiceNormalizesAndReturnsReadiness(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{
		{ID: "svc-1", FleetID: "fleet-1", Name: "Old", ServiceNumber: "SVC-000001", IsActive: true, LifecycleStatus: "draft"},
	}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	body := `{"name":"Updated Name","lifecycle_status":"active"}`
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/services/svc-1?fleet_id=fleet-1", strings.NewReader(body))
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "fleet-1",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", recorder.Code, recorder.Body.String())
	}
	var svc Service
	if err := json.Unmarshal(recorder.Body.Bytes(), &svc); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if svc.Name != "Updated Name" || svc.LifecycleStatus != "active" {
		t.Fatalf("update not applied: %#v", svc)
	}
	if svc.Readiness.State != "needs_action" {
		t.Fatalf("expected needs_action readiness after update with no schedules, got %q", svc.Readiness.State)
	}
}

func TestDeleteService(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{
		{ID: "svc-1", FleetID: "fleet-1", Name: "To Delete", ServiceNumber: "SVC-000001", IsActive: true, LifecycleStatus: "draft"},
	}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	request := httptest.NewRequest(http.MethodDelete, "/api/v1/services/svc-1?fleet_id=fleet-1", nil)
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "fleet-1",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d: %s", recorder.Code, recorder.Body.String())
	}
	if store.services[0].IsActive {
		t.Fatal("service was not soft-deleted")
	}
}

func TestServiceHandlerStableErrorEnvelope(t *testing.T) {
	store := &serviceHandlerStore{err: ErrServiceStoreUnavailable}
	handler := NewHandler(store)
	recorder := performServiceRequest(handler.ListServices, http.MethodGet, "/api/v1/services?fleet_id=fleet-1", "")

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d: %s", recorder.Code, recorder.Body.String())
	}
	assertErrorCode(t, recorder, "service_store_unavailable")
}

func TestCreateRouteScheduleRequiresRouteAndStartTime(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{
		{ID: "svc-1", FleetID: "fleet-1", Name: "S", ServiceNumber: "SVC-000001", IsActive: true, LifecycleStatus: "draft"},
	}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	body := `{"route_id":"route-1"}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/services/svc-1/route-schedules?fleet_id=fleet-1", strings.NewReader(body))
	request = request.WithContext(logx.WithRequestID(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "fleet-1",
	}), "service-contract-test"))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", recorder.Code, recorder.Body.String())
	}
	assertErrorCode(t, recorder, "route_schedule_fields_required")
}

func TestUpdateRouteScheduleCrossServiceNotFound(t *testing.T) {
	store := &serviceHandlerStore{
		services: []Service{
			{ID: "svc-1", FleetID: "fleet-1", Name: "S1", ServiceNumber: "SVC-000001", IsActive: true, LifecycleStatus: "draft"},
			{ID: "svc-2", FleetID: "fleet-1", Name: "S2", ServiceNumber: "SVC-000002", IsActive: true, LifecycleStatus: "draft"},
		},
		schedules: []ServiceRouteSchedule{
			{ID: "sched-1", ServiceID: "svc-2", RouteID: "route-1", FleetID: "fleet-1", StartTime: "06:00", IsActive: true},
		},
	}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	body := `{"label":"Morning"}`
	request := httptest.NewRequest(http.MethodPatch, "/api/v1/services/svc-1/route-schedules/sched-1?fleet_id=fleet-1", strings.NewReader(body))
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "fleet-1",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for schedule under wrong service, got %d: %s", recorder.Code, recorder.Body.String())
	}
}

func TestMountEnforcesRolePermissions(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)
	body := `{"name":"Test"}`

	driverRequest := httptest.NewRequest(http.MethodPost, "/api/v1/services?fleet_id=fleet-1", strings.NewReader(body))
	driverRequest = driverRequest.WithContext(auth.ContextWithIdentity(driverRequest.Context(), auth.Identity{
		UserID: "driver-1", Role: auth.RoleDriver, FleetID: "fleet-1",
	}))
	driverRecorder := httptest.NewRecorder()
	mux.ServeHTTP(driverRecorder, driverRequest)
	if driverRecorder.Code != http.StatusForbidden {
		t.Fatalf("expected driver create to be forbidden, got %d", driverRecorder.Code)
	}

	ownerRequest := httptest.NewRequest(http.MethodPost, "/api/v1/services?fleet_id=fleet-1", strings.NewReader(body))
	ownerRequest = ownerRequest.WithContext(auth.ContextWithIdentity(ownerRequest.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "fleet-1",
	}))
	ownerRecorder := httptest.NewRecorder()
	mux.ServeHTTP(ownerRecorder, ownerRequest)
	if ownerRecorder.Code != http.StatusCreated {
		t.Fatalf("expected owner create to succeed, got %d: %s", ownerRecorder.Code, ownerRecorder.Body.String())
	}
}

func TestHandlerPrefersAuthenticatedFleetOverQuery(t *testing.T) {
	store := &serviceHandlerStore{services: []Service{}}
	handler := NewHandler(store)
	mux := http.NewServeMux()
	handler.Mount(mux)

	request := httptest.NewRequest(http.MethodGet, "/api/v1/services?fleet_id=other-fleet", nil)
	request = request.WithContext(auth.ContextWithIdentity(request.Context(), auth.Identity{
		UserID: "owner-1", Role: auth.RoleOwner, FleetID: "owner-fleet",
	}))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected list success, got %d: %s", recorder.Code, recorder.Body.String())
	}
	if store.fleetID != "owner-fleet" {
		t.Fatalf("query fleet overrode authenticated fleet: %q", store.fleetID)
	}
}

func assertErrorCode(t *testing.T, recorder *httptest.ResponseRecorder, wantCode string) {
	t.Helper()
	var response map[string]string
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if response["code"] != wantCode {
		t.Fatalf("expected code %q, got %#v", wantCode, response)
	}
	if response["request_id"] != "service-contract-test" {
		t.Fatalf("expected request id propagation, got %#v", response)
	}
}

func performServiceRequest(handler http.HandlerFunc, method, target, body string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	request = request.WithContext(logx.WithRequestID(request.Context(), "service-contract-test"))
	recorder := httptest.NewRecorder()
	handler(recorder, request)
	return recorder
}

// Compile-time check that the mock implements Store.
var _ Store = (*serviceHandlerStore)(nil)
