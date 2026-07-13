package servicesvc

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"

	"via-backend/internal/auth"
)

// Handler exposes service HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates service handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers service endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/services", h.ListServices)
	mux.HandleFunc("POST /api/v1/services", h.CreateService)
}

// ListServices returns services for the authenticated fleet.
func (h *Handler) ListServices(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	services, err := h.store.ListServices(r.Context(), fleetID)
	if err != nil {
		log.Printf("[servicesvc] list services: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list services")
		return
	}

	writeJSON(w, http.StatusOK, services)
}

// CreateService creates a new recurring service.
func (h *Handler) CreateService(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	var payload struct {
		ID               string  `json:"id"`
		RouteID          string  `json:"route_id"`
		CalendarID       *string `json:"calendar_id"`
		Name             string  `json:"name"`
		ServiceNumber    string  `json:"service_number"`
		Description      string  `json:"description"`
		StartTime        string  `json:"start_time"`
		EndTime          *string `json:"end_time"`
		ActiveDays       []int   `json:"active_days"`
		EffectiveFrom    string  `json:"effective_from"`
		EffectiveUntil   *string `json:"effective_until"`
		DefaultVehicleID *string `json:"default_vehicle_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if payload.RouteID == "" || payload.Name == "" || payload.ServiceNumber == "" || payload.StartTime == "" {
		writeError(w, http.StatusBadRequest, "route_id, name, service_number and start_time required")
		return
	}

	activeDays := payload.ActiveDays
	if len(activeDays) == 0 {
		activeDays = []int{1, 2, 3, 4, 5}
	}

	serviceID := payload.ID
	if serviceID == "" {
		serviceID = uuid.NewString()
	}

	svc := &Service{
		ID:               serviceID,
		FleetID:          fleetID,
		RouteID:          payload.RouteID,
		CalendarID:       payload.CalendarID,
		Name:             payload.Name,
		ServiceNumber:    payload.ServiceNumber,
		Description:      payload.Description,
		StartTime:        payload.StartTime,
		EndTime:          payload.EndTime,
		ActiveDays:       activeDays,
		IsActive:         true,
		EffectiveFrom:    payload.EffectiveFrom,
		EffectiveUntil:   payload.EffectiveUntil,
		DefaultVehicleID: payload.DefaultVehicleID,
	}
	if err := h.store.CreateService(r.Context(), svc); err != nil {
		log.Printf("[servicesvc] create service: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create service")
		return
	}

	writeJSON(w, http.StatusCreated, svc)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[servicesvc] write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}
