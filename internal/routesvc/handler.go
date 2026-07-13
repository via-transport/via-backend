package routesvc

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"

	"via-backend/internal/auth"
)

// Handler exposes route HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates route handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers route endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/routes", h.ListRoutes)
	mux.HandleFunc("POST /api/v1/routes", h.CreateRoute)
}

// ListRoutes returns routes for the authenticated fleet.
func (h *Handler) ListRoutes(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	routes, err := h.store.ListRoutes(r.Context(), fleetID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list routes")
		return
	}

	writeJSON(w, http.StatusOK, routes)
}

// CreateRoute creates a new route.
func (h *Handler) CreateRoute(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	var payload struct {
		ID           string   `json:"id"`
		Name         string   `json:"name"`
		RouteNumber  string   `json:"route_number"`
		Description  string   `json:"description"`
		TotalDistanceKm *float64 `json:"total_distance_km"`
		EstimatedDurationMinutes *int `json:"estimated_duration_minutes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if payload.Name == "" || payload.RouteNumber == "" {
		writeError(w, http.StatusBadRequest, "name and route_number required")
		return
	}

	routeID := payload.ID
	if routeID == "" {
		routeID = uuid.NewString()
	}
	route := &Route{
		ID:                       routeID,
		FleetID:                  fleetID,
		Name:                     payload.Name,
		RouteNumber:              payload.RouteNumber,
		Description:              payload.Description,
		IsActive:                 true,
		TotalDistanceKm:          payload.TotalDistanceKm,
		EstimatedDurationMinutes: payload.EstimatedDurationMinutes,
	}
	if err := h.store.CreateRoute(r.Context(), route); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create route")
		return
	}

	writeJSON(w, http.StatusCreated, route)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[routesvc] write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}
