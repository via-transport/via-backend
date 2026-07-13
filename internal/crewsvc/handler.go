// Package crewsvc provides HTTP handlers for crew management.
package crewsvc

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"

	"via-backend/internal/auth"
)

// Handler exposes crew HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates crew handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers crew endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/crew", h.ListCrewMembers)
	mux.HandleFunc("GET /api/v1/services/{id}/crew", h.ListServiceDefaultCrew)
	mux.HandleFunc("POST /api/v1/services/{id}/crew", h.AddServiceDefaultCrew)
	mux.HandleFunc("GET /api/v1/service-runs/{id}/crew", h.ListRunCrew)
	mux.HandleFunc("POST /api/v1/service-runs/{id}/crew", h.AssignRunCrew)
	mux.HandleFunc("DELETE /api/v1/service-runs/{run_id}/crew/{assignment_id}", h.RemoveRunCrew)
}

func (h *Handler) fleetID(r *http.Request) string {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	return fleetID
}

// ListCrewMembers returns crew members for the authenticated fleet.
func (h *Handler) ListCrewMembers(w http.ResponseWriter, r *http.Request) {
	fleetID := h.fleetID(r)
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	members, err := h.store.ListCrewMembers(r.Context(), fleetID)
	if err != nil {
		log.Printf("[crewsvc] list crew members: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list crew members")
		return
	}

	writeJSON(w, http.StatusOK, members)
}

// ListServiceDefaultCrew returns default crew for a service.
func (h *Handler) ListServiceDefaultCrew(w http.ResponseWriter, r *http.Request) {
	serviceID := r.PathValue("id")
	if serviceID == "" {
		writeError(w, http.StatusBadRequest, "service id required")
		return
	}

	crew, err := h.store.ListServiceDefaultCrew(r.Context(), serviceID)
	if err != nil {
		log.Printf("[crewsvc] list service default crew: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list service default crew")
		return
	}

	writeJSON(w, http.StatusOK, crew)
}

// AddServiceDefaultCrew adds a default crew member to a service.
func (h *Handler) AddServiceDefaultCrew(w http.ResponseWriter, r *http.Request) {
	serviceID := r.PathValue("id")
	if serviceID == "" {
		writeError(w, http.StatusBadRequest, "service id required")
		return
	}

	var payload struct {
		ID           string `json:"id"`
		CrewMemberID string `json:"crew_member_id"`
		Role         string `json:"role"`
		Priority     int    `json:"priority"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if payload.CrewMemberID == "" {
		writeError(w, http.StatusBadRequest, "crew_member_id required")
		return
	}
	if payload.Role == "" {
		payload.Role = "driver"
	}

	crew := &ServiceDefaultCrew{
		ID:           firstString(payload.ID, uuid.NewString()),
		ServiceID:    serviceID,
		CrewMemberID: payload.CrewMemberID,
		Role:         payload.Role,
		Priority:     payload.Priority,
		IsActive:     true,
	}
	if err := h.store.AddServiceDefaultCrew(r.Context(), crew); err != nil {
		log.Printf("[crewsvc] add service default crew: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to add service default crew")
		return
	}

	writeJSON(w, http.StatusCreated, crew)
}

// ListRunCrew returns crew assignments for a service run.
func (h *Handler) ListRunCrew(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "run id required")
		return
	}

	assignments, err := h.store.ListRunCrew(r.Context(), runID)
	if err != nil {
		log.Printf("[crewsvc] list run crew: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list run crew")
		return
	}

	writeJSON(w, http.StatusOK, assignments)
}

// AssignRunCrew assigns a crew member to a service run.
func (h *Handler) AssignRunCrew(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "run id required")
		return
	}

	identity := auth.IdentityFromContext(r.Context())
	assignedBy := identity.UserID
	if assignedBy == "" {
		assignedBy = "system"
	}

	var payload struct {
		ID           string `json:"id"`
		CrewMemberID string `json:"crew_member_id"`
		VehicleID    string `json:"vehicle_id"`
		Role         string `json:"role"`
		IsPrimary    bool   `json:"is_primary"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if payload.CrewMemberID == "" || payload.VehicleID == "" {
		writeError(w, http.StatusBadRequest, "crew_member_id and vehicle_id required")
		return
	}
	if payload.Role == "" {
		payload.Role = "driver"
	}

	assignment := &RunCrewAssignment{
		ID:           firstString(payload.ID, uuid.NewString()),
		ServiceRunID: runID,
		CrewMemberID: payload.CrewMemberID,
		VehicleID:    payload.VehicleID,
		Role:         payload.Role,
		IsPrimary:    payload.IsPrimary,
	}
	if err := h.store.AssignRunCrew(r.Context(), assignment, assignedBy); err != nil {
		log.Printf("[crewsvc] assign run crew: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to assign run crew")
		return
	}

	writeJSON(w, http.StatusCreated, assignment)
}

// RemoveRunCrew removes a crew assignment from a service run.
func (h *Handler) RemoveRunCrew(w http.ResponseWriter, r *http.Request) {
	assignmentID := r.PathValue("assignment_id")
	if assignmentID == "" {
		writeError(w, http.StatusBadRequest, "assignment id required")
		return
	}

	if err := h.store.RemoveRunCrew(r.Context(), assignmentID); err != nil {
		log.Printf("[crewsvc] remove run crew: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to remove run crew")
		return
	}

	writeJSON(w, http.StatusNoContent, nil)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if payload == nil {
		return
	}
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[crewsvc] write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}

func firstString(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
