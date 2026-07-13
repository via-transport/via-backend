package runssvc

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"via-backend/internal/auth"
)

// Handler exposes service run HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates service run handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers service run endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/service-runs", h.ListRuns)
	mux.HandleFunc("POST /api/v1/service-runs/generate", h.GenerateRuns)
	mux.HandleFunc("PATCH /api/v1/service-runs/{id}/status", h.UpdateStatus)
}

// ListRuns returns service runs for the authenticated fleet and date (default today).
func (h *Handler) ListRuns(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	runDate := r.URL.Query().Get("date")
	if runDate == "" {
		runDate = time.Now().UTC().Format("2006-01-02")
	}

	if _, err := time.Parse("2006-01-02", runDate); err != nil {
		writeError(w, http.StatusBadRequest, "invalid date format, expected YYYY-MM-DD")
		return
	}

	// Auto-generate runs if missing, then list.
	if err := h.store.GenerateRunsForDate(r.Context(), fleetID, runDate); err != nil {
		log.Printf("[runssvc] generate runs for date %s: %v", runDate, err)
		// Non-fatal: still try to list existing runs.
	}

	runs, err := h.store.ListRunsForDate(r.Context(), fleetID, runDate)
	if err != nil {
		log.Printf("[runssvc] list runs: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list runs")
		return
	}

	writeJSON(w, http.StatusOK, runs)
}

// GenerateRuns explicitly generates runs for a date.
func (h *Handler) GenerateRuns(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	runDate := r.URL.Query().Get("date")
	if runDate == "" {
		runDate = time.Now().UTC().Format("2006-01-02")
	}

	if err := h.store.GenerateRunsForDate(r.Context(), fleetID, runDate); err != nil {
		log.Printf("[runssvc] generate runs: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to generate runs")
		return
	}

	runs, err := h.store.ListRunsForDate(r.Context(), fleetID, runDate)
	if err != nil {
		log.Printf("[runssvc] list runs after generate: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list runs")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"date": runDate,
		"runs": runs,
	})
}

// UpdateStatus updates the status of a service run.
func (h *Handler) UpdateStatus(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	runID := r.PathValue("id")
	if runID == "" {
		writeError(w, http.StatusBadRequest, "run id required")
		return
	}

	var payload struct {
		Status             string  `json:"status"`
		CancellationReason *string `json:"cancellation_reason"`
		OverrideNote       *string `json:"override_note"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if payload.Status == "" {
		writeError(w, http.StatusBadRequest, "status required")
		return
	}

	var reason, note string
	if payload.CancellationReason != nil {
		reason = *payload.CancellationReason
	}
	if payload.OverrideNote != nil {
		note = *payload.OverrideNote
	}

	if err := h.store.UpdateRunStatus(r.Context(), runID, payload.Status, reason, note); err != nil {
		log.Printf("[runssvc] update status: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to update run status")
		return
	}

	// Return the updated run.
	run, err := h.store.GetRunByID(r.Context(), runID)
	if err != nil {
		log.Printf("[runssvc] get run after update: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to read updated run")
		return
	}

	writeJSON(w, http.StatusOK, run)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[runssvc] write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}
