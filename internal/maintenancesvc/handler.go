// Package maintenancesvc provides HTTP handlers for vehicle maintenance reminders.
package maintenancesvc

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"
)

// Handler exposes maintenance reminder HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates maintenance reminder handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers maintenance reminder endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/vehicles/{id}/maintenance-reminders", h.ListReminders)
	mux.HandleFunc("POST /api/v1/vehicles/{id}/maintenance-reminders", h.CreateReminder)
	mux.HandleFunc("PUT /api/v1/maintenance-reminders/{id}", h.UpdateReminder)
	mux.HandleFunc("DELETE /api/v1/maintenance-reminders/{id}", h.DeleteReminder)
}

// ListReminders returns maintenance reminders for a vehicle.
func (h *Handler) ListReminders(w http.ResponseWriter, r *http.Request) {
	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	reminders, err := h.store.ListReminders(r.Context(), vehicleID)
	if err != nil {
		log.Printf("[maintenancesvc] list reminders: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list maintenance reminders")
		return
	}

	writeJSON(w, http.StatusOK, reminders)
}

// CreateReminder creates a new maintenance reminder for a vehicle.
func (h *Handler) CreateReminder(w http.ResponseWriter, r *http.Request) {
	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	var payload struct {
		ID             string   `json:"id"`
		ReminderType   string   `json:"reminder_type"`
		IntervalKM     *int     `json:"interval_km"`
		IntervalMonths *int     `json:"interval_months"`
		LastDoneKM     *float64 `json:"last_done_km"`
		LastDoneAt     *string  `json:"last_done_at"`
		DueKM          *float64 `json:"due_km"`
		DueAt          *string  `json:"due_at"`
		Status         string   `json:"status"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if payload.ReminderType == "" {
		writeError(w, http.StatusBadRequest, "reminder_type required")
		return
	}

	reminder := &MaintenanceReminder{
		ID:             firstString(payload.ID, uuid.NewString()),
		VehicleID:      vehicleID,
		ReminderType:   payload.ReminderType,
		IntervalKM:     payload.IntervalKM,
		IntervalMonths: payload.IntervalMonths,
		LastDoneKM:     payload.LastDoneKM,
		DueKM:          payload.DueKM,
		Status:         firstString(payload.Status, "upcoming"),
	}
	if payload.LastDoneAt != nil {
		if t, err := time.Parse(time.DateOnly, *payload.LastDoneAt); err == nil {
			reminder.LastDoneAt = &t
		}
	}
	if payload.DueAt != nil {
		if t, err := time.Parse(time.DateOnly, *payload.DueAt); err == nil {
			reminder.DueAt = &t
		}
	}

	if err := h.store.CreateReminder(r.Context(), reminder); err != nil {
		log.Printf("[maintenancesvc] create reminder: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create maintenance reminder")
		return
	}

	writeJSON(w, http.StatusCreated, reminder)
}

// UpdateReminder updates an existing maintenance reminder.
func (h *Handler) UpdateReminder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "reminder id required")
		return
	}

	var payload struct {
		VehicleID      string   `json:"vehicle_id"`
		ReminderType   string   `json:"reminder_type"`
		IntervalKM     *int     `json:"interval_km"`
		IntervalMonths *int     `json:"interval_months"`
		LastDoneKM     *float64 `json:"last_done_km"`
		LastDoneAt     *string  `json:"last_done_at"`
		DueKM          *float64 `json:"due_km"`
		DueAt          *string  `json:"due_at"`
		Status         string   `json:"status"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if payload.ReminderType == "" || payload.VehicleID == "" {
		writeError(w, http.StatusBadRequest, "reminder_type and vehicle_id required")
		return
	}

	reminder := &MaintenanceReminder{
		ID:           id,
		VehicleID:    payload.VehicleID,
		ReminderType: payload.ReminderType,
		IntervalKM:   payload.IntervalKM,
		IntervalMonths: payload.IntervalMonths,
		LastDoneKM:   payload.LastDoneKM,
		DueKM:        payload.DueKM,
		Status:       firstString(payload.Status, "upcoming"),
	}
	if payload.LastDoneAt != nil {
		if t, err := time.Parse(time.DateOnly, *payload.LastDoneAt); err == nil {
			reminder.LastDoneAt = &t
		}
	}
	if payload.DueAt != nil {
		if t, err := time.Parse(time.DateOnly, *payload.DueAt); err == nil {
			reminder.DueAt = &t
		}
	}

	if err := h.store.UpdateReminder(r.Context(), reminder); err != nil {
		log.Printf("[maintenancesvc] update reminder: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to update maintenance reminder")
		return
	}

	writeJSON(w, http.StatusOK, reminder)
}

// DeleteReminder removes a maintenance reminder.
func (h *Handler) DeleteReminder(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "reminder id required")
		return
	}

	if err := h.store.DeleteReminder(r.Context(), id); err != nil {
		log.Printf("[maintenancesvc] delete reminder: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to delete maintenance reminder")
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
		log.Printf("[maintenancesvc] write json: %v", err)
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
