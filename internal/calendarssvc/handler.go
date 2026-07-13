// Package calendarssvc provides HTTP handlers for calendars.
package calendarssvc

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"

	"via-backend/internal/auth"
)

// Handler exposes calendar HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates calendar handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers calendar endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/calendars", h.ListCalendars)
	mux.HandleFunc("POST /api/v1/calendars", h.CreateCalendar)
	mux.HandleFunc("GET /api/v1/calendars/{id}/days", h.ListCalendarDays)
	mux.HandleFunc("POST /api/v1/calendars/{id}/days", h.CreateCalendarDay)
}

// ListCalendars returns calendars for the authenticated fleet.
func (h *Handler) ListCalendars(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	calendars, err := h.store.ListCalendars(r.Context(), fleetID)
	if err != nil {
		log.Printf("[calendarssvc] list calendars: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list calendars")
		return
	}

	writeJSON(w, http.StatusOK, calendars)
}

// CreateCalendar creates a new fleet calendar.
func (h *Handler) CreateCalendar(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	var payload struct {
		ID          string  `json:"id"`
		Name        string  `json:"name"`
		CountryCode *string `json:"country_code"`
		IsDefault   bool    `json:"is_default"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if payload.Name == "" {
		writeError(w, http.StatusBadRequest, "name required")
		return
	}

	calID := payload.ID
	if calID == "" {
		calID = uuid.NewString()
	}
	cal := &Calendar{
		ID:          calID,
		FleetID:     &fleetID,
		Name:        payload.Name,
		CountryCode: payload.CountryCode,
		IsDefault:   payload.IsDefault,
		IsSystem:    false,
	}
	if err := h.store.CreateCalendar(r.Context(), cal); err != nil {
		log.Printf("[calendarssvc] create calendar: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create calendar")
		return
	}

	writeJSON(w, http.StatusCreated, cal)
}

// ListCalendarDays returns special days for a calendar.
func (h *Handler) ListCalendarDays(w http.ResponseWriter, r *http.Request) {
	calendarID := r.PathValue("id")
	if calendarID == "" {
		writeError(w, http.StatusBadRequest, "calendar id required")
		return
	}

	from := r.URL.Query().Get("from")
	to := r.URL.Query().Get("to")

	days, err := h.store.ListCalendarDays(r.Context(), calendarID, from, to)
	if err != nil {
		log.Printf("[calendarssvc] list calendar days: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list calendar days")
		return
	}

	writeJSON(w, http.StatusOK, days)
}

// CreateCalendarDay adds a special day to a calendar.
func (h *Handler) CreateCalendarDay(w http.ResponseWriter, r *http.Request) {
	calendarID := r.PathValue("id")
	if calendarID == "" {
		writeError(w, http.StatusBadRequest, "calendar id required")
		return
	}

	var payload struct {
		ID      string `json:"id"`
		Date    string `json:"date"`
		DayType string `json:"day_type"`
		Label   string `json:"label"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if payload.Date == "" {
		writeError(w, http.StatusBadRequest, "date required")
		return
	}
	if payload.DayType == "" {
		payload.DayType = "holiday"
	}

	dayID := payload.ID
	if dayID == "" {
		dayID = uuid.NewString()
	}
	day := &CalendarDay{
		ID:         dayID,
		CalendarID: calendarID,
		Date:       payload.Date,
		DayType:    payload.DayType,
		Label:      payload.Label,
	}
	if err := h.store.CreateCalendarDay(r.Context(), day); err != nil {
		log.Printf("[calendarssvc] create calendar day: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create calendar day")
		return
	}

	writeJSON(w, http.StatusCreated, day)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[calendarssvc] write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}
