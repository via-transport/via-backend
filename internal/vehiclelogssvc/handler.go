// Package vehiclelogssvc provides HTTP handlers for vehicle odometer and fuel logs.
package vehiclelogssvc

import (
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/google/uuid"

	"via-backend/internal/auth"
)

// Handler exposes vehicle logs HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates vehicle logs handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers vehicle logs endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/vehicles/{id}/odometer", h.ListOdometerReadings)
	mux.HandleFunc("POST /api/v1/vehicles/{id}/odometer", h.CreateOdometerReading)
	mux.HandleFunc("GET /api/v1/vehicles/{id}/fuel-logs", h.ListFuelLogs)
	mux.HandleFunc("POST /api/v1/vehicles/{id}/fuel-logs", h.CreateFuelLog)
}

// ListOdometerReadings returns odometer readings for a vehicle.
func (h *Handler) ListOdometerReadings(w http.ResponseWriter, r *http.Request) {
	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	readings, err := h.store.ListOdometerReadings(r.Context(), vehicleID)
	if err != nil {
		log.Printf("[vehiclelogssvc] list odometer readings: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list odometer readings")
		return
	}

	writeJSON(w, http.StatusOK, readings)
}

// CreateOdometerReading creates a new odometer reading for a vehicle.
func (h *Handler) CreateOdometerReading(w http.ResponseWriter, r *http.Request) {
	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	identity := auth.IdentityFromContext(r.Context())
	recordedBy := identity.UserID
	if recordedBy == "" {
		recordedBy = "system"
	}

	var payload struct {
		ID         string  `json:"id"`
		ReadAt     *string `json:"read_at"`
		Kilometers float64 `json:"kilometers"`
		Source     string  `json:"source"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if payload.Kilometers <= 0 {
		writeError(w, http.StatusBadRequest, "kilometers must be greater than zero")
		return
	}

	reading := &OdometerReading{
		ID:               firstString(payload.ID, uuid.NewString()),
		VehicleID:        vehicleID,
		Kilometers:       payload.Kilometers,
		Source:           firstString(payload.Source, "manual"),
		RecordedByUserID: recordedBy,
	}
	if payload.ReadAt != nil {
		if t, err := parseTime(*payload.ReadAt); err == nil {
			reading.ReadAt = t
		}
	}
	if reading.ReadAt.IsZero() {
		reading.ReadAt = timeNow()
	}

	if err := h.store.CreateOdometerReading(r.Context(), reading); err != nil {
		log.Printf("[vehiclelogssvc] create odometer reading: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create odometer reading")
		return
	}

	writeJSON(w, http.StatusCreated, reading)
}

// ListFuelLogs returns fuel logs for a vehicle.
func (h *Handler) ListFuelLogs(w http.ResponseWriter, r *http.Request) {
	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	logs, err := h.store.ListFuelLogs(r.Context(), vehicleID)
	if err != nil {
		log.Printf("[vehiclelogssvc] list fuel logs: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list fuel logs")
		return
	}

	writeJSON(w, http.StatusOK, logs)
}

// CreateFuelLog creates a new fuel log for a vehicle.
func (h *Handler) CreateFuelLog(w http.ResponseWriter, r *http.Request) {
	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	var payload struct {
		ID          string   `json:"id"`
		ServiceRunID *string `json:"service_run_id"`
		FilledAt    *string  `json:"filled_at"`
		Liters      float64  `json:"liters"`
		Cost        *float64 `json:"cost"`
		Currency    string   `json:"currency"`
		OdometerKM  *float64 `json:"odometer_km"`
		StationName string   `json:"station_name"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if payload.Liters <= 0 {
		writeError(w, http.StatusBadRequest, "liters must be greater than zero")
		return
	}

	logEntry := &FuelLog{
		ID:          firstString(payload.ID, uuid.NewString()),
		VehicleID:   vehicleID,
		ServiceRunID: payload.ServiceRunID,
		Liters:      payload.Liters,
		Cost:        payload.Cost,
		Currency:    firstString(payload.Currency, "LKR"),
		OdometerKM:  payload.OdometerKM,
		StationName: payload.StationName,
	}
	if payload.FilledAt != nil {
		if t, err := parseTime(*payload.FilledAt); err == nil {
			logEntry.FilledAt = t
		}
	}
	if logEntry.FilledAt.IsZero() {
		logEntry.FilledAt = timeNow()
	}

	if err := h.store.CreateFuelLog(r.Context(), logEntry); err != nil {
		log.Printf("[vehiclelogssvc] create fuel log: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create fuel log")
		return
	}

	writeJSON(w, http.StatusCreated, logEntry)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if payload == nil {
		return
	}
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[vehiclelogssvc] write json: %v", err)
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

func parseTime(value string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, value); err == nil {
		return t, nil
	}
	return time.Parse(time.DateTime, value)
}

func timeNow() time.Time {
	return time.Now().UTC()
}
