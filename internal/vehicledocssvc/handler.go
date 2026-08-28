// Package vehicledocssvc provides HTTP handlers for vehicle documents.
package vehicledocssvc

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"

	"via-backend/internal/auth"
)

// Handler exposes vehicle document HTTP endpoints.
type Handler struct {
	store *PGStore
}

// NewHandler creates vehicle document handlers.
func NewHandler(store *PGStore) *Handler {
	return &Handler{store: store}
}

// Mount registers vehicle document endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/vehicles/{id}/documents", h.ListDocuments)
	mux.HandleFunc("POST /api/v1/vehicles/{id}/documents", h.CreateDocument)
}

// ListDocuments returns active documents for a vehicle.
func (h *Handler) ListDocuments(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	docs, err := h.store.ListDocuments(r.Context(), fleetID, vehicleID)
	if err != nil {
		log.Printf("[vehicledocssvc] list documents: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list documents")
		return
	}

	writeJSON(w, http.StatusOK, docs)
}

// CreateDocument creates a new document for a vehicle.
func (h *Handler) CreateDocument(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeError(w, http.StatusBadRequest, "fleet_id required")
		return
	}

	vehicleID := r.PathValue("id")
	if vehicleID == "" {
		writeError(w, http.StatusBadRequest, "vehicle id required")
		return
	}

	var payload struct {
		ID           string  `json:"id"`
		DocumentType string  `json:"document_type"`
		Title        string  `json:"title"`
		FileURL      string  `json:"file_url"`
		IssuedAt     *string `json:"issued_at"`
		ExpiresAt    *string `json:"expires_at"`
		OnlineURL    *string `json:"online_url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if payload.Title == "" || payload.FileURL == "" {
		writeError(w, http.StatusBadRequest, "title and file_url required")
		return
	}
	if payload.DocumentType == "" {
		payload.DocumentType = string(Other)
	}

	docID := payload.ID
	if docID == "" {
		docID = uuid.NewString()
	}
	doc := &VehicleDocument{
		ID:           docID,
		VehicleID:    &vehicleID,
		DocumentType: payload.DocumentType,
		Title:        payload.Title,
		FileURL:      payload.FileURL,
		IssuedAt:     payload.IssuedAt,
		ExpiresAt:    payload.ExpiresAt,
		OnlineURL:    payload.OnlineURL,
	}
	if err := h.store.CreateDocument(r.Context(), doc); err != nil {
		log.Printf("[vehicledocssvc] create document: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create document")
		return
	}

	writeJSON(w, http.StatusCreated, doc)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("[vehicledocssvc] write json: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}
