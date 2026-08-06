package routesvc

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"

	"github.com/google/uuid"

	"via-backend/internal/auth"
	"via-backend/internal/logx"
)

// Store is the persistence boundary used by the route HTTP handlers.
type Store interface {
	ListRoutes(ctx context.Context, fleetID string) ([]Route, error)
	CreateRoute(ctx context.Context, route *Route) error
}

// Handler exposes route HTTP endpoints.
type Handler struct {
	store Store
}

// NewHandler creates route handlers.
func NewHandler(store Store) *Handler {
	return &Handler{store: store}
}

// Mount registers route endpoints.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.Handle("GET /api/v1/routes", auth.Require(
		auth.ActionRead,
		auth.ResourceRoute,
	)(http.HandlerFunc(h.ListRoutes)))
	mux.Handle("POST /api/v1/routes", auth.Require(
		auth.ActionWrite,
		auth.ResourceRoute,
	)(http.HandlerFunc(h.CreateRoute)))
}

// ListRoutes returns routes for the authenticated fleet.
func (h *Handler) ListRoutes(w http.ResponseWriter, r *http.Request) {
	fleetID := auth.IdentityFromContext(r.Context()).FleetID
	if fleetID == "" {
		fleetID = r.URL.Query().Get("fleet_id")
	}
	if fleetID == "" {
		writeRouteError(w, r, http.StatusBadRequest, "fleet_id_required", "fleet_id required")
		return
	}

	routes, err := h.store.ListRoutes(r.Context(), fleetID)
	if err != nil {
		if errors.Is(err, ErrRouteStoreUnavailable) {
			writeRouteError(w, r, http.StatusServiceUnavailable, "route_store_unavailable", "route service unavailable")
			return
		}
		writeRouteError(w, r, http.StatusInternalServerError, "route_list_failed", "failed to list routes")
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
		writeRouteError(w, r, http.StatusBadRequest, "fleet_id_required", "fleet_id required")
		return
	}

	var payload struct {
		Name                     string           `json:"name"`
		RouteNumber              string           `json:"route_number"`
		Description              string           `json:"description"`
		IsActive                 *bool            `json:"is_active"`
		Stops                    []routeStopInput `json:"stops"`
		TotalDistanceKm          *float64         `json:"total_distance_km"`
		EstimatedDurationMinutes *int             `json:"estimated_duration_minutes"`
	}
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&payload); err != nil {
		writeRouteError(w, r, http.StatusBadRequest, "invalid_request_body", "invalid request body")
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		writeRouteError(w, r, http.StatusBadRequest, "invalid_request_body", "invalid request body")
		return
	}

	payload.Name = strings.TrimSpace(payload.Name)
	payload.RouteNumber = strings.TrimSpace(payload.RouteNumber)
	payload.Description = strings.TrimSpace(payload.Description)
	if payload.Name == "" {
		writeRouteError(w, r, http.StatusBadRequest, "route_name_required", "name required")
		return
	}
	if payload.RouteNumber == "" {
		writeRouteError(w, r, http.StatusBadRequest, "route_number_required", "route_number required")
		return
	}
	if code, message := validateRouteStops(payload.Stops); code != "" {
		writeRouteError(w, r, http.StatusBadRequest, code, message)
		return
	}
	sort.Slice(payload.Stops, func(i, j int) bool {
		return *payload.Stops[i].StopOrder < *payload.Stops[j].StopOrder
	})

	routeID := uuid.NewString()
	isActive := true
	if payload.IsActive != nil {
		isActive = *payload.IsActive
	}
	route := &Route{
		ID:                       routeID,
		FleetID:                  fleetID,
		Name:                     payload.Name,
		RouteNumber:              payload.RouteNumber,
		Description:              payload.Description,
		IsActive:                 isActive,
		Stops:                    make([]RouteStop, len(payload.Stops)),
		TotalDistanceKm:          payload.TotalDistanceKm,
		EstimatedDurationMinutes: payload.EstimatedDurationMinutes,
	}
	stopCount := len(payload.Stops)
	for index, stop := range payload.Stops {
		kind := strings.TrimSpace(stop.Kind)
		if kind == "" {
			switch index {
			case 0:
				kind = string(RouteStopKindOrigin)
			case stopCount - 1:
				kind = string(RouteStopKindDestination)
			default:
				kind = string(RouteStopKindBoardingStop)
			}
		}

		allowsBoarding := true
		if stop.AllowsBoarding != nil {
			allowsBoarding = *stop.AllowsBoarding
		} else if kind == string(RouteStopKindDestination) {
			allowsBoarding = false
		}
		allowsAlighting := true
		if stop.AllowsAlighting != nil {
			allowsAlighting = *stop.AllowsAlighting
		} else if kind == string(RouteStopKindOrigin) {
			allowsAlighting = false
		}

		route.Stops[index] = RouteStop{
			ID:                        uuid.NewString(),
			RouteID:                   route.ID,
			Name:                      strings.TrimSpace(stop.Name),
			StopOrder:                 *stop.StopOrder,
			Kind:                      kind,
			AllowsBoarding:            allowsBoarding,
			AllowsAlighting:           allowsAlighting,
			Latitude:                  stop.Latitude,
			Longitude:                 stop.Longitude,
			EstimatedMinutesFromStart: stop.EstimatedMinutesFromStart,
			IsActive:                  true,
		}
	}
	if err := h.store.CreateRoute(r.Context(), route); err != nil {
		if errors.Is(err, ErrRouteNumberConflict) {
			writeRouteError(w, r, http.StatusConflict, "route_number_conflict", "route_number already exists")
			return
		}
		if errors.Is(err, ErrRouteStoreUnavailable) {
			writeRouteError(w, r, http.StatusServiceUnavailable, "route_store_unavailable", "route service unavailable")
			return
		}
		writeRouteError(w, r, http.StatusInternalServerError, "route_create_failed", "failed to create route")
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

type routeStopInput struct {
	Name                      string   `json:"name"`
	StopOrder                 *int     `json:"stop_order"`
	Kind                      string   `json:"kind,omitempty"`
	AllowsBoarding            *bool    `json:"allows_boarding,omitempty"`
	AllowsAlighting           *bool    `json:"allows_alighting,omitempty"`
	Latitude                  *float64 `json:"latitude"`
	Longitude                 *float64 `json:"longitude"`
	EstimatedMinutesFromStart *int     `json:"estimated_minutes_from_start"`
}

func validateRouteStops(stops []routeStopInput) (code, message string) {
	if len(stops) < 2 {
		return "route_minimum_stops", "at least two stops required"
	}

	orders := make(map[int]struct{}, len(stops))
	for _, stop := range stops {
		if strings.TrimSpace(stop.Name) == "" {
			return "route_stop_name_required", "each stop requires a name"
		}
		if stop.StopOrder == nil {
			return "route_stop_order_required", "each stop requires stop_order"
		}
		if *stop.StopOrder < 0 {
			return "route_stop_order_invalid", "stop_order must be zero or greater"
		}
		if _, exists := orders[*stop.StopOrder]; exists {
			return "route_stop_order_duplicate", "stop_order values must be unique"
		}
		orders[*stop.StopOrder] = struct{}{}

		if (stop.Latitude == nil) != (stop.Longitude == nil) {
			return "route_stop_coordinates_invalid", "latitude and longitude must be provided together"
		}
		if stop.Latitude != nil && (*stop.Latitude < -90 || *stop.Latitude > 90 || *stop.Longitude < -180 || *stop.Longitude > 180) {
			return "route_stop_coordinates_invalid", "stop coordinates are outside valid ranges"
		}
		if stop.EstimatedMinutesFromStart != nil && *stop.EstimatedMinutesFromStart < 0 {
			return "route_stop_estimate_invalid", "estimated_minutes_from_start must be zero or greater"
		}
	}
	return "", ""
}

func writeRouteError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeJSON(w, status, map[string]string{
		"error":      message,
		"code":       code,
		"request_id": logx.RequestID(r.Context()),
	})
}
