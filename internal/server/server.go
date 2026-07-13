// Package server wires the HTTP router, middleware stack, and graceful
// shutdown. It does not know about specific business logic – it receives
// ready-made handlers.
package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"via-backend/internal/apispec"
	"via-backend/internal/appcache"
	"via-backend/internal/auth"
	"via-backend/internal/authsvc"
	"via-backend/internal/cache"
	calendarssvc "via-backend/internal/calendarssvc"
	"via-backend/internal/config"
	crewsvc "via-backend/internal/crewsvc"
	"via-backend/internal/fleetsvc"
	maintenancesvc "via-backend/internal/maintenancesvc"
	vehiclelogssvc "via-backend/internal/vehiclelogssvc"
	"via-backend/internal/handler"
	vehicledocssvc "via-backend/internal/vehicledocssvc"
	"via-backend/internal/messaging"
	"via-backend/internal/middleware"
	"via-backend/internal/notifysvc"
	"via-backend/internal/opsvc"
	"via-backend/internal/requestsvc"
	"via-backend/internal/routesvc"
	runssvc "via-backend/internal/runssvc"
	viasentry "via-backend/internal/sentry"
	"via-backend/internal/service"
	"via-backend/internal/servicesvc"
	"via-backend/internal/subsvc"
	"via-backend/internal/tenantsvc"
	"via-backend/internal/tracing"
)

// Server is the top-level HTTP server with all dependencies wired.
type Server struct {
	httpServer *http.Server
}

// New builds and returns a ready-to-start Server.
func New(
	cfg config.Config,
	gpsSvc *service.GPSService,
	eventSvc *service.EventService,
	broker *messaging.Broker,
	gpsCache *cache.GPSCache,
	appCache *appcache.Cache,
	authCfg auth.MiddlewareConfig,
	authHandler *authsvc.Handler,
	tenantHandler *tenantsvc.Handler,
	tenantPolicy *tenantsvc.Policy,
	fleetStore fleetsvc.FleetStore,
	fleetHandler *fleetsvc.Handler,
	notifyHandler *notifysvc.Handler,
	opsHandler *opsvc.Handler,
	requestHandler *requestsvc.Handler,
	routesHandler *routesvc.Handler,
	servicesHandler *servicesvc.Handler,
	runsHandler *runssvc.Handler,
	calendarsHandler *calendarssvc.Handler,
	crewHandler *crewsvc.Handler,
	vehicleLogsHandler *vehiclelogssvc.Handler,
	maintenanceHandler *maintenancesvc.Handler,
	vehicleDocsHandler *vehicledocssvc.Handler,
	subHandler *subsvc.Handler,
) *Server {
	mux := http.NewServeMux()

	// --- Public / health routes (no auth required) ---
	mux.HandleFunc("/healthz", handler.Health())
	mux.HandleFunc("/debug/cache/stats", appcache.StatsHandler(appCache))
	mux.HandleFunc("GET /openapi.yaml", apispec.YAML())
	mux.HandleFunc("GET /docs", apispec.Docs())

	// --- Legacy API routes (GPS, trip, events, websocket) ---
	mux.HandleFunc("/v1/gps/update", handler.GPSIngest(gpsSvc, tenantPolicy, fleetStore))
	mux.HandleFunc("/v1/trip/start", handler.TripStart(eventSvc, tenantPolicy, fleetStore))
	mux.HandleFunc("/v1/events/publish", handler.EventPublish(eventSvc, tenantPolicy, fleetStore))
	mux.HandleFunc("/ws", handler.WSFanout(broker, gpsCache, cfg, tenantPolicy, opsHandlerStore(opsHandler)))
	mux.HandleFunc("GET /api/v1/vehicles/{id}/stream", handler.WSFanout(broker, gpsCache, cfg, tenantPolicy, opsHandlerStore(opsHandler)))

	// --- Microservice routes ---
	authHandler.Mount(mux)
	tenantHandler.Mount(mux)
	fleetHandler.Mount(mux)
	notifyHandler.Mount(mux)
	opsHandler.Mount(mux)
	requestHandler.Mount(mux)
	if routesHandler != nil {
		routesHandler.Mount(mux)
	}
	if servicesHandler != nil {
		servicesHandler.Mount(mux)
	}
	if runsHandler != nil {
		runsHandler.Mount(mux)
	}
	if calendarsHandler != nil {
		calendarsHandler.Mount(mux)
	}
	if crewHandler != nil {
		crewHandler.Mount(mux)
	}
	if vehicleLogsHandler != nil {
		vehicleLogsHandler.Mount(mux)
	}
	if maintenanceHandler != nil {
		maintenanceHandler.Mount(mux)
	}
	if vehicleDocsHandler != nil {
		vehicleDocsHandler.Mount(mux)
	}
	subHandler.Mount(mux)

	// Middleware stack (outermost → innermost):
	//   Recovery → Sentry → Tracing → Gzip → CORS → Logging → Auth → router
	stack := middleware.Chain(mux,
		middleware.RequestContext,
		middleware.Recovery,
		viasentry.HTTPMiddleware(),
		tracing.HTTPMiddleware(cfg.NATSName),
		middleware.Gzip,
		middleware.CORS,
		middleware.Logging,
		auth.Middleware(authCfg),
	)

	return &Server{
		httpServer: &http.Server{
			Addr:              cfg.ListenAddr,
			Handler:           stack,
			ReadHeaderTimeout: cfg.ReadHeaderTimeout,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      60 * time.Second,
			IdleTimeout:       120 * time.Second,
			MaxHeaderBytes:    1 << 16, // 64 KB
		},
	}
}

func opsHandlerStore(handler *opsvc.Handler) opsvc.Store {
	if handler == nil {
		return nil
	}
	return handler.Store()
}

// Start begins listening. It blocks until the server is shut down.
func (s *Server) Start() error {
	slog.Info("http server listening", "addr", s.httpServer.Addr)
	err := s.httpServer.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully drains connections within the given timeout.
func (s *Server) Shutdown(timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := s.httpServer.Shutdown(ctx); err != nil {
		slog.Warn("http server shutdown warning", "error", err)
	}
}
