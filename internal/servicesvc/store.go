package servicesvc

import "context"

// Store is the persistence boundary used by the service HTTP handlers.
type Store interface {
	ListServices(ctx context.Context, fleetID string) ([]Service, error)
	GetService(ctx context.Context, serviceID string) (*Service, error)
	CreateService(ctx context.Context, svc *Service) error
	UpdateService(ctx context.Context, serviceID string, req UpdateServiceRequest) (*Service, error)
	DeleteService(ctx context.Context, serviceID string) error
	NextServiceNumber(ctx context.Context, fleetID string) (string, error)

	ListServiceRouteSchedules(ctx context.Context, serviceID string) ([]ServiceRouteSchedule, error)
	GetServiceRouteSchedule(ctx context.Context, scheduleID string) (*ServiceRouteSchedule, error)
	CreateServiceRouteSchedule(ctx context.Context, serviceID, fleetID string, req CreateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error)
	UpdateServiceRouteSchedule(ctx context.Context, scheduleID string, req UpdateServiceRouteScheduleRequest) (*ServiceRouteSchedule, error)
	DeleteServiceRouteSchedule(ctx context.Context, scheduleID string) error
}
