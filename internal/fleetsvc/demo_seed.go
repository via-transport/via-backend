package fleetsvc

import (
	"context"
	"time"
)

const (
	// Demo fleet ID - matches the test-fleet used by admin app
	demoFleetID = "test-fleet"

	// Driver IDs
	demoDriver1 = "drv_001"
	demoDriver2 = "drv_002"
	demoDriver3 = "drv_003"
	demoDriver4 = "drv_004"
	demoDriver5 = "drv_005"

	// Vehicle IDs
	demoVehicle1 = "veh_001"
	demoVehicle2 = "veh_002"
	demoVehicle3 = "veh_003"
	demoVehicle4 = "veh_004"
	demoVehicle5 = "veh_005"
	demoVehicle6 = "veh_006"

	// Vehicle 1 - MX-4821, Elena Marín
	vehicle1RegNo      = "MX-4821"
	vehicle1Type       = "bus"
	vehicle1Service    = "school_transport"
	vehicle1Status     = "on_time"
	vehicle1StatusNote = "Running on schedule"
	vehicle1RouteID    = "Av. Reforma 210"
	vehicle1Nickname   = "Sprinter 314"
	driver1Name        = "Elena Marín"
	driver1Phone       = "+94 77 111 2233"

	// Vehicle 2 - MX-7710, Carlos Rodríguez (breakdown)
	vehicle2RegNo      = "MX-7710"
	vehicle2Type       = "bus"
	vehicle2Service    = "corporate_shuttle"
	vehicle2Status     = "breakdown"
	vehicle2StatusNote = "In maintenance"
	vehicle2RouteID    = "Central Workshop"
	vehicle2Nickname   = "TransMilenio 42"
	driver2Name        = "Carlos Rodríguez"
	driver2Phone       = "+94 76 112 4400"

	// Vehicle 3 - MX-3392, Ana Gómez
	vehicle3RegNo      = "MX-3392"
	vehicle3Type       = "bus"
	vehicle3Service    = "school_transport"
	vehicle3Status     = "en_route"
	vehicle3StatusNote = "On time"
	vehicle3RouteID    = "Calle 100"
	vehicle3Nickname   = "Express 7"
	driver3Name        = "Ana Gómez"
	driver3Phone       = "+94 72 333 4455"

	// Vehicle 4 - MX-1105, Luis Hernández (delayed)
	vehicle4RegNo      = "MX-1105"
	vehicle4Type       = "van"
	vehicle4Service    = "corporate_shuttle"
	vehicle4Status     = "delayed"
	vehicle4StatusNote = "Traffic delay"
	vehicle4RouteID    = "Zona T"
	vehicle4Nickname   = "City Link"
	driver4Name        = "Luis Hernández"
	driver4Phone       = "+94 71 555 6677"

	// Vehicle 5 - MX-9920, María López
	vehicle5RegNo      = "MX-9920"
	vehicle5Type       = "bus"
	vehicle5Service    = "school_transport"
	vehicle5Status     = "on_time"
	vehicle5StatusNote = "All systems normal"
	vehicle5RouteID    = "Suba Centro"
	vehicle5Nickname   = "Route Master"
	driver5Name        = "María López"
	driver5Phone       = "+94 75 888 9900"

	// Vehicle 6 - MX-5544, Depot One (out of service, no driver)
	vehicle6RegNo      = "MX-5544"
	vehicle6Type       = "van"
	vehicle6Service    = "corporate_shuttle"
	vehicle6Status     = "out_of_service"
	vehicle6StatusNote = "Awaiting maintenance"
	vehicle6RouteID    = ""
	vehicle6Nickname   = "Depot One"
)

// EnsureDemoFleet provisions a stable demo fleet in the backend so all apps
// can point at the same shared records instead of local-only mock data.
func EnsureDemoFleet(ctx context.Context, store FleetStore, fleetID string) error {
	if fleetID == "" {
		return nil
	}

	now := time.Now().UTC()

	// Create demo drivers
	if _, err := ensureDemoDriver(ctx, store, fleetID, demoDriver1, driver1Name, now); err != nil {
		return err
	}
	if _, err := ensureDemoDriver(ctx, store, fleetID, demoDriver2, driver2Name, now); err != nil {
		return err
	}
	if _, err := ensureDemoDriver(ctx, store, fleetID, demoDriver3, driver3Name, now); err != nil {
		return err
	}
	if _, err := ensureDemoDriver(ctx, store, fleetID, demoDriver4, driver4Name, now); err != nil {
		return err
	}
	if _, err := ensureDemoDriver(ctx, store, fleetID, demoDriver5, driver5Name, now); err != nil {
		return err
	}

	// Create demo vehicles
	if err := ensureDemoVehicle(ctx, store, fleetID, demoVehicle1, vehicle1RegNo, vehicle1Type, vehicle1Service,
		vehicle1Status, vehicle1StatusNote, vehicle1RouteID, vehicle1Nickname, demoDriver1, driver1Name, driver1Phone, now); err != nil {
		return err
	}
	if err := ensureDemoVehicle(ctx, store, fleetID, demoVehicle2, vehicle2RegNo, vehicle2Type, vehicle2Service,
		vehicle2Status, vehicle2StatusNote, vehicle2RouteID, vehicle2Nickname, demoDriver2, driver2Name, driver2Phone, now); err != nil {
		return err
	}
	if err := ensureDemoVehicle(ctx, store, fleetID, demoVehicle3, vehicle3RegNo, vehicle3Type, vehicle3Service,
		vehicle3Status, vehicle3StatusNote, vehicle3RouteID, vehicle3Nickname, demoDriver3, driver3Name, driver3Phone, now); err != nil {
		return err
	}
	if err := ensureDemoVehicle(ctx, store, fleetID, demoVehicle4, vehicle4RegNo, vehicle4Type, vehicle4Service,
		vehicle4Status, vehicle4StatusNote, vehicle4RouteID, vehicle4Nickname, demoDriver4, driver4Name, driver4Phone, now); err != nil {
		return err
	}
	if err := ensureDemoVehicle(ctx, store, fleetID, demoVehicle5, vehicle5RegNo, vehicle5Type, vehicle5Service,
		vehicle5Status, vehicle5StatusNote, vehicle5RouteID, vehicle5Nickname, demoDriver5, driver5Name, driver5Phone, now); err != nil {
		return err
	}
	if err := ensureDemoVehicle(ctx, store, fleetID, demoVehicle6, vehicle6RegNo, vehicle6Type, vehicle6Service,
		vehicle6Status, vehicle6StatusNote, vehicle6RouteID, vehicle6Nickname, "", "", "", now); err != nil {
		return err
	}

	return pruneDemoFleetEntities(ctx, store, fleetID)
}

func ensureDemoDriver(
	ctx context.Context,
	store FleetStore,
	fleetID string,
	driverID string,
	driverName string,
	now time.Time,
) (*Driver, error) {
	driver, err := store.GetDriver(ctx, fleetID, driverID)
	if err != nil {
		driver = &Driver{
			ID:                 driverID,
			FullName:           driverName,
			FleetID:            fleetID,
			AssignedVehicleIDs: []string{},
			IsActive:           true,
			CreatedAt:          now,
			UpdatedAt:          now,
		}
		if err := store.PutDriver(ctx, driver); err != nil {
			return nil, err
		}
		return driver, nil
	}

	changed := false
	if driver.FullName != driverName {
		driver.FullName = driverName
		changed = true
	}
	if !driver.IsActive {
		driver.IsActive = true
		changed = true
	}

	if changed {
		if driver.CreatedAt.IsZero() {
			driver.CreatedAt = now
		}
		driver.UpdatedAt = now
		if err := store.PutDriver(ctx, driver); err != nil {
			return nil, err
		}
	}

	return driver, nil
}

func ensureDemoVehicle(
	ctx context.Context,
	store FleetStore,
	fleetID string,
	vehicleID string,
	regNo string,
	vehicleType string,
	serviceType string,
	status string,
	statusNote string,
	routeID string,
	nickname string,
	driverID string,
	driverName string,
	driverPhone string,
	now time.Time,
) error {
	vehicle, err := store.GetVehicle(ctx, fleetID, vehicleID)
	if err != nil {
		// Determine capacity based on vehicle type
		capacity := 45
		if vehicleType == "van" {
			capacity = 18
		}

		// Determine location based on vehicle status
		var lat, lng, heading, speed float64
		lat, lng, heading, speed = 6.9271, 79.8612, 90, 35
		if status == "breakdown" || status == "out_of_service" {
			lat, lng, heading, speed = 6.9102, 79.8848, 180, 0
		} else if status == "delayed" {
			lat, lng, heading, speed = 6.9150, 79.8700, 270, 15
		}

		vehicle = &Vehicle{
			ID:                 vehicleID,
			RegistrationNumber: regNo,
			Type:               vehicleType,
			ServiceType:        serviceType,
			IsActive:           true,
			Status:             status,
			StatusMessage:      statusNote,
			CurrentRouteID:     routeID,
			DriverID:           driverID,
			DriverName:         driverName,
			DriverPhone:        driverPhone,
			FleetID:            fleetID,
			Capacity:           capacity,
			CurrentLocation: &VehicleLocation{
				Latitude:  lat,
				Longitude: lng,
				Heading:   heading,
				Speed:     speed,
				Timestamp: now,
			},
			LastUpdated: now,
			CreatedAt:   now,
		}
		return store.PutVehicle(ctx, vehicle)
	}

	changed := false
	if vehicle.RegistrationNumber != regNo {
		vehicle.RegistrationNumber = regNo
		changed = true
	}
	if vehicle.Type != vehicleType {
		vehicle.Type = vehicleType
		changed = true
	}
	if vehicle.ServiceType != serviceType {
		vehicle.ServiceType = serviceType
		changed = true
	}
	if vehicle.Status != status {
		vehicle.Status = status
		changed = true
	}
	if vehicle.StatusMessage != statusNote {
		vehicle.StatusMessage = statusNote
		changed = true
	}
	if vehicle.CurrentRouteID != routeID {
		vehicle.CurrentRouteID = routeID
		changed = true
	}
	if vehicle.DriverID != driverID {
		vehicle.DriverID = driverID
		changed = true
	}
	if vehicle.DriverName != driverName {
		vehicle.DriverName = driverName
		changed = true
	}
	if vehicle.DriverPhone != driverPhone {
		vehicle.DriverPhone = driverPhone
		changed = true
	}
	if !vehicle.IsActive {
		vehicle.IsActive = true
		changed = true
	}

	if changed {
		if vehicle.CreatedAt.IsZero() {
			vehicle.CreatedAt = now
		}
		vehicle.LastUpdated = now
		return store.PutVehicle(ctx, vehicle)
	}

	return nil
}

func shouldNormalizeServiceType(current, desired string, aliases ...string) bool {
	if current == desired {
		return false
	}
	if current == "" {
		return true
	}
	for _, alias := range aliases {
		if current == alias {
			return true
		}
	}
	return false
}

func pruneDemoFleetEntities(
	ctx context.Context,
	store FleetStore,
	fleetID string,
) error {
	vehicles, err := store.ListVehicles(ctx, fleetID)
	if err == nil {
		for _, vehicle := range vehicles {
			if vehicle.ID == demoVehicle1 || vehicle.ID == demoVehicle2 ||
				vehicle.ID == demoVehicle3 || vehicle.ID == demoVehicle4 ||
				vehicle.ID == demoVehicle5 || vehicle.ID == demoVehicle6 {
				continue
			}
			if err := store.DeleteVehicle(ctx, fleetID, vehicle.ID); err != nil {
				return err
			}
		}
	}

	drivers, err := store.ListDrivers(ctx, fleetID)
	if err == nil {
		for _, driver := range drivers {
			if driver.ID == demoDriver1 || driver.ID == demoDriver2 ||
				driver.ID == demoDriver3 || driver.ID == demoDriver4 ||
				driver.ID == demoDriver5 {
				continue
			}
			if err := store.DeleteDriver(ctx, fleetID, driver.ID); err != nil {
				return err
			}
		}
	}

	return nil
}
