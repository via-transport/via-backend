-- Via Backend: Routes, Services, Crew, Calendars & Vehicle Documents
-- Adds operational scheduling tables while leaving legacy vehicle columns
-- (current_route_id, driver_id, driver_name, driver_phone) in place for
-- backward compatibility. Those columns will be removed in a later migration.

-- =========================================================================
-- 1. ROUTES (path library)
-- =========================================================================
CREATE TABLE IF NOT EXISTS routes (
    id                       TEXT PRIMARY KEY,
    fleet_id                 TEXT NOT NULL REFERENCES fleet_accounts(id) ON DELETE CASCADE,
    name                     TEXT NOT NULL,
    route_number             TEXT NOT NULL,
    description              TEXT NOT NULL DEFAULT '',
    is_active                BOOLEAN NOT NULL DEFAULT true,
    total_distance_km        DECIMAL(10,2),
    estimated_duration_minutes INT,
    created_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_routes_fleet_active ON routes (fleet_id, is_active);
CREATE UNIQUE INDEX IF NOT EXISTS idx_routes_fleet_number ON routes (fleet_id, route_number);

-- =========================================================================
-- 2. ROUTE STOPS
-- =========================================================================
CREATE TABLE IF NOT EXISTS route_stops (
    id                           TEXT PRIMARY KEY,
    route_id                     TEXT NOT NULL REFERENCES routes(id) ON DELETE CASCADE,
    name                         TEXT NOT NULL,
    stop_order                   INT NOT NULL,
    latitude                     DOUBLE PRECISION,
    longitude                    DOUBLE PRECISION,
    estimated_minutes_from_start INT,
    is_active                    BOOLEAN NOT NULL DEFAULT true,
    created_at                   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_route_stops_order ON route_stops (route_id, stop_order);
CREATE INDEX IF NOT EXISTS idx_route_stops_route ON route_stops (route_id, is_active);

-- =========================================================================
-- 3. CALENDARS & HOLIDAYS
-- =========================================================================
CREATE TABLE IF NOT EXISTS calendars (
    id            TEXT PRIMARY KEY,
    fleet_id      TEXT REFERENCES fleet_accounts(id) ON DELETE CASCADE, -- NULL = system defaults
    name          TEXT NOT NULL,
    country_code  TEXT,
    is_default    BOOLEAN NOT NULL DEFAULT false,
    is_system     BOOLEAN NOT NULL DEFAULT false,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_calendars_fleet ON calendars (fleet_id);

CREATE TABLE IF NOT EXISTS calendar_days (
    id            TEXT PRIMARY KEY,
    calendar_id   TEXT NOT NULL REFERENCES calendars(id) ON DELETE CASCADE,
    date          DATE NOT NULL,
    day_type      TEXT NOT NULL DEFAULT 'holiday', -- holiday | working | reduced_service
    label         TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_calendar_days_date ON calendar_days (calendar_id, date);

-- =========================================================================
-- 4. SERVICES (recurring scheduled runs)
-- =========================================================================
CREATE TABLE IF NOT EXISTS services (
    id                 TEXT PRIMARY KEY,
    fleet_id           TEXT NOT NULL REFERENCES fleet_accounts(id) ON DELETE CASCADE,
    route_id           TEXT NOT NULL REFERENCES routes(id),
    calendar_id        TEXT REFERENCES calendars(id),
    name               TEXT NOT NULL,
    service_number     TEXT NOT NULL,
    description        TEXT NOT NULL DEFAULT '',
    start_time         TIME NOT NULL,
    end_time           TIME,
    active_days        INT[] NOT NULL DEFAULT '{1,2,3,4,5}',
    is_active          BOOLEAN NOT NULL DEFAULT true,
    effective_from     DATE NOT NULL DEFAULT CURRENT_DATE,
    effective_until    DATE,
    default_vehicle_id TEXT REFERENCES vehicles(id),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_services_fleet_route ON services (fleet_id, route_id);
CREATE INDEX IF NOT EXISTS idx_services_fleet_active ON services (fleet_id, is_active);

-- =========================================================================
-- 5. SERVICE DEFAULT CREW
-- =========================================================================
CREATE TABLE IF NOT EXISTS service_default_crew (
    id                TEXT PRIMARY KEY,
    service_id        TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
    role              TEXT NOT NULL DEFAULT 'driver', -- driver | conductor | helper | custom
    driver_profile_id TEXT NOT NULL REFERENCES driver_profiles(id) ON DELETE CASCADE,
    priority          INT NOT NULL DEFAULT 0,
    is_active         BOOLEAN NOT NULL DEFAULT true,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_service_default_crew_service_role
    ON service_default_crew (service_id, role, driver_profile_id);

-- =========================================================================
-- 6. SERVICE RUNS (generated daily instances)
-- =========================================================================
CREATE TABLE IF NOT EXISTS service_runs (
    id              TEXT PRIMARY KEY,
    service_id      TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
    fleet_id        TEXT NOT NULL REFERENCES fleet_accounts(id) ON DELETE CASCADE,
    route_id        TEXT NOT NULL REFERENCES routes(id),
    run_date        DATE NOT NULL,
    scheduled_start TIMESTAMPTZ,
    scheduled_end   TIMESTAMPTZ,
    status          TEXT NOT NULL DEFAULT 'scheduled', -- scheduled | active | completed | cancelled | no_service
    cancellation_reason TEXT,
    override_note   TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_service_runs_service_date ON service_runs (service_id, run_date);
CREATE INDEX IF NOT EXISTS idx_service_runs_fleet_date ON service_runs (fleet_id, run_date);

-- =========================================================================
-- 7. SERVICE RUN CREW (actual daily assignments)
-- =========================================================================
CREATE TABLE IF NOT EXISTS service_run_crew (
    id                TEXT PRIMARY KEY,
    service_run_id    TEXT NOT NULL REFERENCES service_runs(id) ON DELETE CASCADE,
    driver_profile_id TEXT NOT NULL REFERENCES driver_profiles(id) ON DELETE CASCADE,
    vehicle_id        TEXT NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    role              TEXT NOT NULL DEFAULT 'driver',
    is_primary        BOOLEAN NOT NULL DEFAULT true,
    assigned_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    assigned_by_user_id TEXT NOT NULL REFERENCES users(id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_service_run_crew_primary
    ON service_run_crew (service_run_id, role) WHERE is_primary = true;
CREATE INDEX IF NOT EXISTS idx_service_run_crew_run ON service_run_crew (service_run_id);
CREATE INDEX IF NOT EXISTS idx_service_run_crew_driver ON service_run_crew (driver_profile_id);
CREATE INDEX IF NOT EXISTS idx_service_run_crew_vehicle ON service_run_crew (vehicle_id);

-- =========================================================================
-- 8. VEHICLE-DRIVER PERMISSIONS
-- =========================================================================
CREATE TABLE IF NOT EXISTS vehicle_driver_permissions (
    id                TEXT PRIMARY KEY,
    vehicle_id        TEXT NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    driver_profile_id TEXT NOT NULL REFERENCES driver_profiles(id) ON DELETE CASCADE,
    granted_by_user_id TEXT NOT NULL REFERENCES users(id),
    granted_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    is_active         BOOLEAN NOT NULL DEFAULT true
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_vdp_vehicle_driver
    ON vehicle_driver_permissions (vehicle_id, driver_profile_id);

-- =========================================================================
-- 9. SUBSCRIPTIONS -> SERVICES
-- =========================================================================
ALTER TABLE subscriptions
ADD COLUMN IF NOT EXISTS service_id TEXT REFERENCES services(id);

CREATE INDEX IF NOT EXISTS idx_subscriptions_service_id
    ON subscriptions (service_id) WHERE service_id IS NOT NULL;

-- =========================================================================
-- 10. VEHICLE DOCUMENTS
-- =========================================================================
CREATE TABLE IF NOT EXISTS vehicle_documents (
    id                TEXT PRIMARY KEY,
    vehicle_id        TEXT REFERENCES vehicles(id) ON DELETE CASCADE,
    driver_profile_id TEXT REFERENCES driver_profiles(id) ON DELETE CASCADE,
    document_type     TEXT NOT NULL, -- emission_certificate | revenue_license | insurance | driver_license | other
    title             TEXT NOT NULL,
    file_url          TEXT NOT NULL,
    issued_at         DATE,
    expires_at        DATE,
    online_url        TEXT,
    is_active         BOOLEAN NOT NULL DEFAULT true,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_vehicle_documents_vehicle ON vehicle_documents (vehicle_id);
CREATE INDEX IF NOT EXISTS idx_vehicle_documents_expiry ON vehicle_documents (expires_at) WHERE is_active = true;

-- =========================================================================
-- 11. VEHICLE ODOMETER READINGS
-- =========================================================================
CREATE TABLE IF NOT EXISTS vehicle_odometer_readings (
    id                  TEXT PRIMARY KEY,
    vehicle_id          TEXT NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    read_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    kilometers          DECIMAL(12,2) NOT NULL,
    source              TEXT NOT NULL DEFAULT 'manual', -- manual | gps | odb
    recorded_by_user_id TEXT NOT NULL REFERENCES users(id)
);

CREATE INDEX IF NOT EXISTS idx_vehicle_odometer_vehicle ON vehicle_odometer_readings (vehicle_id, read_at DESC);

-- =========================================================================
-- 12. FUEL LOGS
-- =========================================================================
CREATE TABLE IF NOT EXISTS fuel_logs (
    id              TEXT PRIMARY KEY,
    vehicle_id      TEXT NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    service_run_id  TEXT REFERENCES service_runs(id),
    filled_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    liters          DECIMAL(8,2) NOT NULL,
    cost            DECIMAL(12,2),
    currency        TEXT NOT NULL DEFAULT 'LKR',
    odometer_km     DECIMAL(12,2),
    station_name    TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_fuel_logs_vehicle ON fuel_logs (vehicle_id, filled_at DESC);

-- =========================================================================
-- 13. MAINTENANCE REMINDERS
-- =========================================================================
CREATE TABLE IF NOT EXISTS maintenance_reminders (
    id              TEXT PRIMARY KEY,
    vehicle_id      TEXT NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    reminder_type   TEXT NOT NULL, -- oil_change | tire_replacement | brake_pads | general_service | emission_test | insurance_renewal
    interval_km     INT,
    interval_months INT,
    last_done_km    DECIMAL(12,2),
    last_done_at    DATE,
    due_km          DECIMAL(12,2),
    due_at          DATE,
    status          TEXT NOT NULL DEFAULT 'upcoming', -- upcoming | due | overdue | done
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_maintenance_vehicle_status ON maintenance_reminders (vehicle_id, status);

-- =========================================================================
-- 14. VEHICLE MONTHLY REPORTS (schema-ready, not yet populated)
-- =========================================================================
CREATE TABLE IF NOT EXISTS vehicle_monthly_reports (
    id                 TEXT PRIMARY KEY,
    vehicle_id         TEXT NOT NULL REFERENCES vehicles(id) ON DELETE CASCADE,
    year               INT NOT NULL,
    month              INT NOT NULL,
    start_km           DECIMAL(12,2),
    end_km             DECIMAL(12,2),
    total_km           DECIMAL(12,2),
    fuel_liters        DECIMAL(10,2),
    fuel_cost          DECIMAL(12,2),
    service_runs_count INT,
    generated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (vehicle_id, year, month)
);
