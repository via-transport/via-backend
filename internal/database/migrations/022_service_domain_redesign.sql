-- Via Backend: Service domain redesign
-- Decouples Service from route/schedule/resources and introduces
-- Service Route Schedule as the join entity carrying time and recurrence.
-- Keeps legacy service columns for backward-compatible dual-read/write.

-- =========================================================================
-- 1. FLEET SERVICE NUMBER COUNTER
-- =========================================================================
CREATE TABLE IF NOT EXISTS fleet_service_number_counters (
    fleet_id      TEXT PRIMARY KEY REFERENCES fleet_accounts(id) ON DELETE CASCADE,
    next_number   BIGINT NOT NULL DEFAULT 1,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- =========================================================================
-- 2. SERVICES: business-owned fields + lifecycle
-- =========================================================================
ALTER TABLE services
    ADD COLUMN IF NOT EXISTS lifecycle_status TEXT NOT NULL DEFAULT 'draft',
    ADD COLUMN IF NOT EXISTS subscription_approval_mode TEXT,
    ADD COLUMN IF NOT EXISTS readiness_state TEXT,
    ADD COLUMN IF NOT EXISTS readiness_reasons JSONB NOT NULL DEFAULT '[]';

-- Route/schedule fields are deprecated at the Service level. Make them nullable
-- so a Service can be created before operational setup is complete.
ALTER TABLE services
    ALTER COLUMN route_id DROP NOT NULL,
    ALTER COLUMN start_time DROP NOT NULL,
    ALTER COLUMN active_days DROP NOT NULL,
    ALTER COLUMN effective_from DROP NOT NULL;

-- Legacy columns remain populated during rollout so existing consumers can
-- continue to read them until all clients migrate.
CREATE INDEX IF NOT EXISTS idx_services_fleet_lifecycle ON services (fleet_id, lifecycle_status);

-- =========================================================================
-- 3. SERVICE ROUTE SCHEDULES (Service <-> Route join with time/recurrence)
-- =========================================================================
CREATE TABLE IF NOT EXISTS service_route_schedules (
    id                 TEXT PRIMARY KEY,
    service_id         TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
    route_id           TEXT NOT NULL REFERENCES routes(id),
    fleet_id           TEXT NOT NULL REFERENCES fleet_accounts(id) ON DELETE CASCADE,
    label              TEXT NOT NULL DEFAULT '',
    start_time         TIME NOT NULL,
    end_time           TIME,
    active_days        INT[] NOT NULL DEFAULT '{1,2,3,4,5}',
    effective_from     DATE NOT NULL DEFAULT CURRENT_DATE,
    effective_until    DATE,
    display_order      INT NOT NULL DEFAULT 0,
    is_active          BOOLEAN NOT NULL DEFAULT true,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_service_route_schedules_service ON service_route_schedules (service_id, is_active, display_order);
CREATE INDEX IF NOT EXISTS idx_service_route_schedules_route ON service_route_schedules (route_id);
CREATE INDEX IF NOT EXISTS idx_service_route_schedules_fleet ON service_route_schedules (fleet_id);

-- Same Route may be attached many times to the same Service with different
-- schedules. Guard against truly duplicate schedules by route + time + days + range.
CREATE UNIQUE INDEX IF NOT EXISTS idx_service_route_schedules_unique_shape
    ON service_route_schedules (service_id, route_id, start_time, active_days, effective_from, COALESCE(effective_until, '9999-12-31'))
    WHERE is_active = true;

-- =========================================================================
-- 4. ROUTE STOP KIND + BOARDING POLICY
-- =========================================================================
ALTER TABLE route_stops
    ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'boarding_stop',
    ADD COLUMN IF NOT EXISTS allows_boarding BOOLEAN NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS allows_alighting BOOLEAN NOT NULL DEFAULT true;

-- =========================================================================
-- 5. SERVICE RUNS: reference schedule source
-- =========================================================================
ALTER TABLE service_runs
    ADD COLUMN IF NOT EXISTS service_route_schedule_id TEXT REFERENCES service_route_schedules(id);

CREATE INDEX IF NOT EXISTS idx_service_runs_schedule ON service_runs (service_route_schedule_id);
