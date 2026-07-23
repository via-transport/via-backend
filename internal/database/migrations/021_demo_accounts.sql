-- Via Backend: Demo login accounts
-- TODO(demo-cleanup): Remove this migration before production launch.
-- These accounts exist only for client demos and QA. They use predictable
-- credentials (email / password) so all three Flutter apps can pre-fill their
-- login forms and sign in with one tap.
--
-- Accounts seeded here:
--   Owner:     demo.owner@via.local  / Demo@123456
--   Driver:    demo.driver@via.local / Demo@123456
--   Passenger: demo.passenger@via.local / Demo@123456
--
-- The fleet_id matches VIA_FLEET_ID default in production.env. The password
-- hash below is bcrypt of "Demo@123456" generated once so it is stable across
-- fresh deployments.

-- =========================================================================
-- 1. DEMO FLEET ACCOUNT
-- =========================================================================
INSERT INTO fleet_accounts (id, name, plan_type, subscription_status,
                            vehicle_limit, passenger_limit, driver_limit,
                            created_at, updated_at)
VALUES ('school-west',
        'Via Demo Fleet',
        'TRIAL',
        'TRIAL',
        100,
        1000,
        50,
        now(),
        now())
ON CONFLICT (id) DO UPDATE SET
    name        = EXCLUDED.name,
    updated_at  = EXCLUDED.updated_at;

-- =========================================================================
-- 2. DEMO USERS
-- =========================================================================
INSERT INTO users (id, email, password_hash, display_name, phone, role,
                   fleet_id, is_active, created_at, updated_at, last_login_at)
VALUES
    ('owner_demo_001',
     'demo.owner@via.local',
     '$2b$12$Kh8B7JxSS0juHBjMjnDIm.r560Upamt/vy3MqP4Y8iA6QrMwxLfhi',
     'Nimal Perera',
     '+94771112233',
     'owner',
     'school-west',
     true,
     now(),
     now(),
     now()),
    ('drv_001',
     'demo.driver@via.local',
     '$2b$12$Kh8B7JxSS0juHBjMjnDIm.r560Upamt/vy3MqP4Y8iA6QrMwxLfhi',
     'Kamal Perera Prime',
     '+94770001122',
     'driver',
     'school-west',
     true,
     now(),
     now(),
     now()),
    ('psg_demo_001',
     'demo.passenger@via.local',
     '$2b$12$Kh8B7JxSS0juHBjMjnDIm.r560Upamt/vy3MqP4Y8iA6QrMwxLfhi',
     'Ayesha Perera',
     '+94775551188',
     'passenger',
     'school-west',
     true,
     now(),
     now(),
     now())
ON CONFLICT (email) DO UPDATE SET
    password_hash = EXCLUDED.password_hash,
    display_name  = EXCLUDED.display_name,
    phone         = EXCLUDED.phone,
    role          = EXCLUDED.role,
    fleet_id      = EXCLUDED.fleet_id,
    is_active     = EXCLUDED.is_active,
    updated_at    = EXCLUDED.updated_at;

-- =========================================================================
-- 3. FLEET MEMBERSHIPS
-- =========================================================================
INSERT INTO fleet_memberships (user_id, fleet_account_id, role, created_at, updated_at)
SELECT id, fleet_id, role, created_at, updated_at
FROM users
WHERE email IN ('demo.owner@via.local',
                'demo.driver@via.local',
                'demo.passenger@via.local')
ON CONFLICT (user_id, fleet_account_id) DO UPDATE SET
    role       = EXCLUDED.role,
    updated_at = EXCLUDED.updated_at;
