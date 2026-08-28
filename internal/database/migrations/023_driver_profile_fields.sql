-- Expand driver_profiles to hold the richer operational profile used by the
-- owner/admin Flutter app (license, district, rating, experience, health/safety,
-- personal info and contact details).

ALTER TABLE driver_profiles
    ADD COLUMN IF NOT EXISTS photo_url TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS license_number TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS license_expiry TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS district TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS rating DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS rating_count INT,
    ADD COLUMN IF NOT EXISTS profile_completion_percentage INT,
    ADD COLUMN IF NOT EXISTS joined_date TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS experience_years INT,
    ADD COLUMN IF NOT EXISTS preferred_language TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS last_active_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_health_check TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS blood_type TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS medical_conditions TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS emergency_contact_name TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS emergency_contact_phone TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS date_of_birth TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS home_address TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS special_notes TEXT NOT NULL DEFAULT '';

-- Backfill existing rows with sensible defaults.
UPDATE driver_profiles
SET joined_date = created_at,
    last_active_at = updated_at,
    profile_completion_percentage = 100
WHERE joined_date IS NULL;
