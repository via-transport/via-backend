// Package vehicledocssvc manages vehicle documents and expiry tracking.
package vehicledocssvc

import "time"

// DocumentType categorises the document.
type DocumentType string

const (
	EmissionCertificate DocumentType = "emission_certificate"
	RevenueLicense      DocumentType = "revenue_license"
	Insurance           DocumentType = "insurance"
	DriverLicense       DocumentType = "driver_license"
	Other               DocumentType = "other"
)

// VehicleDocument represents an uploaded or linked document for a vehicle or driver.
type VehicleDocument struct {
	ID              string     `json:"id"`
	VehicleID       *string    `json:"vehicle_id,omitempty"`
	DriverProfileID *string    `json:"driver_profile_id,omitempty"`
	DocumentType    string     `json:"document_type"`
	Title           string     `json:"title"`
	FileURL         string     `json:"file_url"`
	IssuedAt        *string    `json:"issued_at,omitempty"`
	ExpiresAt       *string    `json:"expires_at,omitempty"`
	OnlineURL       *string    `json:"online_url,omitempty"`
	IsActive        bool       `json:"is_active"`
	CreatedAt       time.Time  `json:"created_at"`
}
