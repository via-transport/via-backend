// Package vehicledocssvc provides PostgreSQL storage for vehicle documents.
package vehicledocssvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore implements vehicle document storage using PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore creates a vehicle document store backed by PostgreSQL.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// ListDocuments returns documents for a vehicle within a fleet.
func (s *PGStore) ListDocuments(ctx context.Context, fleetID, vehicleID string) ([]VehicleDocument, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT vd.id, vd.vehicle_id, vd.driver_profile_id, vd.document_type, vd.title, vd.file_url,
		       to_char(vd.issued_at, 'YYYY-MM-DD') as issued_at,
		       to_char(vd.expires_at, 'YYYY-MM-DD') as expires_at,
		       vd.online_url, vd.is_active, vd.created_at
		FROM vehicle_documents vd
		JOIN vehicles v ON v.id = vd.vehicle_id
		WHERE v.fleet_id = $1 AND vd.vehicle_id = $2 AND vd.is_active = true
		ORDER BY vd.expires_at NULLS LAST, vd.created_at DESC
	`, fleetID, vehicleID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	docs := make([]VehicleDocument, 0)
	for rows.Next() {
		var doc VehicleDocument
		if err := rows.Scan(
			&doc.ID,
			&doc.VehicleID,
			&doc.DriverProfileID,
			&doc.DocumentType,
			&doc.Title,
			&doc.FileURL,
			&doc.IssuedAt,
			&doc.ExpiresAt,
			&doc.OnlineURL,
			&doc.IsActive,
			&doc.CreatedAt,
		); err != nil {
			return nil, err
		}
		docs = append(docs, doc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return docs, nil
}

// CreateDocument inserts a new vehicle document.
func (s *PGStore) CreateDocument(ctx context.Context, doc *VehicleDocument) error {
	doc.CreatedAt = time.Now().UTC()
	doc.IsActive = true
	var issuedAt, expiresAt interface{}
	if doc.IssuedAt != nil && *doc.IssuedAt != "" {
		issuedAt = *doc.IssuedAt
	}
	if doc.ExpiresAt != nil && *doc.ExpiresAt != "" {
		expiresAt = *doc.ExpiresAt
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO vehicle_documents (id, vehicle_id, driver_profile_id, document_type, title, file_url,
		                               issued_at, expires_at, online_url, is_active, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7::date, $8::date, $9, $10, $11)
	`, doc.ID, doc.VehicleID, doc.DriverProfileID, doc.DocumentType, doc.Title, doc.FileURL,
		issuedAt, expiresAt, doc.OnlineURL, doc.IsActive, doc.CreatedAt)
	return err
}
