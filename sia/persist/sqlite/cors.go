package sqlite

import (
	"database/sql"
	"errors"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
)

// PutBucketCORS stores the serialized CORS configuration for a bucket,
// replacing any existing configuration.
func (s *Store) PutBucketCORS(bucket s3.BucketID, config string) error {
	return s.transaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`
			INSERT INTO bucket_cors_configurations (bucket_id, configuration)
			VALUES ($1, $2)
			ON CONFLICT(bucket_id) DO UPDATE SET
				configuration = EXCLUDED.configuration
		`, bid, config)
		return err
	})
}

// BucketCORS returns the serialized CORS configuration for a bucket, or
// ErrNoSuchCORSConfiguration if none is set.
func (s *Store) BucketCORS(bucket s3.BucketID) (config string, err error) {
	err = s.readTransaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}
		err = tx.QueryRow(`SELECT configuration FROM bucket_cors_configurations WHERE bucket_id = $1`, bid).Scan(&config)
		if errors.Is(err, sql.ErrNoRows) {
			return s3errs.ErrNoSuchCORSConfiguration
		}
		return err
	})
	return
}

// DeleteBucketCORS removes the CORS configuration for a bucket. It is not an
// error if no configuration exists.
func (s *Store) DeleteBucketCORS(bucket s3.BucketID) error {
	return s.transaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`DELETE FROM bucket_cors_configurations WHERE bucket_id = $1`, bid)
		return err
	})
}

// BucketCORSByName returns the serialized CORS configuration of the bucket
// with the given name, ok is false if the bucket or its configuration does not
// exist.
func (s *Store) BucketCORSByName(name string) (config string, ok bool, err error) {
	err = s.readTransaction(func(tx *txn) error {
		err := tx.QueryRow(`
			SELECT c.configuration
			FROM buckets b
			INNER JOIN bucket_cors_configurations c ON c.bucket_id = b.id
			WHERE b.name = $1`, name).Scan(&config)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		ok = true
		return nil
	})
	return
}
