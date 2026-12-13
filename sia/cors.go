package sia

import (
	"context"
	"encoding/xml"
	"fmt"

	"github.com/SiaFoundation/s3d/s3"
)

// PutBucketCORS stores the CORS configuration for a bucket, replacing any
// existing configuration.
func (s *Sia) PutBucketCORS(_ context.Context, bucket s3.BucketID, config s3.CORSConfiguration) error {
	// the namespace attribute is added when the configuration is read back
	config.Xmlns = ""
	buf, err := xml.Marshal(config)
	if err != nil {
		return fmt.Errorf("failed to marshal CORS configuration: %w", err)
	}
	return s.store.PutBucketCORS(bucket, string(buf))
}

// GetBucketCORS returns the CORS configuration for a bucket.
func (s *Sia) GetBucketCORS(_ context.Context, bucket s3.BucketID) (s3.CORSConfiguration, error) {
	raw, err := s.store.BucketCORS(bucket)
	if err != nil {
		return s3.CORSConfiguration{}, err
	}
	var config s3.CORSConfiguration
	if err := xml.Unmarshal([]byte(raw), &config); err != nil {
		return s3.CORSConfiguration{}, fmt.Errorf("failed to unmarshal CORS configuration: %w", err)
	}
	return config, nil
}

// DeleteBucketCORS removes the CORS configuration for a bucket.
func (s *Sia) DeleteBucketCORS(_ context.Context, bucket s3.BucketID) error {
	return s.store.DeleteBucketCORS(bucket)
}

// BucketCORSConfiguration returns the CORS configuration of the bucket with
// the given name, or nil if the bucket or its configuration does not exist.
func (s *Sia) BucketCORSConfiguration(_ context.Context, name string) (*s3.CORSConfiguration, error) {
	raw, ok, err := s.store.BucketCORSByName(name)
	if err != nil || !ok {
		return nil, err
	}
	var config s3.CORSConfiguration
	if err := xml.Unmarshal([]byte(raw), &config); err != nil {
		return nil, fmt.Errorf("failed to unmarshal CORS configuration: %w", err)
	}
	return &config, nil
}
