package sia

import (
	"context"
	"fmt"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/auth"
)

// AdminBucket returns the bucket with the given name.
func (s *Sia) AdminBucket(ctx context.Context, name string) (s3.AdminBucket, error) {
	return s.store.AdminBucket(name)
}

// CreateBucketForUser creates a bucket owned by the given user.
func (s *Sia) CreateBucketForUser(ctx context.Context, req s3.CreateBucketRequest) error {
	if err := s3.ValidateBucketName(req.Name); err != nil {
		return err
	} else if err := auth.ValidateUserName(req.Owner); err != nil {
		return fmt.Errorf("invalid owner: %w", err)
	}
	return s.store.CreateBucketForUser(req.Owner, req.Name, req.ObjectLockEnabled)
}

// DeleteBucketByName deletes the bucket with the given name if it is empty.
func (s *Sia) DeleteBucketByName(ctx context.Context, name string) error {
	info, err := s.store.BucketAccessInfo(name)
	if err != nil {
		return err
	}
	return s.store.DeleteBucket(info.ID)
}

// ListAllBuckets returns the buckets of every user, sorted by name.
func (s *Sia) ListAllBuckets(ctx context.Context) ([]s3.AdminBucket, error) {
	return s.store.ListAllBuckets()
}
