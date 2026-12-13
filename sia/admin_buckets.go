package sia

import (
	"context"

	"github.com/SiaFoundation/s3d/s3"
)

// AdminBucket returns the bucket with the given name.
func (s *Sia) AdminBucket(ctx context.Context, name string) (s3.AdminBucket, error) {
	return s.store.AdminBucket(name)
}

// CreateBucketForUser creates a bucket owned by the given user.
func (s *Sia) CreateBucketForUser(ctx context.Context, req s3.CreateBucketRequest) error {
	return s.store.CreateBucketForUser(req.Owner, req.Name, req.ObjectLockEnabled)
}

// ListAllBuckets returns the buckets of every user, sorted by name.
func (s *Sia) ListAllBuckets(ctx context.Context) ([]s3.AdminBucket, error) {
	return s.store.ListAllBuckets()
}
