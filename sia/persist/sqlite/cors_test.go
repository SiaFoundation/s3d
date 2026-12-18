package sqlite

import (
	"errors"
	"testing"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"go.uber.org/zap"
)

func TestBucketCORS(t *testing.T) {
	const (
		accessKeyID = testAccessKeyID
		bucket      = "test-bucket"
	)

	store := initTestDB(t, zap.NewNop())
	if err := store.CreateBucket(accessKeyID, bucket, false); err != nil {
		t.Fatal(err)
	}
	bid := store.bucketID(bucket)

	// missing configuration returns ErrNoSuchCORSConfiguration, unknown bucket
	// returns ErrNoSuchBucket
	if _, err := store.BucketCORS(bid); !errors.Is(err, s3errs.ErrNoSuchCORSConfiguration) {
		t.Fatal("unexpected", err)
	} else if err := store.PutBucketCORS(-1, "<x/>"); !errors.Is(err, s3errs.ErrNoSuchBucket) {
		t.Fatal("unexpected", err)
	} else if config, ok, err := store.BucketCORSByName(bucket); err != nil || ok || config != "" {
		t.Fatal("unexpected", config, ok, err)
	} else if config, ok, err := store.BucketCORSByName("missing"); err != nil || ok || config != "" {
		t.Fatal("unexpected", config, ok, err)
	}

	// store and read back
	const config = "<CORSConfiguration></CORSConfiguration>"
	if err := store.PutBucketCORS(bid, config); err != nil {
		t.Fatal(err)
	} else if got, err := store.BucketCORS(bid); err != nil {
		t.Fatal(err)
	} else if got != config {
		t.Fatal("mismatch", got)
	}

	// overwrite replaces the configuration
	const updated = "<CORSConfiguration><CORSRule/></CORSConfiguration>"
	if err := store.PutBucketCORS(bid, updated); err != nil {
		t.Fatal(err)
	}
	store.assertCount(1, "bucket_cors_configurations")
	if got, err := store.BucketCORS(bid); err != nil {
		t.Fatal(err)
	} else if got != updated {
		t.Fatal("mismatch", got)
	} else if got, ok, err := store.BucketCORSByName(bucket); err != nil || !ok || got != updated {
		t.Fatal("unexpected", got, ok, err)
	}

	// delete removes the configuration and is idempotent
	if err := store.DeleteBucketCORS(bid); err != nil {
		t.Fatal(err)
	}
	store.assertCount(0, "bucket_cors_configurations")
	if err := store.DeleteBucketCORS(bid); err != nil {
		t.Fatal(err)
	} else if _, err := store.BucketCORS(bid); !errors.Is(err, s3errs.ErrNoSuchCORSConfiguration) {
		t.Fatal("unexpected", err)
	} else if _, ok, err := store.BucketCORSByName(bucket); err != nil || ok {
		t.Fatal("unexpected", ok, err)
	}

	// deleting the bucket removes its configuration
	if err := store.PutBucketCORS(bid, config); err != nil {
		t.Fatal(err)
	} else if err := store.DeleteBucket(bid); err != nil {
		t.Fatal(err)
	}
	store.assertCount(0, "bucket_cors_configurations")
	if got, ok, err := store.BucketCORSByName(bucket); err != nil || ok || got != "" {
		t.Fatal("unexpected", got, ok, err)
	}
}
