package sia_test

import (
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/sia"
	"github.com/SiaFoundation/s3d/sia/persist/sqlite"
	"go.uber.org/zap/zaptest"
)

func TestCreateBucketForUser(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()

	// create store
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	// create sia backend
	backend, err := sia.New(t.Context(), testutil.NewMemorySDK(), store, dir,
		sia.WithUploadDisabled(),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })

	// create user
	if err := store.CreateUser("alice"); err != nil {
		t.Fatal(err)
	}

	// create a locked bucket from a request body
	var req s3.CreateBucketRequest
	if err := json.Unmarshal([]byte(`{"name":"locked","owner":"alice","objectLock":true}`), &req); err != nil {
		t.Fatal(err)
	} else if err := backend.CreateBucketForUser(t.Context(), req); err != nil {
		t.Fatal(err)
	}

	// assert object lock and versioning are enabled
	bucket, err := backend.AdminBucket(t.Context(), "locked")
	if err != nil {
		t.Fatal(err)
	} else if !bucket.ObjectLockEnabled || bucket.Versioning != s3.VersioningStatusEnabled {
		t.Fatalf("unexpected bucket: %+v", bucket)
	}
}
