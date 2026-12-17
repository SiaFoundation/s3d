package sia_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia"
	"github.com/SiaFoundation/s3d/sia/objects"
	"github.com/SiaFoundation/s3d/sia/persist/sqlite"
	"github.com/aws/aws-sdk-go-v2/aws"
	service "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	stypes "go.sia.tech/core/types"
	sdk "go.sia.tech/siastorage"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"go.uber.org/zap/zaptest/observer"
	"lukechampine.com/frand"
)

func TestGetAndHeadObject(t *testing.T) {
	now := time.Now().UTC().Add(-time.Second)
	s3Tester := testutil.NewTester(t)

	// prepare a bucket
	bucket := "foo"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// add object to backend
	data := frand.Bytes(100)
	hash := md5.Sum(data)
	object := "bar"
	metadata := map[string]string{
		"x-amz-meta-foo": "bar",
	}
	err := s3Tester.AddObject(bucket, object, data, metadata)
	if err != nil {
		t.Fatal(err)
	}

	assertObject := func(t *testing.T, obj *s3.Object, head bool, rnge *s3.ObjectRangeRequest) {
		t.Helper()

		var start, end int64
		if rnge == nil {
			start = 0
			end = int64(len(data)) - 1
		} else if rnge.FromEnd {
			start = int64(len(data)) - rnge.Start
			end = rnge.End
		} else {
			start = rnge.Start
			end = rnge.End
		}

		if end == -1 {
			end = int64(len(data)) - 1
		}

		expected := data[start : end+1]
		if obj.ContentMD5 != hash {
			t.Fatal("hash mismatch", obj.ContentMD5, hash[:])
		} else if obj.Size != int64(len(data)) {
			t.Fatalf("size mismatch: expected %d, got %d", len(data), obj.Size)
		} else if obj.LastModified.Before(now) {
			t.Fatal("last modified not set", obj.LastModified)
		}

		// NOTE: The S3 client trims away the x-amz-meta- prefix when returning user
		// metadata. Since we added the object to the store directly rather than
		// the client, we set x-amz-meta-foo in the store but check for foo
		// here.
		if obj.Metadata["foo"] != "bar" {
			t.Fatal("metadata mismatch", obj.Metadata)
		}

		if !head {
			if content, err := io.ReadAll(obj.Body); err != nil {
				t.Fatal(err)
			} else if !bytes.Equal(content, expected) {
				t.Fatal("data mismatch", len(content), len(expected))
			}
		}
	}

	tests := []struct {
		name string
		rnge *s3.ObjectRangeRequest
	}{
		{
			name: "NoRange",
			rnge: nil,
		},
		{
			name: "FullRange",
			rnge: &s3.ObjectRangeRequest{
				Start: 0,
				End:   99,
			},
		},
		{
			name: "PartialRange",
			rnge: &s3.ObjectRangeRequest{
				Start: 33,
				End:   66,
			},
		},
		{
			name: "OpenEndedRange",
			rnge: &s3.ObjectRangeRequest{
				Start: 33,
				End:   -1,
			},
		},
		{
			name: "ReversedRange",
			rnge: &s3.ObjectRangeRequest{
				Start:   10,
				End:     99,
				FromEnd: true,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// HEAD Object
			obj, err := s3Tester.HeadObject(t.Context(), bucket, object, tc.rnge)
			if err != nil {
				t.Fatal(err)
			}
			assertObject(t, obj, true, tc.rnge)

			// GET Object
			obj, err = s3Tester.GetObject(t.Context(), bucket, object, tc.rnge)
			if err != nil {
				t.Fatal(err)
			}
			assertObject(t, obj, false, tc.rnge)
		})
	}
}

func TestPutObject(t *testing.T) {
	test := func(t *testing.T, s3Tester *testutil.S3Tester) {
		data := frand.Bytes(100)
		hash := md5.Sum(data)

		// prepare a bucket
		bucket := "foo"
		if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}

		// prepare the object to upload
		object := "bar"
		metadata := map[string]string{
			"foo": "bar",
		}

		// upload the object
		resp, err := s3Tester.PutObject(t.Context(), bucket, object, bytes.NewReader(data), metadata)
		if err != nil {
			t.Fatal(err)
		} else if !bytes.Equal(resp, hash[:]) {
			t.Fatalf("hash mismatch: expected %x, got %x", hash, resp)
		}

		// download the object and verify it
		obj, err := s3Tester.GetObject(t.Context(), bucket, object, nil)
		if err != nil {
			t.Fatal(err)
		} else if obj.ContentMD5 != hash {
			t.Fatal("hash mismatch", obj.ContentMD5, hash[:])
		} else if obj.Size != int64(len(data)) {
			t.Fatalf("size mismatch: expected %d, got %d", len(data), obj.Size)
		} else if !reflect.DeepEqual(obj.Metadata, metadata) {
			t.Fatal("metadata mismatch", obj.Metadata)
		}

		// upload with a key that is too large
		_, err = s3Tester.PutObject(t.Context(), bucket, hex.EncodeToString(frand.Bytes(s3.KeySizeLimit)), bytes.NewReader(data), nil)
		testutil.AssertS3Error(t, s3errs.ErrKeyTooLongError, err)

		// upload with metadata that is too large
		_, err = s3Tester.PutObject(t.Context(), bucket, "too-much-meta", bytes.NewReader(data), map[string]string{
			"too-much": hex.EncodeToString(frand.Bytes(s3.MetadataSizeLimit)),
		})
		testutil.AssertS3Error(t, s3errs.ErrMetadataTooLarge, err)

		// upload to a bucket that doesn't exist
		_, err = s3Tester.PutObject(t.Context(), "nonexistent", object, bytes.NewReader(data), metadata)
		testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

		// upload an empty object
		emptyObject := "empty.txt"
		emptyMD5 := md5.Sum([]byte{})
		resp, err = s3Tester.PutObject(t.Context(), bucket, emptyObject, bytes.NewReader([]byte{}), metadata)
		if err != nil {
			t.Fatal(err)
		} else if !bytes.Equal(resp, emptyMD5[:]) {
			t.Fatalf("empty object hash mismatch: expected %x, got %x", emptyMD5, resp)
		}

		// assert fetching the object works and the body is empty
		obj, err = s3Tester.GetObject(t.Context(), bucket, emptyObject, nil)
		if err != nil {
			t.Fatal(err)
		} else if obj.ContentMD5 != emptyMD5 {
			t.Fatal("empty object hash mismatch", obj.ContentMD5, emptyMD5)
		} else if obj.Size != 0 {
			t.Fatalf("empty object size mismatch: expected 0, got %d", obj.Size)
		} else if !reflect.DeepEqual(obj.Metadata, metadata) {
			t.Fatal("empty object metadata mismatch", obj.Metadata)
		}
		body, err := io.ReadAll(obj.Body)
		if err != nil {
			t.Fatal(err)
		} else if len(body) != 0 {
			t.Fatalf("expected empty body, got %d bytes", len(body))
		}
	}

	t.Run("http", func(t *testing.T) {
		s3Tester := testutil.NewTester(t)
		test(t, s3Tester)
	})

	t.Run("https", func(t *testing.T) {
		s3Tester := testutil.NewTester(t, testutil.WithTLS())
		test(t, s3Tester)
	})

	t.Run("upload", func(t *testing.T) {
		log := zaptest.NewLogger(t)
		dir := t.TempDir()
		store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })

		if err := store.CreateUser(testutil.Owner); err != nil {
			t.Fatal(err)
		} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
			t.Fatal(err)
		}

		memSDK := testutil.NewMemorySDK()
		memSDK.SetSlabSize(24)
		backend, err := sia.New(t.Context(), memSDK, store, dir,
			sia.WithLogger(log))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { backend.Close() })
		s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

		const bucket = "upload-bucket"
		if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		bid := bucketID(t, store, bucket)

		// upload a small object that qualifies for the upload loop, sized to nearly fill a slab
		data := []byte("hello upload via put!!!")
		_, err = s3Tester.PutObject(t.Context(), bucket, "pending", bytes.NewReader(data), nil)
		if err != nil {
			t.Fatal(err)
		}

		// verify the object is on disk
		obj, err := store.GetObject(bid, "pending", s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if obj.FileName == nil {
			t.Fatal("expected filename to be set for pending object")
		}
		uploadPath := filepath.Join(dir, sia.UploadsDirectory, *obj.FileName)
		if _, err := os.Stat(uploadPath); err != nil {
			t.Fatal("expected upload file to exist on disk:", err)
		}

		// verify GetObject serves correct data from disk
		getObj, err := s3Tester.GetObject(t.Context(), bucket, "pending", nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(getObj.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(body, data) {
			t.Fatal("data mismatch before upload")
		}

		// run the upload loop, then the pin loop to finalize and release
		// the file on disk
		backend.UploadObjects(t.Context())
		backend.PinObjects(t.Context())

		// verify the object is now on Sia
		obj, err = store.GetObject(bid, "pending", s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if obj.FileName != nil {
			t.Fatal("expected filename to be nil after upload and pin")
		}
		if obj.SiaObject == nil {
			t.Fatal("expected sia object to be set after upload")
		}

		// verify upload file is removed from disk
		if _, err := os.Stat(uploadPath); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("expected upload file to be removed after upload and pin")
		}

		// verify GetObject still serves correct data from Sia
		getObj, err = s3Tester.GetObject(t.Context(), bucket, "pending", nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err = io.ReadAll(getObj.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(body, data) {
			t.Fatal("data mismatch after upload")
		}

		// mock insufficient remaining storage
		blocked := frand.Bytes(24)
		memSDK.SetRemainingStorage(uint64(len(blocked) - 1))

		// add the pending object
		if _, err := s3Tester.PutObject(t.Context(), bucket, "blocked", bytes.NewReader(blocked), nil); err != nil {
			t.Fatal(err)
		}
		blockedObj, err := store.GetObject(bid, "blocked", s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		} else if blockedObj.FileName == nil {
			t.Fatal("expected filename to be set for blocked object")
		}
		blockedPath := filepath.Join(dir, sia.UploadsDirectory, *blockedObj.FileName)

		// upload objects
		backend.UploadObjects(t.Context())

		// assert blocked object was not uploaded
		blockedObj, err = store.GetObject(bid, "blocked", s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		} else if blockedObj.FileName == nil {
			t.Fatal("expected blocked object to remain on disk")
		} else if blockedObj.SiaObject != nil {
			t.Fatal("expected blocked object to not have a sia object")
		} else if _, err := os.Stat(blockedPath); err != nil {
			t.Fatal("expected blocked upload file to still exist:", err)
		}

		// free up storage and try again
		memSDK.SetRemainingStorage(uint64(len(blocked)))
		backend.UploadObjects(t.Context())
		backend.PinObjects(t.Context())

		// assert object was uploaded
		blockedObj, err = store.GetObject(bid, "blocked", s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		} else if blockedObj.FileName != nil {
			t.Fatal("expected filename to be nil after upload")
		} else if blockedObj.SiaObject == nil {
			t.Fatal("expected sia object to be set after upload")
		} else if _, err := os.Stat(blockedPath); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("expected blocked upload file to be removed after upload")
		}

		// mock account call failure
		memSDK.SetAccountErr(errors.New("account failure"))
		backend.UploadObjects(t.Context())
		backend.PinObjects(t.Context())
		memSDK.SetAccountErr(nil)

		blockedObj, err = store.GetObject(bid, "blocked", s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		} else if blockedObj.FileName != nil {
			t.Fatal("expected filename to be nil after upload despite account error")
		} else if blockedObj.SiaObject == nil {
			t.Fatal("expected sia object to be set after upload despite account error")
		} else if _, err := os.Stat(blockedPath); !errors.Is(err, fs.ErrNotExist) {
			t.Fatal("expected blocked upload file to be removed after upload")
		}
	})
}

func TestFlushObjects(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	// a large slab size makes a small object exceed the waste threshold so a
	// normal cycle won't upload it; disable the loop to control cycles manually
	memSDK := testutil.NewMemorySDK()
	memSDK.SetSlabSize(1 << 20)
	backend, err := sia.New(t.Context(), memSDK, store, dir, sia.WithUploadDisabled(), sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const bucket = "flush-bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	data := frand.Bytes(100)
	if _, err := s3Tester.PutObject(t.Context(), bucket, "small", bytes.NewReader(data), nil); err != nil {
		t.Fatal(err)
	}

	assertPending := func(want int64) {
		t.Helper()
		if stats, err := store.UploadStats(); err != nil {
			t.Fatal(err)
		} else if stats.PendingObjects != want {
			t.Fatalf("expected %d pending object(s), got %d", want, stats.PendingObjects)
		}
	}

	// a normal upload cycle holds the object back because flushing it would
	// waste too much slab space
	backend.UploadObjects(t.Context())
	assertPending(1)

	// a failed upload returns an error and leaves the object buffered locally
	memSDK.SetFailUploads(true)
	if err := backend.FlushObjects(t.Context()); err == nil {
		t.Fatal("expected error when uploads fail")
	}
	assertPending(1)

	// once uploads succeed, flushing uploads the object regardless of padding
	memSDK.SetFailUploads(false)
	if err := backend.FlushObjects(t.Context()); err != nil {
		t.Fatal(err)
	}
	if stats, err := store.UploadStats(); err != nil {
		t.Fatal(err)
	} else if stats.PendingObjects != 0 {
		t.Fatalf("expected 0 pending objects after flush, got %d", stats.PendingObjects)
	} else if stats.UploadedObjects != 1 {
		t.Fatalf("expected 1 uploaded object after flush, got %d", stats.UploadedObjects)
	}

	// the object should now be served from Sia
	obj, err := store.GetObject(bucketID(t, store, bucket), "small", s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	} else if obj.FileName != nil {
		t.Fatal("expected filename to be nil after flush")
	} else if obj.SiaObject == nil {
		t.Fatal("expected sia object to be set after flush")
	}

	getObj, err := s3Tester.GetObject(t.Context(), bucket, "small", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(getObj.Body)
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(body, data) {
		t.Fatal("data mismatch after flush")
	}

	// objects uploaded while the flush pins are left to the pin loop, so a
	// flush under a steady stream of uploads returns. Every pin stages one
	// more uploaded object.
	bid := bucketID(t, store, bucket)
	var stageMu sync.Mutex
	var arrivals int
	var stageErr error
	stage := func() error {
		stageMu.Lock()
		defer stageMu.Unlock()
		arrivals++
		name := fmt.Sprintf("arrival-%d", arrivals)
		arrival := frand.Bytes(16)
		siaObj, err := memSDK.AddObject(t.Context(), bytes.NewReader(arrival))
		if err != nil {
			return err
		}
		sealed, err := memSDK.SealObject(siaObj)
		if err != nil {
			return err
		}
		fn := name + ".upload"
		sum := frand.Entropy128()
		if _, _, err := store.PutObject(bid, name, objects.PutOptions{ContentMD5: sum, Length: int64(len(arrival)), FileName: &fn}); err != nil {
			return err
		}
		return store.MarkObjectUploaded(bid, name, "", sum, sealed, time.Now().Add(time.Hour))
	}
	memSDK.SetPinHook(func(*sdk.Object) {
		if err := stage(); err != nil {
			stageMu.Lock()
			stageErr = errors.Join(stageErr, err)
			stageMu.Unlock()
		}
	})
	for range sia.PinBatchSize {
		if err := stage(); err != nil {
			t.Fatal(err)
		}
	}
	flushed := make(chan error, 1)
	go func() { flushed <- backend.FlushObjects(t.Context()) }()
	select {
	case err := <-flushed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		memSDK.SetPinHook(nil)
		t.Fatal("flush waited for objects uploaded after it began")
	}
	memSDK.SetPinHook(nil)
	stageMu.Lock()
	err = stageErr
	stageMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	// the arrivals await the next pin cycle
	if _, ok, err := store.NextPinningAttempt(); err != nil {
		t.Fatal(err)
	} else if !ok {
		t.Fatal("expected objects uploaded during the flush to await their pin")
	} else if err := backend.PinObjects(t.Context()); err != nil {
		t.Fatal(err)
	} else if _, ok, err := store.NextPinningAttempt(); err != nil {
		t.Fatal(err)
	} else if ok {
		t.Fatal("expected every object to be pinned")
	}
}

// TestFlushObjectsCancelled verifies that a flush cancelled mid-upload, as on
// shutdown, stops at the cancelled add instead of failing the rest of the
// group against the closed packed upload, logs no warnings, and leaves the
// objects pending for a later flush.
func TestFlushObjectsCancelled(t *testing.T) {
	const (
		bucket  = "bucket"
		objects = 5
	)

	log, logs := observedLogger(t)
	memSDK := testutil.NewMemorySDK()
	backend, store := testutil.NewBackend(t, testutil.WithSDK(memSDK), testutil.WithLogger(log))
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	for i := range objects {
		if _, err := s3Tester.PutObject(t.Context(), bucket, fmt.Sprintf("obj%d", i), bytes.NewReader(frand.Bytes(64)), nil); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var adds int
	memSDK.SetAddHook(func() {
		adds++
		cancel()
	})

	if err := backend.FlushObjects(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	} else if adds != 1 {
		t.Fatalf("expected the upload to stop after the cancelled add, got %d adds", adds)
	}
	assertNoWarnings(t, logs)

	// FailedUploads is kept by the backend, not the store
	if stats, err := backend.UploadStats(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats.FailedUploads != 0 {
		t.Fatalf("expected no failed uploads, got %d", stats.FailedUploads)
	} else if stats.PendingObjects != objects {
		t.Fatalf("expected %d pending objects, got %d", objects, stats.PendingObjects)
	}

	// a later flush uploads and pins them
	memSDK.SetAddHook(nil)
	if err := backend.FlushObjects(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats, err := store.UploadStats(); err != nil {
		t.Fatal(err)
	} else if stats.PendingObjects != 0 || stats.UnpinnedObjects != 0 {
		t.Fatalf("expected every object pinned, got %d pending and %d unpinned", stats.PendingObjects, stats.UnpinnedObjects)
	}
}

func TestCopyObject(t *testing.T) {
	s3Tester := testutil.NewTester(t)
	data := frand.Bytes(100)
	hash := md5.Sum(data)

	// prepare a bucket
	srcBucket := "srcbucket"
	if err := s3Tester.CreateBucket(t.Context(), srcBucket); err != nil {
		t.Fatal(err)
	}

	// prepare the object to upload
	srcObject := "srcobject"
	metadata := map[string]string{
		"foo": "bar",
	}

	// upload the object
	resp, err := s3Tester.PutObject(t.Context(), srcBucket, srcObject, bytes.NewReader(data), metadata)
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(resp, hash[:]) {
		t.Fatalf("hash mismatch: expected %x, got %x", hash, resp)
	}

	var dstBucket, dstObject = "dstbucket", "dstobject"

	// copying before creating the destination bucket should fail
	_, err = s3Tester.CopyObject(t.Context(), srcBucket, srcObject, dstBucket, dstObject, types.MetadataDirectiveCopy, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// create destination bucket and try again
	if err := s3Tester.CreateBucket(t.Context(), dstBucket); err != nil {
		t.Fatal(err)
	}
	dstMeta := map[string]string{
		"baz": "qux",
	}
	copyTime := time.Now().UTC()
	time.Sleep(time.Second)
	etag, err := s3Tester.CopyObject(t.Context(), srcBucket, srcObject, dstBucket, dstObject, types.MetadataDirectiveCopy, dstMeta)
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(etag, hash[:]) {
		t.Fatalf("etag mismatch: expected %x, got %x", hash, etag)
	}

	// fetch the copied object and verify it
	obj, err := s3Tester.GetObject(t.Context(), dstBucket, dstObject, nil)
	if err != nil {
		t.Fatal(err)
	} else if fetched, err := io.ReadAll(obj.Body); err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(data, fetched) {
		t.Fatal("data mismatch")
	} else if len(obj.Metadata) != 2 || obj.Metadata["foo"] != "bar" || obj.Metadata["baz"] != "qux" {
		t.Fatalf("metadata mismatch: %+v", obj.Metadata)
	} else if obj.ContentMD5 != hash {
		t.Fatal("hash mismatch", obj.ContentMD5, hash[:])
	} else if obj.LastModified.Before(copyTime) {
		t.Fatalf("last modified mismatch: expected after %v, got %v", copyTime, obj.LastModified)
	}

	// copy an object that doesn't exist
	_, err = s3Tester.CopyObject(t.Context(), srcBucket, "nonexistent", dstBucket, "someDstObj", types.MetadataDirectiveCopy, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchKey, err)

	// copy an object to the same bucket and key, adding additional metadata
	additionalMeta := map[string]string{
		"new-key": "new-value",
	}
	etag, err = s3Tester.CopyObject(t.Context(), dstBucket, dstObject, dstBucket, dstObject, types.MetadataDirectiveReplace, additionalMeta)
	if err != nil {
		t.Fatal(err)
	}
	obj, err = s3Tester.GetObject(t.Context(), dstBucket, dstObject, nil)
	if err != nil {
		t.Fatal(err)
	} else if fetched, err := io.ReadAll(obj.Body); err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(data, fetched) {
		t.Fatal("data mismatch")
	} else if len(obj.Metadata) != 1 || obj.Metadata["new-key"] != "new-value" {
		t.Fatalf("metadata mismatch: %+v", obj.Metadata)
	} else if obj.ContentMD5 != hash {
		t.Fatal("hash mismatch", obj.ContentMD5, hash[:])
	} else if obj.LastModified.Before(copyTime) {
		t.Fatalf("last modified mismatch: expected after %v, got %v", copyTime, obj.LastModified)
	}
}

func TestListObjects(t *testing.T) {
	s3Tester := testutil.NewTester(t)

	// prepare a bucket
	bucket := "testbucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// upload a few objects with different prefixes
	objects := []string{
		"file1.txt",
		"file2.txt",
		"folder1/file1.txt",
		"folder1/file2.txt",
		"folder1/subfolder/file1.txt",
		"folder2/file1.txt",
	}
	for _, obj := range objects {
		_, err := s3Tester.PutObject(t.Context(), bucket, obj, bytes.NewReader([]byte("test")), nil)
		if err != nil {
			t.Fatal(err)
		}
	}

	tests := []struct {
		name            string
		prefix          *string
		delimiter       *string
		maxKeys         int64
		expectedKeys    []string
		expectedPrefix  []string
		expectedTrunc   bool
		expectedKeysCnt int32
	}{
		{
			name:            "list all objects",
			prefix:          nil,
			delimiter:       nil,
			maxKeys:         100,
			expectedKeys:    []string{"file1.txt", "file2.txt", "folder1/file1.txt", "folder1/file2.txt", "folder1/subfolder/file1.txt", "folder2/file1.txt"},
			expectedPrefix:  nil,
			expectedTrunc:   false,
			expectedKeysCnt: 6,
		},
		{
			name:            "list with delimiter at root",
			prefix:          nil,
			delimiter:       aws.String("/"),
			maxKeys:         100,
			expectedKeys:    []string{"file1.txt", "file2.txt"},
			expectedPrefix:  []string{"folder1/", "folder2/"},
			expectedTrunc:   false,
			expectedKeysCnt: 4,
		},
		{
			name:            "list with prefix",
			prefix:          aws.String("folder1/"),
			delimiter:       nil,
			maxKeys:         100,
			expectedKeys:    []string{"folder1/file1.txt", "folder1/file2.txt", "folder1/subfolder/file1.txt"},
			expectedPrefix:  nil,
			expectedTrunc:   false,
			expectedKeysCnt: 3,
		},
		{
			name:            "list with prefix and delimiter",
			prefix:          aws.String("folder1/"),
			delimiter:       aws.String("/"),
			maxKeys:         100,
			expectedKeys:    []string{"folder1/file1.txt", "folder1/file2.txt"},
			expectedPrefix:  []string{"folder1/subfolder/"},
			expectedTrunc:   false,
			expectedKeysCnt: 3,
		},
		{
			name:            "list with maxKeys truncation",
			prefix:          nil,
			delimiter:       nil,
			maxKeys:         2,
			expectedKeys:    []string{"file1.txt", "file2.txt"},
			expectedPrefix:  nil,
			expectedTrunc:   true,
			expectedKeysCnt: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := s3Tester.ListObjectsV2(t.Context(), bucket, tc.prefix, tc.delimiter, s3.ListObjectsPage{
				MaxKeys: tc.maxKeys,
			})
			if err != nil {
				t.Fatal(err)
			}

			// check key count
			if *resp.KeyCount != tc.expectedKeysCnt {
				t.Fatalf("expected %d keys, got %d", tc.expectedKeysCnt, *resp.KeyCount)
			}

			// check truncation
			if resp.IsTruncated == nil || *resp.IsTruncated != tc.expectedTrunc {
				t.Fatalf("expected IsTruncated=%v, got %v", tc.expectedTrunc, resp.IsTruncated)
			}

			// check contents
			if len(resp.Contents) != len(tc.expectedKeys) {
				t.Fatalf("expected %d objects, got %d", len(tc.expectedKeys), len(resp.Contents))
			}
			for i, obj := range resp.Contents {
				if *obj.Key != tc.expectedKeys[i] {
					t.Fatalf("expected key %q, got %q", tc.expectedKeys[i], *obj.Key)
				}
			}

			// check common prefixes
			if len(resp.CommonPrefixes) != len(tc.expectedPrefix) {
				t.Fatalf("expected %d common prefixes, got %d", len(tc.expectedPrefix), len(resp.CommonPrefixes))
			}
			for i, prefix := range resp.CommonPrefixes {
				if *prefix.Prefix != tc.expectedPrefix[i] {
					t.Fatalf("expected prefix %q, got %q", tc.expectedPrefix[i], *prefix.Prefix)
				}
			}
		})
	}

	// test pagination with continuation token
	t.Run("Pagination", func(t *testing.T) {
		// first request
		resp, err := s3Tester.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{
			MaxKeys: 2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !*resp.IsTruncated {
			t.Fatal("expected truncated response")
		}
		if len(resp.Contents) != 2 {
			t.Fatalf("expected 2 objects, got %d", len(resp.Contents))
		}

		// continue from where we left off
		resp, err = s3Tester.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{
			Marker:  resp.NextContinuationToken,
			MaxKeys: 100,
		})
		if err != nil {
			t.Fatal(err)
		}
		if *resp.IsTruncated {
			t.Fatal("expected non-truncated response")
		}
		if len(resp.Contents) != 4 {
			t.Fatalf("expected 4 remaining objects, got %d", len(resp.Contents))
		}
	})

	// test list objects with and without owner
	t.Run("owner", func(t *testing.T) {
		resp, err := s3Tester.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{
			MaxKeys:    1,
			FetchOwner: aws.Bool(true),
		})
		if err != nil {
			t.Fatal(err)
		} else if len(resp.Contents) == 0 {
			t.Fatal("expected at least one object")
		}

		obj := resp.Contents[0]
		if obj.Owner == nil {
			t.Fatal("expected owner to be set")
		} else if obj.Owner.ID == nil || *obj.Owner.ID == "" {
			t.Fatal("expected owner ID to be set")
		} else if obj.Owner.DisplayName == nil || *obj.Owner.DisplayName == "" {
			t.Fatal("expected owner DisplayName to be set")
		}

		resp, err = s3Tester.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{
			MaxKeys:    1,
			FetchOwner: aws.Bool(false),
		})
		if err != nil {
			t.Fatal(err)
		} else if len(resp.Contents) == 0 {
			t.Fatal("expected at least one object")
		}

		obj = resp.Contents[0]
		if obj.Owner != nil {
			t.Fatal("expected owner to be nil")
		}
	})

	// test listing from non-existent bucket
	t.Run("nonexistent bucket", func(t *testing.T) {
		_, err := s3Tester.ListObjectsV2(t.Context(), "nonexistent", nil, nil, s3.ListObjectsPage{})
		testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)
	})
}

func TestDeleteObjects(t *testing.T) {
	s3Tester := testutil.NewTester(t)

	// prepare a bucket
	bucket := "foo"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// upload a few objects
	const etag = "d41d8cd98f00b204e9800998ecf8427e"
	keys := []string{"1", "2", "3", "4", "5"}
	for _, key := range keys {
		_, err := s3Tester.PutObject(t.Context(), bucket, key, bytes.NewReader([]byte{}), nil)
		if err != nil {
			t.Fatal(err)
		}
	}

	// delete from nonexistent bucket
	_, err := s3Tester.DeleteObjects(t.Context(), "nonexistent", testutil.ObjectIdentifiers(keys...), nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	assertDeleted := func(t *testing.T, key string, deleted types.DeletedObject) {
		t.Helper()
		if *deleted.Key != key {
			t.Fatalf("expected deleted key %v, got %v", key, *deleted.Key)
		}
	}

	// attempt to delete an object with wrong conditions
	resp, err := s3Tester.DeleteObjects(t.Context(), bucket, []types.ObjectIdentifier{
		{
			Key:  aws.String("1"),
			ETag: aws.String("wrong"),
		},
		{
			Key:              aws.String("1"),
			LastModifiedTime: aws.Time(time.Now().Add(-time.Hour)),
		},
		{
			Key:  aws.String("1"),
			Size: aws.Int64(147),
		},
	}, nil) // delete object 1
	if err != nil {
		t.Fatal(err)
	} else if len(resp.Deleted) != 0 {
		t.Fatalf("expected 0 deleted object, got %d", len(resp.Deleted))
	} else if len(resp.Errors) != 3 {
		t.Fatalf("expected 3 errors, got %d", len(resp.Errors))
	}
	for _, delErr := range resp.Errors {
		if delErr.Code == nil || *delErr.Code != s3errs.ErrPreconditionFailed.Code {
			t.Fatalf("expected PreconditionFailed error, got %v", *delErr.Code)
		}
	}

	// delete object 1 with correct conditions
	o1, err := s3Tester.HeadObject(t.Context(), bucket, "1", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err = s3Tester.DeleteObjects(t.Context(), bucket, []types.ObjectIdentifier{
		{
			Key:              aws.String("1"),
			ETag:             aws.String(`"` + etag + `"`),
			LastModifiedTime: aws.Time(o1.LastModified),
			Size:             aws.Int64(o1.Size),
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	} else if len(resp.Deleted) != 1 {
		t.Fatal("expected 1 deleted object, got", len(resp.Deleted))
	}

	// delete a few objects, including one that doesn't exist
	delKeys := []string{"2", "4", "nonexistent"}
	resp, err = s3Tester.DeleteObjects(t.Context(), bucket, testutil.ObjectIdentifiers(delKeys...), nil)
	if err != nil {
		t.Fatal(err)
	} else if len(resp.Deleted) != 3 {
		t.Fatalf("expected 3 deleted objects, got %d", len(resp.Deleted))
	}
	assertDeleted(t, "2", resp.Deleted[0])
	assertDeleted(t, "4", resp.Deleted[1])
	assertDeleted(t, "nonexistent", resp.Deleted[2])

	// verify deleted objects are gone and others remain
	objs, err := s3Tester.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
	if err != nil {
		t.Fatal(err)
	} else if *objs.KeyCount != 2 {
		t.Fatalf("expected 2 remaining objects, got %d", *objs.KeyCount)
	} else if *objs.Contents[0].Key != "3" || *objs.Contents[1].Key != "5" {
		t.Fatalf("remaining objects mismatch: %+v", objs.Contents)
	}

	// delete the remaining ones using 'quiet' mode
	resp, err = s3Tester.DeleteObjects(t.Context(), bucket, testutil.ObjectIdentifiers("3", "5"), aws.Bool(true))
	if err != nil {
		t.Fatal(err)
	} else if len(resp.Deleted) != 0 {
		t.Fatalf("expected 0 deleted objects in quiet mode, got %d", len(resp.Deleted))
	} else if len(resp.Errors) != 0 {
		t.Fatalf("expected 0 errors in quiet mode, got %d", len(resp.Errors))
	}

	// verify all objects are gone
	objs, err = s3Tester.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
	if err != nil {
		t.Fatal(err)
	} else if len(objs.Contents) != 0 {
		t.Fatalf("expected 0 remaining objects, got %d", len(objs.Contents))
	}
}

func TestSyncMetadata(t *testing.T) {
	memSDK := testutil.NewMemorySDK()
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	siaBackend, err := sia.New(t.Context(), memSDK, store, dir, sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	s3Tester := testutil.NewTester(t, testutil.WithBackend(siaBackend))

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, bucket)

	// upload an object and simulate the background upload to Sia
	data := frand.Bytes(64)
	_, err = s3Tester.PutObject(t.Context(), bucket, "obj", bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	siaObj, err := memSDK.AddObject(t.Context(), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	obj, err := store.GetObject(bid, "obj", s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	} else if obj.FileName == nil {
		t.Fatal("expected pending upload to have a filename")
	}
	sealed, err := memSDK.SealObject(siaObj)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MarkObjectUploaded(bid, "obj", "", obj.ContentMD5, sealed, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}

	// record the original sealed object
	origObj, err := store.GetObject(bid, "obj", s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	}
	origSealed := *origObj.SiaObject

	// inject a deleted event followed by a matching update event
	eventTime := time.Now().Truncate(time.Second)
	deletedKey := stypes.Hash256{1, 2, 3}

	// record a snapshot whose Sia object matches the deleted event
	if snap, _, err := store.CreateSnapshot(false); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSnapshotPinning(snap.ID, deletedKey, snap.ObjectCount); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSnapshotPinned(deletedKey); err != nil {
		t.Fatal(err)
	}

	memSDK.SetEvents([]sdk.ObjectEvent{
		{
			ID:        deletedKey,
			Deleted:   true,
			UpdatedAt: eventTime,
		},
		{
			ID:        sealed.ID(),
			UpdatedAt: eventTime.Add(time.Second),
			Object:    siaObj,
		},
	})
	siaBackend.SyncMetadata(t.Context())

	// cursor should advance to the last event
	cursor, err := store.ObjectsCursor()
	if err != nil {
		t.Fatal(err)
	}
	if !cursor.After.Equal(eventTime.Add(time.Second)) {
		t.Fatalf("expected cursor at %v, got %v", eventTime.Add(time.Second), cursor.After)
	}
	if cursor.Key != sealed.ID() {
		t.Fatalf("expected cursor key %v, got %v", sealed.ID(), cursor.Key)
	}

	// the deleted event removed the snapshot referencing the deleted object
	if snapshots, err := store.ListSnapshots(); err != nil {
		t.Fatal(err)
	} else if len(snapshots) != 0 {
		t.Fatal("unexpected", len(snapshots))
	}

	// the object's sia_object should have been re-sealed by the sync
	objAfter, err := store.GetObject(bid, "obj", s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(*objAfter.SiaObject, origSealed) {
		t.Fatal("sia_object should have been updated by sync")
	}
	if objAfter.SiaObject.ID != sealed.ID() {
		t.Fatal("sia_object ID should not change after sync")
	}

	// a second sync with no new events should be a no-op
	siaBackend.SyncMetadata(t.Context())
	cursor2, err := store.ObjectsCursor()
	if err != nil {
		t.Fatal(err)
	}
	if cursor2 != cursor {
		t.Fatal("cursor should not change on no-op sync")
	}

	// uploads and pins an object tagged as a snapshot backup to the SDK
	// without recording it locally
	uploadSnapshotObject := func(meta objects.SnapshotMetadata) *sdk.Object {
		t.Helper()
		raw, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		obj, err := memSDK.Upload(t.Context(), sdk.NewEmptyObject().WithMetadata(raw),
			bytes.NewReader(frand.Bytes(8)))
		if err != nil {
			t.Fatal(err)
		}
		if err := memSDK.PinObject(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
		return obj
	}
	snapMeta := objects.SnapshotMetadata{
		Type:       objects.SnapshotType,
		CreatedAt:  eventTime,
		DBVersion:  store.DBVersion(),
		Encoding:   objects.SnapshotEncodingGzip,
		Generation: 1,
	}

	// record one snapshot object locally, leak another with no local record
	recorded := uploadSnapshotObject(snapMeta)
	if rec, _, err := store.CreateSnapshot(false); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSnapshotPinning(rec.ID, memSDK.ObjectID(recorded), rec.ObjectCount); err != nil {
		t.Fatal(err)
	} else if err := store.MarkSnapshotPinned(memSDK.ObjectID(recorded)); err != nil {
		t.Fatal(err)
	}
	leaked := uploadSnapshotObject(snapMeta)

	// the sync leaves both objects pinned and adopts the leaked one, an object
	// without a local record may be a snapshot made by a previous database
	memSDK.SetEvents([]sdk.ObjectEvent{
		{ID: memSDK.ObjectID(recorded), UpdatedAt: eventTime.Add(2 * time.Second), Object: recorded},
		{ID: memSDK.ObjectID(leaked), UpdatedAt: eventTime.Add(3 * time.Second), Object: leaked},
	})
	siaBackend.SyncMetadata(t.Context())
	if !memSDK.Pinned(memSDK.ObjectID(leaked)) {
		t.Fatal("expected leaked snapshot object to stay pinned")
	} else if !memSDK.Pinned(memSDK.ObjectID(recorded)) {
		t.Fatal("expected recorded snapshot object to stay pinned")
	}
	if snapshots, err := store.ListSnapshots(); err != nil {
		t.Fatal(err)
	} else if len(snapshots) != 2 {
		t.Fatal("unexpected", len(snapshots))
	} else if snapshots[0].SiaObjectID != memSDK.ObjectID(recorded) {
		t.Fatal("mismatch", snapshots[0].SiaObjectID)
	} else if snapshots[1].SiaObjectID != memSDK.ObjectID(leaked) {
		t.Fatal("mismatch", snapshots[1].SiaObjectID)
	}

	// an unknown snapshot object is adopted even while an upload is in flight,
	// and the cursor advances past its event
	foreign := uploadSnapshotObject(snapMeta)
	pending, _, err := store.CreateSnapshot(false)
	if err != nil {
		t.Fatal(err)
	}
	memSDK.SetEvents([]sdk.ObjectEvent{
		{ID: memSDK.ObjectID(recorded), UpdatedAt: eventTime.Add(4 * time.Second), Object: recorded},
		{ID: memSDK.ObjectID(foreign), UpdatedAt: eventTime.Add(5 * time.Second), Object: foreign},
	})
	siaBackend.SyncMetadata(t.Context())
	if !memSDK.Pinned(memSDK.ObjectID(foreign)) {
		t.Fatal("expected unknown snapshot object to stay pinned")
	}
	// both adopted snapshots share the stamp from their metadata, so they sort
	// behind the locally recorded one and ties list the later adoption first
	if snapshots, err := store.ListSnapshots(); err != nil {
		t.Fatal(err)
	} else if len(snapshots) != 3 {
		t.Fatal("unexpected", len(snapshots))
	} else if snapshots[0].SiaObjectID != memSDK.ObjectID(recorded) {
		t.Fatal("mismatch", snapshots[0].SiaObjectID)
	} else if snapshots[1].SiaObjectID != memSDK.ObjectID(foreign) {
		t.Fatal("mismatch", snapshots[1].SiaObjectID)
	} else if snapshots[2].SiaObjectID != memSDK.ObjectID(leaked) {
		t.Fatal("mismatch", snapshots[2].SiaObjectID)
	}
	if cursor, err := store.ObjectsCursor(); err != nil {
		t.Fatal(err)
	} else if !cursor.After.Equal(eventTime.Add(5 * time.Second)) {
		t.Fatalf("expected cursor at %v, got %v", eventTime.Add(5*time.Second), cursor.After)
	}

	// the in-flight record carries its object's ID and completes from the
	// object's event
	pendingObj := uploadSnapshotObject(snapMeta)
	if err := store.MarkSnapshotPinning(pending.ID, memSDK.ObjectID(pendingObj), pending.ObjectCount); err != nil {
		t.Fatal(err)
	}
	memSDK.SetEvents([]sdk.ObjectEvent{
		{ID: memSDK.ObjectID(pendingObj), UpdatedAt: eventTime.Add(6 * time.Second), Object: pendingObj},
	})
	siaBackend.SyncMetadata(t.Context())
	if snapshots, err := store.ListSnapshots(); err != nil {
		t.Fatal(err)
	} else if len(snapshots) != 4 {
		t.Fatal("unexpected", len(snapshots))
	} else if snapshots[0].ID != pending.ID {
		t.Fatal("mismatch", snapshots[0].ID)
	} else if snapshots[0].SiaObjectID != memSDK.ObjectID(pendingObj) {
		t.Fatal("mismatch", snapshots[0].SiaObjectID)
	}

	// a tagged object with metadata s3d can't have written is left pinned
	// instead of adopted, and the cursor still advances past it
	malformed := uploadSnapshotObject(objects.SnapshotMetadata{Type: objects.SnapshotType})
	memSDK.SetEvents([]sdk.ObjectEvent{
		{ID: memSDK.ObjectID(malformed), UpdatedAt: eventTime.Add(7 * time.Second), Object: malformed},
	})
	siaBackend.SyncMetadata(t.Context())
	if !memSDK.Pinned(memSDK.ObjectID(malformed)) {
		t.Fatal("expected malformed snapshot object to stay pinned")
	}
	if snapshots, err := store.ListSnapshots(); err != nil {
		t.Fatal(err)
	} else if len(snapshots) != 4 {
		t.Fatal("unexpected", len(snapshots))
	}
	if cursor, err := store.ObjectsCursor(); err != nil {
		t.Fatal(err)
	} else if !cursor.After.Equal(eventTime.Add(7 * time.Second)) {
		t.Fatalf("expected cursor at %v, got %v", eventTime.Add(7*time.Second), cursor.After)
	}

	// a generation near the int64 limit would overflow the counter on
	// adoption, the object is left pinned and the cursor still advances
	overflowMeta := snapMeta
	overflowMeta.Generation = math.MaxInt64
	overflow := uploadSnapshotObject(overflowMeta)
	memSDK.SetEvents([]sdk.ObjectEvent{
		{ID: memSDK.ObjectID(overflow), UpdatedAt: eventTime.Add(8 * time.Second), Object: overflow},
	})
	siaBackend.SyncMetadata(t.Context())
	if !memSDK.Pinned(memSDK.ObjectID(overflow)) {
		t.Fatal("expected overflow snapshot object to stay pinned")
	}
	if snapshots, err := store.ListSnapshots(); err != nil {
		t.Fatal(err)
	} else if len(snapshots) != 4 {
		t.Fatal("unexpected", len(snapshots))
	}
	if cursor, err := store.ObjectsCursor(); err != nil {
		t.Fatal(err)
	} else if !cursor.After.Equal(eventTime.Add(8 * time.Second)) {
		t.Fatalf("expected cursor at %v, got %v", eventTime.Add(8*time.Second), cursor.After)
	}
}

func TestCopyAndDeleteObject(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s3Tester := testutil.NewCustomTester(t, dir, store, testutil.NewMemorySDK(), log)

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// upload an object
	data := frand.Bytes(256)
	_, err = s3Tester.PutObject(t.Context(), bucket, "src", bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}

	// find the file on disk
	uploadsDir := filepath.Join(dir, sia.UploadsDirectory)
	entries, err := os.ReadDir(uploadsDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected 1 upload file, got %d", len(entries))
	}
	uploadFile := entries[0].Name()

	// copy src -> dst
	_, err = s3Tester.CopyObject(t.Context(), bucket, "src", bucket, "dst", types.MetadataDirectiveCopy, nil)
	if err != nil {
		t.Fatal(err)
	}

	// delete the source
	if err := s3Tester.DeleteObject(t.Context(), bucket, "src"); err != nil {
		t.Fatal(err)
	}

	// file should still exist on disk (dst still references it)
	if _, err := os.Stat(filepath.Join(uploadsDir, uploadFile)); err != nil {
		t.Fatalf("expected upload file to still exist after deleting src, got: %v", err)
	}

	// download the destination and verify contents
	obj, err := s3Tester.GetObject(t.Context(), bucket, "dst", nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(obj.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("downloaded data does not match original")
	}

	// delete the destination
	if err := s3Tester.DeleteObject(t.Context(), bucket, "dst"); err != nil {
		t.Fatal(err)
	}

	// file should now be gone from disk
	if _, err := os.Stat(filepath.Join(uploadsDir, uploadFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected upload file to be deleted, got: %v", err)
	}
}

// TestOverwritePendingObjectCleansUpFile asserts that overwriting a pending
// object removes its previous file from the uploads directory, across the
// PutObject, CopyObject, and CompleteMultipartUpload paths. It also asserts
// that a file shared with another object (via CopyObject) is not removed.
func TestOverwritePendingObjectCleansUpFile(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s3Tester := testutil.NewCustomTester(t, dir, store, testutil.NewMemorySDK(), log)

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, bucket)

	uploadsDir := filepath.Join(dir, sia.UploadsDirectory)
	pendingFilename := func(t *testing.T, object string) string {
		t.Helper()
		obj, err := store.GetObject(bid, object, s3.NoVersion(), nil)
		if err != nil {
			t.Fatal(err)
		} else if obj.FileName == nil {
			t.Fatalf("expected %q to have a pending filename", object)
		}
		return *obj.FileName
	}
	assertRemoved := func(t *testing.T, filename string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(uploadsDir, filename)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("expected pending file %q to be removed, got: %v", filename, err)
		}
	}
	assertExists := func(t *testing.T, filename string) {
		t.Helper()
		if _, err := os.Stat(filepath.Join(uploadsDir, filename)); err != nil {
			t.Fatalf("expected pending file %q to exist, got: %v", filename, err)
		}
	}

	// PutObject over a pending object removes the previous file
	if _, err := s3Tester.PutObject(t.Context(), bucket, "put", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	putFile := pendingFilename(t, "put")
	if _, err := s3Tester.PutObject(t.Context(), bucket, "put", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	assertRemoved(t, putFile)

	// CopyObject onto a pending object removes the destination's previous
	// file while preserving the source's file
	if _, err := s3Tester.PutObject(t.Context(), bucket, "copy-src", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s3Tester.PutObject(t.Context(), bucket, "copy-dst", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	srcFile := pendingFilename(t, "copy-src")
	dstFile := pendingFilename(t, "copy-dst")
	if _, err := s3Tester.CopyObject(t.Context(), bucket, "copy-src", bucket, "copy-dst", types.MetadataDirectiveCopy, nil); err != nil {
		t.Fatal(err)
	}
	assertRemoved(t, dstFile)
	assertExists(t, srcFile)

	// overwriting the source of a copy must not delete the shared file
	// while the destination still references it
	if _, err := s3Tester.PutObject(t.Context(), bucket, "copy-src", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	assertExists(t, srcFile)

	// CompleteMultipartUpload over a pending object removes the previous file
	if _, err := s3Tester.PutObject(t.Context(), bucket, "mp", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	mpFile := pendingFilename(t, "mp")
	mu, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, "mp", nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID := *mu.UploadId
	up, err := s3Tester.UploadPart(t.Context(), bucket, "mp", uploadID, 1, bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, "mp", uploadID, []types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up.ETag},
	}); err != nil {
		t.Fatal(err)
	}
	assertRemoved(t, mpFile)

	// PutObject over a completed multipart object removes the upload
	// directory and clears object_parts so no stale rows are left pointing
	// at deleted files
	mpDir := pendingFilename(t, "mp")
	if _, err := s3Tester.PutObject(t.Context(), bucket, "mp", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	assertRemoved(t, mpDir)
	parts, err := store.ObjectPartsByName(bid, "mp", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 0 {
		t.Fatalf("expected object_parts to be empty after overwrite, got %d", len(parts))
	}
}

func TestDiskUsageLimit(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	const limit = 500
	memSDK := testutil.NewMemorySDK()
	memSDK.SetSlabSize(100)
	backend, err := sia.New(t.Context(), memSDK, store, dir,
		sia.WithUploadDisabled(),
		sia.WithDiskUsageLimit(limit),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// uploads under the limit succeed even if they push usage over it
	_, err = s3Tester.PutObject(t.Context(), bucket, "a", bytes.NewReader(frand.Bytes(400)), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.PutObject(t.Context(), bucket, "b", bytes.NewReader(frand.Bytes(200)), nil)
	if err != nil {
		t.Fatal(err)
	}

	// CopyObject does not create new disk data so it must not block
	copyCtx, copyCancel := context.WithTimeout(t.Context(), time.Second)
	defer copyCancel()
	if _, err := s3Tester.CopyObject(copyCtx, bucket, "a", bucket, "a-copy", types.MetadataDirectiveCopy, nil); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := s3Tester.PutObject(t.Context(), bucket, "c", bytes.NewReader(frand.Bytes(10)), nil)
		done <- err
	}()

	select {
	case err := <-done:
		t.Fatalf("expected upload to block while usage exceeds the limit, got %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	// the upload completes the data transfer to Sia but the file stays on
	// disk until the pin loop releases it; both are required before the
	// blocked PUT can fit under the limit
	backend.UploadObjects(t.Context())
	backend.PinObjects(t.Context())

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for upload to resume")
	}
}

func TestDiskUsageLimitTimeout(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	const limit = 500
	memSDK := testutil.NewMemorySDK()
	memSDK.SetSlabSize(100)
	backend, err := sia.New(t.Context(), memSDK, store, dir,
		sia.WithUploadDisabled(),
		sia.WithDiskUsageLimit(limit),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	backend.SetDiskUsageTimeout(100 * time.Millisecond)
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, bucket)

	// push usage over the limit
	if _, err := s3Tester.PutObject(t.Context(), bucket, "a", bytes.NewReader(frand.Bytes(600)), nil); err != nil {
		t.Fatal(err)
	}

	// a put blocked at the limit fails with SlowDown once the wait times out
	data := frand.Bytes(10)
	_, err = backend.PutObject(t.Context(), bid, "b", bytes.NewReader(data), s3.PutObjectOptions{ContentLength: int64(len(data))})
	if !errors.Is(err, s3errs.ErrSlowDown) {
		t.Fatal("unexpected", err)
	}

	// a blocked put unblocks when its context is cancelled before the timeout
	backend.SetDiskUsageTimeout(time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	_, err = backend.PutObject(ctx, bid, "c", bytes.NewReader(data), s3.PutObjectOptions{ContentLength: int64(len(data))})
	if !errors.Is(err, context.Canceled) {
		t.Fatal("unexpected", err)
	}
}

func TestDiskUsageLimitOngoingMultipartUpload(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	const limit = 20
	backend, err := sia.New(t.Context(), testutil.NewMemorySDK(), store, dir,
		sia.WithUploadDisabled(),
		sia.WithDiskUsageLimit(limit),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const (
		bucket = "bucket"
		object = "multipart"
	)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// put a source object for the UploadPartCopy below
	srcData := frand.Bytes(limit / 2)
	if _, err := s3Tester.PutObject(t.Context(), bucket, "src", bytes.NewReader(srcData), nil); err != nil {
		t.Fatal(err)
	}

	resp, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}

	// first part pushes usage to the limit
	if _, err := s3Tester.UploadPart(t.Context(), bucket, object, *resp.UploadId, 1, frand.Bytes(limit/2)); err != nil {
		t.Fatal(err)
	}

	// subsequent parts of the same upload are allowed to exceed the limit
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := s3Tester.UploadPart(ctx, bucket, object, *resp.UploadId, 2, frand.Bytes(limit/2)); err != nil {
		t.Fatal(err)
	}

	// UploadPartCopy should also be allowed to exceed the limit for
	// an ongoing multipart upload
	if _, err := s3Tester.UploadPartCopy(ctx, bucket, "src", bucket, object, *resp.UploadId, testutil.UploadPartCopyOptions{
		PartNumber: 3,
		Range:      &s3.ObjectRange{Start: 0, Length: int64(len(srcData))},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDiskUsageLimitOverwriteCleanup(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	const limit = 200
	backend, err := sia.New(t.Context(), testutil.NewMemorySDK(), store, dir,
		sia.WithUploadDisabled(),
		sia.WithDiskUsageLimit(limit),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// without overwrite cleanup, the third put would block at the limit
	for range 3 {
		if _, err := s3Tester.PutObject(t.Context(), bucket, "obj", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
			t.Fatal(err)
		}
	}

	// only the current pending object should remain on disk
	entries, err := os.ReadDir(filepath.Join(dir, sia.UploadsDirectory))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected 1 file in uploads directory, got %d: %v", len(entries), names)
	}

	// re-open the database to assert the persisted disk usage
	store2, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store2.Close() })
	usage, err := store2.DiskUsage()
	if err != nil {
		t.Fatal(err)
	}
	if usage != 100 {
		t.Fatalf("expected persisted disk usage 100, got %d", usage)
	}
}

func newDiskUsageBackend(t *testing.T, memSDK sia.SDK, opts ...sia.Option) (*sia.Sia, s3.BucketID) {
	t.Helper()
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), zaptest.NewLogger(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	backend, err := sia.New(t.Context(), memSDK, store, dir, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	backend.SetDiskSpace(math.MaxUint64, math.MaxUint64)
	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	} else if err := store.CreateBucket(testutil.AccessKeyID, "bucket", false); err != nil {
		t.Fatal(err)
	}
	return backend, bucketID(t, store, "bucket")
}

func TestDiskUsageDrainNudge(t *testing.T) {
	backend, bid := newDiskUsageBackend(t, testutil.NewMemorySDK(), sia.WithDiskUsageLimit(1), sia.WithUploadDeadline(0))

	// a copy waiting on its pending source reads it from Sia once flushed
	if _, err := backend.PutObject(t.Context(), bid, "src", bytes.NewReader([]byte("x")), s3.PutObjectOptions{ContentLength: 1}); err != nil {
		t.Fatal(err)
	}
	dst, err := backend.CreateMultipartUpload(t.Context(), bid, "copy", s3.CreateMultipartUploadOptions{})
	if err != nil {
		t.Fatal(err)
	} else if _, err := backend.UploadPartCopy(t.Context(), bid, "src", s3.NoVersion(), bid, "copy", dst.UploadID, s3.UploadPartCopyOptions{PartNumber: 1}); err != nil {
		t.Fatal(err)
	} else if err := backend.AbortMultipartUpload(t.Context(), bid, "copy", dst.UploadID); err != nil {
		t.Fatal(err)
	}

	// a put waiting on a pending object flushes it
	for _, key := range []string{"a", "b"} {
		if _, err := backend.PutObject(t.Context(), bid, key, bytes.NewReader([]byte("x")), s3.PutObjectOptions{ContentLength: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if stats, err := backend.UploadStats(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats.UploadedObjects < 1 || stats.BufferUsed > 1 {
		t.Fatal("unexpected", stats)
	}

	// a multipart upload larger than the limit completes through the S3 API
	const partSize = int(s3.MinUploadPartSize)
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend), testutil.WithServiceOptions(func(o *service.Options) {
		o.RetryMaxAttempts = 1
	}))
	u, err := s3Tester.CreateMultipartUpload(t.Context(), "bucket", "large", nil)
	if err != nil {
		t.Fatal(err)
	}
	data := frand.Bytes(3 * partSize)
	parts := make([]types.CompletedPart, 3)
	errs := make([]error, len(parts))
	var wg sync.WaitGroup
	for i := range parts {
		wg.Go(func() {
			res, err := s3Tester.UploadPart(t.Context(), "bucket", "large", *u.UploadId, int32(i+1), data[i*partSize:(i+1)*partSize])
			if err != nil {
				errs[i] = err
				return
			}
			parts[i] = types.CompletedPart{PartNumber: aws.Int32(int32(i + 1)), ETag: res.ETag}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.CompleteMultipartUpload(t.Context(), "bucket", "large", *u.UploadId, parts); err != nil {
		t.Fatal(err)
	}

	// the object has left the buffer once the next put is admitted
	if _, err := s3Tester.PutObject(t.Context(), "bucket", "c", bytes.NewReader([]byte("x")), nil); err != nil {
		t.Fatal(err)
	} else if stats, err := backend.UploadStats(t.Context()); err != nil {
		t.Fatal(err)
	} else if stats.MultipartSize != 0 || stats.BufferUsed > 1 {
		t.Fatal("unexpected", stats)
	}
	obj, err := s3Tester.GetObject(t.Context(), "bucket", "large", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer obj.Body.Close()
	if got, err := io.ReadAll(obj.Body); err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(got, data) {
		t.Fatal("mismatch")
	}
}

func TestDiskUsageFlushRetry(t *testing.T) {
	for _, mode := range []string{"failure", "storage"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				memSDK := testutil.NewMemorySDK()
				core, logs := observer.New(zap.WarnLevel)
				backend, bid := newDiskUsageBackend(t, memSDK, sia.WithDiskUsageLimit(1), sia.WithLogger(zap.New(core)))
				backend.SetDiskUsageTimeout(100 * time.Millisecond)
				put := func(key string) error {
					_, err := backend.PutObject(t.Context(), bid, key, bytes.NewReader([]byte("x")), s3.PutObjectOptions{ContentLength: 1})
					return err
				}
				message := "failed to create packed upload"
				if mode == "failure" {
					memSDK.SetFailUploads(true)
				} else {
					message = "insufficient remaining storage, skipped upload groups"
					memSDK.SetRemainingStorage(0)
				}
				if err := put("pending"); err != nil {
					t.Fatal(err)
				}
				for range 3 {
					if err := put("blocked"); !errors.Is(err, s3errs.ErrSlowDown) {
						t.Fatal("unexpected", err)
					}
				}
				if n := logs.FilterMessage(message).Len(); n != 1 {
					t.Fatal("unexpected flush attempts", n)
				}
				memSDK.SetFailUploads(false)
				memSDK.SetRemainingStorage(1)
				backend.SetDiskUsageTimeout(2 * time.Second)
				if err := put("blocked"); err != nil {
					t.Fatal(err)
				}
			})
		})
	}

	t.Run("delete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			memSDK := testutil.NewMemorySDK()
			backend, bid := newDiskUsageBackend(t, memSDK, sia.WithDiskUsageLimit(3))
			put := func(key string, size int64) error {
				_, err := backend.PutObject(t.Context(), bid, key, bytes.NewReader(make([]byte, size)), s3.PutObjectOptions{ContentLength: size})
				return err
			}
			if err := put("first", 2); err != nil {
				t.Fatal(err)
			} else if err := put("second", 1); err != nil {
				t.Fatal(err)
			}

			deleted := make(chan error, 1)
			memSDK.SetAddHook(sync.OnceFunc(func() {
				_, err := backend.DeleteObject(t.Context(), bid, s3.ObjectID{Key: "second"}, s3.DeleteObjectOptions{})
				deleted <- err
			}))
			if err := put("third", 3); err != nil {
				t.Fatal(err)
			} else if err := <-deleted; err != nil {
				t.Fatal(err)
			}

			synctest.Wait()
			start := time.Now()
			if err := put("fourth", 1); err != nil {
				t.Fatal(err)
			} else if elapsed := time.Since(start); elapsed != 0 {
				t.Fatal("unexpected flush delay", elapsed)
			} else if stats, err := backend.UploadStats(t.Context()); err != nil {
				t.Fatal(err)
			} else if stats.FailedUploads != 0 {
				t.Fatal("unexpected failed uploads", stats.FailedUploads)
			}
		})
	})
}

func TestDiskUsageOwnBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = s3.MinUploadPartSize + 2
		backend, bid := newDiskUsageBackend(t, testutil.NewMemorySDK(), sia.WithDiskUsageLimit(uint64(limit)))
		create := func() s3.UploadID {
			t.Helper()
			u, err := backend.CreateMultipartUpload(t.Context(), bid, "key", s3.CreateMultipartUploadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			return u.UploadID
		}
		data := make([]byte, limit)
		part := func(id s3.UploadID, number int, size int64) (*s3.UploadPartResult, error) {
			return backend.UploadPart(t.Context(), bid, "key", id, bytes.NewReader(data[:size]), s3.UploadPartOptions{PartNumber: number, ContentLength: size})
		}

		if _, err := backend.PutObject(t.Context(), bid, "pending", bytes.NewReader(data[:1]), s3.PutObjectOptions{ContentLength: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := backend.CopyObject(t.Context(), bid, "pending", s3.NoVersion(), bid, "alias", s3.CopyObjectOptions{}); err != nil {
			t.Fatal(err)
		}
		a := create()
		b := create()
		first, err := part(a, 1, limit-2)
		if err != nil {
			t.Fatal(err)
		} else if _, err := part(b, 1, limit); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := part(a, 2, limit)
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatal("expected second part to wait", err)
		default:
		}
		if stats, err := backend.UploadStats(t.Context()); err != nil {
			t.Fatal(err)
		} else if stats.PendingObjects != 2 || stats.UploadedObjects != 0 {
			t.Fatal("unexpected flush while another upload held the limit", stats)
		}
		if err := backend.AbortMultipartUpload(t.Context(), bid, "key", b); err != nil {
			t.Fatal(err)
		} else if err := <-done; err != nil {
			t.Fatal(err)
		}

		last, err := part(a, 3, 1)
		if err != nil {
			t.Fatal(err)
		}
		second := md5.Sum(data)
		parts := []s3.CompleteMultipartPart{
			{PartNumber: 1, ETag: s3.FormatETag(first.ContentMD5[:], 0)},
			{PartNumber: 2, ETag: s3.FormatETag(second[:], 0)},
			{PartNumber: 3, ETag: s3.FormatETag(last.ContentMD5[:], 0)},
		}
		if _, err := backend.CompleteMultipartUpload(t.Context(), bid, "key", a, parts, s3.CompleteMultipartUploadOptions{}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDiskUsageFreeSpace(t *testing.T) {
	const margin = 64 << 20 // 64 MiB
	backend, store := testutil.NewBackend(t)
	if err := store.CreateBucket(testutil.AccessKeyID, "bucket", false); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, "bucket")
	backend.SetDiskUsageTimeout(0)
	backend.SetDiskSpace(margin, margin+1)
	body := bytes.NewReader([]byte("x"))
	put := func(length, bound int64) error {
		_, err := backend.PutObject(t.Context(), bid, "key", body, s3.PutObjectOptions{ContentLength: length, MaxContentLength: bound})
		return err
	}
	if err := put(1, 0); !errors.Is(err, s3errs.ErrSlowDown) {
		t.Fatal("unexpected", err)
	}
	select {
	case <-backend.UploadWake():
		t.Fatal("requested a flush with an empty buffer")
	default:
	}
	if err := put(2, 0); !errors.Is(err, s3errs.ErrEntityTooLarge) {
		t.Fatal("unexpected", err)
	} else if err := put(-1, 2); !errors.Is(err, s3errs.ErrSlowDown) {
		t.Fatal("unexpected", err)
	} else if body.Len() != 1 {
		t.Fatal("read rejected body")
	}

	backend.SetDiskSpace(0, margin+2)
	if err := put(2, 0); !errors.Is(err, s3errs.ErrSlowDown) {
		t.Fatal("unexpected", err)
	} else if _, err := backend.PutObject(t.Context(), bid, "empty", bytes.NewReader(nil), s3.PutObjectOptions{}); err != nil {
		t.Fatal(err)
	}

	backend.SetDiskSpace(0, 0)
	if _, err := backend.PutObject(t.Context(), bid, "replacement", bytes.NewReader([]byte("y")), s3.PutObjectOptions{ContentLength: 1}); err != nil {
		t.Fatal(err)
	}

	backend.SetDiskSpace(margin+1, margin+1)
	if err := put(1, 0); err != nil {
		t.Fatal(err)
	}

	// a copy fails when its source is replaced while it waits
	dst, err := backend.CreateMultipartUpload(t.Context(), bid, "copy", s3.CreateMultipartUploadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	backend.SetDiskUsageTimeout(time.Minute)
	backend.SetDiskSpace(margin, margin+1)
	done := make(chan error, 1)
	go func() {
		_, err := backend.UploadPartCopy(t.Context(), bid, "key", s3.NoVersion(), bid, "copy", dst.UploadID, s3.UploadPartCopyOptions{PartNumber: 1})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatal("expected copy to wait", err)
	case <-backend.UploadWake():
	case <-time.After(5 * time.Second):
		t.Fatal("missing upload wake")
	}
	if _, err := backend.CopyObject(t.Context(), bid, "replacement", s3.NoVersion(), bid, "key", s3.CopyObjectOptions{}); err != nil {
		t.Fatal(err)
	}
	backend.SetDiskSpace(margin+1, margin+1)
	if err := <-done; !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("unexpected", err)
	}

	synctest.Test(t, func(t *testing.T) {
		memSDK := testutil.NewMemorySDK()
		live, bid := newDiskUsageBackend(t, memSDK)
		data := make([]byte, 12)
		u, err := live.CreateMultipartUpload(t.Context(), bid, "parts", s3.CreateMultipartUploadOptions{})
		if err != nil {
			t.Fatal(err)
		} else if _, err := live.UploadPart(t.Context(), bid, "parts", u.UploadID, bytes.NewReader(data), s3.UploadPartOptions{PartNumber: 1, ContentLength: 12}); err != nil {
			t.Fatal(err)
		} else if _, err := live.PutObject(t.Context(), bid, "small", bytes.NewReader(data[:1]), s3.PutObjectOptions{ContentLength: 1}); err != nil {
			t.Fatal(err)
		} else if _, err := live.CopyObject(t.Context(), bid, "small", s3.NoVersion(), bid, "alias", s3.CopyObjectOptions{}); err != nil {
			t.Fatal(err)
		}

		live.SetDiskSpace(margin+10, math.MaxUint64)
		done := make(chan error, 1)
		go func() {
			_, err := live.PutObject(t.Context(), bid, "blocked", bytes.NewReader(data), s3.PutObjectOptions{ContentLength: 12})
			done <- err
		}()
		synctest.Wait()
		if stats, err := live.UploadStats(t.Context()); err != nil {
			t.Fatal(err)
		} else if stats.PendingObjects != 2 || stats.UploadedObjects != 0 {
			t.Fatal("flushed without enough pending bytes", stats)
		}

		memSDK.SetPinHook(func(*sdk.Object) { live.SetDiskSpace(margin+12, math.MaxUint64) })
		live.SetDiskSpace(margin+11, math.MaxUint64)
		start := time.Now()
		if err := <-done; err != nil {
			t.Fatal(err)
		} else if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatal("unexpected flush delay", elapsed)
		}
	})
}

func TestTransferStats(t *testing.T) {
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	memSDK := testutil.NewMemorySDK()
	memSDK.SetSlabSize(100)
	backend, err := sia.New(t.Context(), memSDK, store, dir,
		sia.WithUploadDisabled(),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	uploadStats := func() s3.UploadStats {
		t.Helper()
		stats, err := backend.UploadStats(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return stats
	}

	// nothing has moved yet and no limit is configured
	if st := uploadStats(); st.BufferUsed != 0 || st.BufferLimit != 0 {
		t.Fatalf("expected an empty unlimited buffer, got %d of %d", st.BufferUsed, st.BufferLimit)
	} else if st.Transfer.IngressBytes != 0 {
		t.Fatalf("expected no transferred bytes, got %d ingress", st.Transfer.IngressBytes)
	}

	// the request body counts as ingress and the staged file as buffer usage
	if _, err := s3Tester.PutObject(t.Context(), bucket, "obj", bytes.NewReader(frand.Bytes(100)), nil); err != nil {
		t.Fatal(err)
	}
	if st := uploadStats(); st.BufferUsed != 100 {
		t.Fatalf("expected 100 bytes buffered, got %d", st.BufferUsed)
	} else if st.Transfer.IngressBytes != 100 {
		t.Fatalf("expected 100 bytes of ingress, got %d", st.Transfer.IngressBytes)
	} else if st.Transfer.IngressActive != 0 {
		t.Fatalf("expected no active ingress streams, got %d", st.Transfer.IngressActive)
	}

	backend.UploadObjects(t.Context())
	if st := uploadStats(); st.BufferUsed != 100 {
		t.Fatalf("expected 100 bytes still buffered, got %d", st.BufferUsed)
	} else if st.Transfer.ActiveUploads != nil {
		t.Fatalf("expected no active uploads, got %d", len(st.Transfer.ActiveUploads))
	}

	backend.PinObjects(t.Context())
	if st := uploadStats(); st.BufferUsed != 0 {
		t.Fatalf("expected the buffer to be released, got %d", st.BufferUsed)
	}
}

func TestDeleteObjectUnpin(t *testing.T) {
	memSDK := testutil.NewMemorySDK()
	memSDK.SetSlabSize(32)
	log := zaptest.NewLogger(t)
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	if err := store.CreateUser(testutil.Owner); err != nil {
		t.Fatal(err)
	} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
		t.Fatal(err)
	}

	siaBackend, err := sia.New(t.Context(), memSDK, store, dir, sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { siaBackend.Close() })

	// complete a metadata sync so orphan processing is enabled
	siaBackend.SyncMetadata(t.Context())

	s3Tester := testutil.NewTester(t, testutil.WithBackend(siaBackend))

	const bucket = "bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// upload object A
	data := frand.Bytes(64)
	_, err = s3Tester.PutObject(t.Context(), bucket, "A", bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	siaBackend.UploadObjects(t.Context())

	// verify SDK has the object pinned
	if memSDK.ObjectCount() != 1 {
		t.Fatalf("expected 1 pinned object, got %d", memSDK.ObjectCount())
	}

	// copy A to B (shares same sia_object_id)
	_, err = s3Tester.CopyObject(t.Context(), bucket, "A", bucket, "B", types.MetadataDirectiveCopy, nil)
	if err != nil {
		t.Fatal(err)
	}

	// delete A - should NOT unpin since B still references the same sia_object_id
	if err := s3Tester.DeleteObject(t.Context(), bucket, "A"); err != nil {
		t.Fatal(err)
	}
	siaBackend.ProcessOrphans(t.Context())
	if memSDK.ObjectCount() != 1 {
		t.Fatalf("expected 1 pinned object after deleting A (B still references it), got %d", memSDK.ObjectCount())
	}

	// delete B - should unpin since no references remain
	if err := s3Tester.DeleteObject(t.Context(), bucket, "B"); err != nil {
		t.Fatal(err)
	}
	siaBackend.ProcessOrphans(t.Context())
	if memSDK.ObjectCount() != 0 {
		t.Fatalf("expected 0 pinned objects after deleting B, got %d", memSDK.ObjectCount())
	}

	// test empty object deletion does not attempt to unpin
	_, err = s3Tester.PutObject(t.Context(), bucket, "empty", bytes.NewReader(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	siaBackend.ProcessOrphans(t.Context())
	if memSDK.ObjectCount() != 0 {
		t.Fatalf("expected 0 pinned objects for empty object, got %d", memSDK.ObjectCount())
	}
	if err := s3Tester.DeleteObject(t.Context(), bucket, "empty"); err != nil {
		t.Fatal(err)
	}
	siaBackend.ProcessOrphans(t.Context())
	if memSDK.ObjectCount() != 0 {
		t.Fatalf("expected 0 pinned objects after deleting empty object, got %d", memSDK.ObjectCount())
	}

	// test PutObject overwrite unpins old object
	data2 := frand.Bytes(64)
	_, err = s3Tester.PutObject(t.Context(), bucket, "C", bytes.NewReader(data), nil)
	if err != nil {
		t.Fatal(err)
	}
	siaBackend.UploadObjects(t.Context())
	if memSDK.ObjectCount() != 1 {
		t.Fatalf("expected 1 pinned object, got %d", memSDK.ObjectCount())
	}
	// overwrite with different data (different sia_object_id)
	_, err = s3Tester.PutObject(t.Context(), bucket, "C", bytes.NewReader(data2), nil)
	if err != nil {
		t.Fatal(err)
	}
	siaBackend.UploadObjects(t.Context())
	siaBackend.ProcessOrphans(t.Context())
	// old object should be unpinned, new one pinned
	if memSDK.ObjectCount() != 1 {
		t.Fatalf("expected 1 pinned object after overwrite, got %d", memSDK.ObjectCount())
	}

	// a snapshot withholds a deleted object from the orphan loop until the
	// snapshot itself is removed. memSDK now holds C and the snapshot object
	snap, err := siaBackend.CreateSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := store.DeleteObject(bucketID(t, store, bucket), s3.ObjectID{Key: "C"}, false); err != nil {
		t.Fatal(err)
	}
	siaBackend.ProcessOrphans(t.Context())
	if got := memSDK.ObjectCount(); got != 2 {
		t.Fatal("expected the deleted object to stay pinned while snapshotted, got", got)
	}

	// deleting the snapshot releases it
	if _, err := store.DeleteSnapshotsBySiaObject(snap.SiaObjectID); err != nil {
		t.Fatal(err)
	}
	siaBackend.ProcessOrphans(t.Context())
	if got := memSDK.ObjectCount(); got != 1 {
		t.Fatal("expected the object to be unpinned once its snapshot was deleted, got", got)
	}
}

func TestProcessOrphansGatedOnSync(t *testing.T) {
	memSDK := testutil.NewMemorySDK()
	memSDK.SetEventsError(errors.New("indexer unavailable"))
	backend, store := testutil.NewBackend(t, testutil.WithSDK(memSDK))

	const bucket = "bucket"
	if err := store.CreateBucket(testutil.AccessKeyID, bucket, false); err != nil {
		t.Fatal(err)
	}

	// pin an object and orphan it
	id := stageUpload(t, memSDK, store, bucket, "a", time.Now().Add(time.Hour))
	if err := backend.PinObjects(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := store.DeleteObject(bucketID(t, store, bucket), s3.ObjectID{Key: "a"}, false); err != nil {
		t.Fatal(err)
	}

	// the orphan stays pinned while no metadata sync has completed, the
	// network may hold snapshots that reference it
	backend.ProcessOrphans(t.Context())
	if !memSDK.Pinned(id) {
		t.Fatal("expected orphan to stay pinned before initial sync")
	}

	// a failing sync keeps the gate closed
	backend.SyncMetadata(t.Context())
	backend.ProcessOrphans(t.Context())
	if !memSDK.Pinned(id) {
		t.Fatal("expected orphan to stay pinned after failed sync")
	}

	// a completed sync opens the gate and wakes the orphan loop, which unpins
	// the orphan without waiting for its next tick
	memSDK.SetEventsError(nil)
	backend.SyncMetadata(t.Context())
	for start := time.Now(); memSDK.Pinned(id); time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("expected the woken orphan loop to unpin the orphan")
		}
	}
}

func TestPutObjectUndeclaredLength(t *testing.T) {
	backend, store := testutil.NewBackend(t)

	bucket := "foo"
	if err := backend.CreateBucket(t.Context(), testutil.AccessKeyID, bucket, s3.CreateBucketOptions{}); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, bucket)

	// an object below the bound is stored whole
	data := frand.Bytes(100)
	hash := md5.Sum(data)
	res, err := backend.PutObject(t.Context(), bid, "within", bytes.NewReader(data), s3.PutObjectOptions{
		ContentLength:    -1,
		MaxContentLength: 128,
	})
	if err != nil {
		t.Fatal(err)
	} else if res.ContentMD5 != hash {
		t.Fatalf("hash mismatch: expected %x, got %x", hash, res.ContentMD5)
	}
	obj, err := backend.HeadObject(t.Context(), bid, "within", s3.NoVersion(), nil, nil)
	if err != nil {
		t.Fatal(err)
	} else if obj.Size != int64(len(data)) {
		t.Fatalf("size mismatch: expected %d, got %d", len(data), obj.Size)
	}

	// an object above the bound is refused, and the read stops at the bound
	// rather than draining the body first
	data = frand.Bytes(1 << 20)
	body := bytes.NewReader(data)
	_, err = backend.PutObject(t.Context(), bid, "above", body, s3.PutObjectOptions{
		ContentLength:    -1,
		MaxContentLength: 128,
	})
	if !errors.Is(err, s3errs.ErrEntityTooLarge) {
		t.Fatalf("expected ErrEntityTooLarge, got %v", err)
	} else if consumed := len(data) - body.Len(); consumed > 129 {
		t.Fatalf("expected the read to stop at the bound, consumed %d bytes", consumed)
	}

	// an empty body is stored the same way a declared empty object is
	emptyMD5 := md5.Sum(nil)
	res, err = backend.PutObject(t.Context(), bid, "empty", bytes.NewReader(nil), s3.PutObjectOptions{
		ContentLength:    -1,
		MaxContentLength: 128,
	})
	if err != nil {
		t.Fatal(err)
	} else if res.ContentMD5 != emptyMD5 {
		t.Fatalf("empty hash mismatch: expected %x, got %x", emptyMD5, res.ContentMD5)
	}
	obj, err = backend.HeadObject(t.Context(), bid, "empty", s3.NoVersion(), nil, nil)
	if err != nil {
		t.Fatal(err)
	} else if obj.Size != 0 {
		t.Fatalf("expected an empty object, got %d bytes", obj.Size)
	}
}

// replaceOnFirstRead runs fn once, after the first object metadata read.
type replaceOnFirstRead struct {
	sia.Store
	fn func()
}

func (s *replaceOnFirstRead) GetObjectWithTags(bucket s3.BucketID, object string, version s3.VersionRequest, partNumber *int32) (*objects.Object, error) {
	obj, err := s.Store.GetObjectWithTags(bucket, object, version, partNumber)
	if fn := s.fn; fn != nil {
		s.fn = nil
		fn()
	}
	return obj, err
}

// TestGetObjectReplacedMidRead covers a write landing between the metadata read
// and the upload file open. An unversioned bucket reuses the null version ID,
// so retrying the open against the same version could serve the replacement's
// bytes under the first version's ETag, size and range. Replacing a multipart
// object also deletes its part rows, so they have to be read with the object.
func TestGetObjectReplacedMidRead(t *testing.T) {
	const bucket, key = "race", "obj"
	first := []byte("aaaa")
	second := []byte("bbbbbbbbbbbb")

	putObject := func(t *testing.T, s3Tester *testutil.S3Tester) {
		if err := s3Tester.AddObject(bucket, key, first, nil); err != nil {
			t.Fatal(err)
		}
	}
	tests := []struct {
		name     string
		write    func(*testing.T, *testutil.S3Tester)
		uploaded bool
	}{
		{
			name:  "SinglePart",
			write: putObject,
		},
		{
			name: "Multipart",
			write: func(t *testing.T, s3Tester *testutil.S3Tester) {
				mu, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, key, nil)
				if err != nil {
					t.Fatal(err)
				}
				uploadID := *mu.UploadId
				up, err := s3Tester.UploadPart(t.Context(), bucket, key, uploadID, 1, first)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, key, uploadID, []types.CompletedPart{
					{PartNumber: aws.Int32(1), ETag: up.ETag},
				}); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name:     "Uploaded",
			write:    putObject,
			uploaded: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := zaptest.NewLogger(t)
			dir := t.TempDir()

			store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { store.Close() })

			if err := store.CreateUser(testutil.Owner); err != nil {
				t.Fatal(err)
			} else if err := store.CreateAccessKey(testutil.Owner, testutil.AccessKeyID, testutil.SecretAccessKey); err != nil {
				t.Fatal(err)
			}

			racer := &replaceOnFirstRead{Store: store}
			memSDK := testutil.NewMemorySDK()
			backend, err := sia.New(t.Context(), memSDK, racer, dir, sia.WithUploadDisabled(), sia.WithLogger(log))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { backend.Close() })
			s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))
			if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
				t.Fatal(err)
			}
			tc.write(t, s3Tester)

			// a flushed upload keeps its file until the pin lands, so the row names a file and a Sia object
			if tc.uploaded {
				memSDK.SetPinError(errors.New("pin blocked"))
				if err := backend.FlushObjects(t.Context()); err != nil {
					t.Fatal(err)
				}
			}

			// fn runs on the request handler's goroutine
			racer.fn = func() {
				if err := s3Tester.AddObject(bucket, key, second, nil); err != nil {
					t.Error(err)
				}
			}

			obj, err := s3Tester.GetObject(t.Context(), bucket, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer obj.Body.Close()

			body, err := io.ReadAll(obj.Body)
			if err != nil {
				t.Fatal(err)
			}

			// the metadata must describe the bytes, and the replacement wins
			sum := md5.Sum(body)
			if obj.Size != int64(len(body)) {
				t.Fatal("content length mismatch", obj.Size, len(body))
			} else if obj.ContentMD5 != sum {
				t.Fatal("etag mismatch", obj.ContentMD5, sum)
			} else if !bytes.Equal(body, second) {
				t.Fatal("expected the replacement body", len(body))
			}
		})
	}
}
