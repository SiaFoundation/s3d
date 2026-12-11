package s3_test

import (
	"bytes"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
)

func TestAdminBuckets(t *testing.T) {
	backend, store := testutil.NewBackend(t)
	server := httptest.NewServer(s3.NewAdmin(backend))
	t.Cleanup(server.Close)
	baseURL, httpClient := server.URL, server.Client()

	status := func(method, path string, body any) int {
		t.Helper()
		resp := adminRequest(t, httpClient, method, baseURL+path, body)
		resp.Body.Close()
		return resp.StatusCode
	}
	rawStatus := func(body string) int {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, baseURL+"/buckets", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	listBuckets := func() []s3.AdminBucket {
		t.Helper()
		resp := adminRequest(t, httpClient, http.MethodGet, baseURL+"/buckets", nil)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		var buckets []s3.AdminBucket
		if err := json.UnmarshalRead(resp.Body, &buckets); err != nil {
			t.Fatal(err)
		}
		return buckets
	}
	getBucket := func(name string) s3.AdminBucket {
		t.Helper()
		resp := adminRequest(t, httpClient, http.MethodGet, baseURL+"/buckets/"+name, nil)
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200, got %d", resp.StatusCode)
		}
		var bucket s3.AdminBucket
		if err := json.UnmarshalRead(resp.Body, &bucket); err != nil {
			t.Fatal(err)
		}
		return bucket
	}

	// no buckets yet
	if buckets := listBuckets(); len(buckets) != 0 {
		t.Fatal("unexpected buckets", buckets)
	}

	// create a user and a bucket for them
	if s := status(http.MethodPost, "/users", s3.CreateUserRequest{Name: "alice"}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "photos", Owner: "alice"}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	}

	// assert the bucket shows up with its owner
	if buckets := listBuckets(); len(buckets) != 1 || buckets[0].Name != "photos" || buckets[0].Owner != "alice" {
		t.Fatal("unexpected buckets", buckets)
	} else if bucket := getBucket("photos"); bucket.Owner != "alice" || bucket.ObjectLockEnabled {
		t.Fatal("unexpected bucket", bucket)
	}

	// object lock enables versioning
	if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "vault", Owner: "alice", ObjectLockEnabled: true}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	} else if bucket := getBucket("vault"); !bucket.ObjectLockEnabled || bucket.Versioning != "Enabled" {
		t.Fatal("unexpected bucket", bucket)
	}

	// a bucket name is taken, whoever owns it
	if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "photos", Owner: "alice"}); s != http.StatusConflict {
		t.Fatalf("expected 409, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "photos", Owner: testutil.Owner}); s != http.StatusConflict {
		t.Fatalf("expected 409, got %d", s)
	}

	// an unknown owner is not found
	if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "other", Owner: "nobody"}); s != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", s)
	}

	// an invalid body, name or owner is rejected
	if s := rawStatus("not json"); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := rawStatus("{}"); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Owner: "alice"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "Bad_Name", Owner: "alice"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "other"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "other", Owner: "a/b"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	}

	// a missing bucket is not found
	if s := status(http.MethodGet, "/buckets/missing", nil); s != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", s)
	} else if s := status(http.MethodDelete, "/buckets/missing", nil); s != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", s)
	}

	// a bucket that holds an object cannot be deleted
	info, err := store.BucketAccessInfo("photos")
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("hello")
	if _, err := backend.PutObject(t.Context(), info.ID, "hello.txt", bytes.NewReader(data), s3.PutObjectOptions{ContentLength: int64(len(data))}); err != nil {
		t.Fatal(err)
	} else if s := status(http.MethodDelete, "/buckets/photos", nil); s != http.StatusConflict {
		t.Fatalf("expected 409, got %d", s)
	}

	// an empty bucket is deleted once
	if s := status(http.MethodDelete, "/buckets/vault", nil); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	} else if s := status(http.MethodDelete, "/buckets/vault", nil); s != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", s)
	} else if buckets := listBuckets(); len(buckets) != 1 || buckets[0].Name != "photos" {
		t.Fatal("unexpected buckets", buckets)
	}
}
