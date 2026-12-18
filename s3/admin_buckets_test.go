package s3_test

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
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
	if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "other", Owner: "missing owner"}); s != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", s)
	}

	// an invalid body, name or owner is rejected
	if s := rawStatus("not json"); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := rawStatus(`{"name":"other","owner":"alice","extra":true}`); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := rawStatus("{}"); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Owner: "alice"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "Bad_Name", Owner: "alice"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "other"}); s != http.StatusBadRequest {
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

	if s := status(http.MethodPost, "/users", s3.CreateUserRequest{Name: "Legacy Owner"}); s != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", s)
	} else if err := store.CreateUser("Legacy Owner"); err != nil {
		t.Fatal(err)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "archive", Owner: "legacy owner"}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	} else if bucket := getBucket("archive"); bucket.Owner != "Legacy Owner" {
		t.Fatal("unexpected owner", bucket.Owner)
	}
}

func TestAdminBucketConfig(t *testing.T) {
	baseURL, httpClient := newAdminServer(t)

	expectStatus := func(method, path, body string, want int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		buf, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		} else if resp.StatusCode != want {
			t.Fatalf("%s %s: expected %d, got %d: %s", method, path, want, resp.StatusCode, buf)
		}
		return buf
	}
	decode := func(buf []byte, v any) {
		t.Helper()
		if err := json.Unmarshal(buf, v); err != nil {
			t.Fatal(err)
		}
	}

	// create a user with a plain and an object lock bucket
	expectStatus(http.MethodPost, "/users", `{"name":"alice"}`, http.StatusOK)
	expectStatus(http.MethodPost, "/buckets", `{"name":"photos","owner":"alice"}`, http.StatusOK)
	expectStatus(http.MethodPost, "/buckets", `{"name":"vault","owner":"alice","objectLockEnabled":true}`, http.StatusOK)

	// every route of a missing bucket is not found
	for _, route := range []string{
		"GET policy", "PUT policy", "DELETE policy",
		"GET lifecycle", "PUT lifecycle", "DELETE lifecycle",
		"GET tags", "PUT tags", "DELETE tags",
		"GET versioning", "PUT versioning",
		"GET objectlock", "PUT objectlock",
		"GET objects", "GET versions",
	} {
		method, sub, _ := strings.Cut(route, " ")
		expectStatus(method, "/buckets/missing/"+sub, "{}", http.StatusNotFound)
	}

	// a policy is stored verbatim
	policy := `{ "Version": "2012-10-17",
  "Statement": [{"Effect":"Allow", "Principal":"*", "Action":"s3:GetObject", "Resource":"arn:aws:s3:::photos/*"}] }`
	expectStatus(http.MethodGet, "/buckets/photos/policy", "", http.StatusNotFound)
	expectStatus(http.MethodPut, "/buckets/photos/policy", policy, http.StatusOK)
	if buf := expectStatus(http.MethodGet, "/buckets/photos/policy", "", http.StatusOK); !bytes.Equal(buf, []byte(policy)) {
		t.Fatalf("policy mismatch: %s", buf)
	}

	// an invalid policy is rejected and the stored one is kept
	for _, invalid := range []string{
		"not json",
		`{"Version":"2012-10-17","Statement":[]}`,
		`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::vault/*"}]}`,
	} {
		expectStatus(http.MethodPut, "/buckets/photos/policy", invalid, http.StatusBadRequest)
	}
	if buf := expectStatus(http.MethodGet, "/buckets/photos/policy", "", http.StatusOK); !bytes.Equal(buf, []byte(policy)) {
		t.Fatalf("policy mismatch: %s", buf)
	}
	expectStatus(http.MethodDelete, "/buckets/photos/policy", "", http.StatusOK)
	expectStatus(http.MethodGet, "/buckets/photos/policy", "", http.StatusNotFound)

	// a lifecycle configuration round trips with camelCase keys
	lifecycle := `{"rules":[
		{"id":"logs","status":"Enabled","filter":{"prefix":"logs/"},"expiration":{"days":30},"noncurrentVersionExpiration":{"noncurrentDays":7,"newerNoncurrentVersions":2}},
		{"id":"uploads","status":"Enabled","prefix":"uploads/","abortIncompleteMultipartUpload":{"daysAfterInitiation":7}},
		{"id":"tag","status":"Disabled","filter":{"tag":{"key":"team","value":"media"}},"expiration":{"date":"2099-01-01"}},
		{"id":"large","status":"Disabled","filter":{"objectSizeGreaterThan":1024},"expiration":{"days":30}},
		{"id":"small","status":"Disabled","filter":{"objectSizeLessThan":1024},"expiration":{"days":30}},
		{"id":"archive","status":"Enabled","filter":{"and":{"prefix":"archive/","tags":[{"key":"team","value":"media"}],"objectSizeGreaterThan":0,"objectSizeLessThan":1024}},"expiration":{"expiredObjectDeleteMarker":true}}
	]}`
	expectStatus(http.MethodGet, "/buckets/photos/lifecycle", "", http.StatusNotFound)
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", lifecycle, http.StatusOK)
	buf := expectStatus(http.MethodGet, "/buckets/photos/lifecycle", "", http.StatusOK)
	var got, want any
	decode(buf, &got)
	decode([]byte(lifecycle), &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("lifecycle mismatch: %s", buf)
	}

	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Enabled","filter":{"prefx":"logs/"},"expiration":{"days":1}}]}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Enabled","filter":{"prefix":"logs/"},"expiration":{"days":1}}],"extra":true}`, http.StatusBadRequest)
	decode(expectStatus(http.MethodGet, "/buckets/photos/lifecycle", "", http.StatusOK), &got)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("lifecycle changed", got)
	}

	// a rule without an ID is assigned one, an invalid configuration is rejected
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Enabled","filter":{"prefix":""},"expiration":{"days":1}}]}`, http.StatusOK)
	var config s3.LifecycleConfiguration
	decode(expectStatus(http.MethodGet, "/buckets/photos/lifecycle", "", http.StatusOK), &config)
	if len(config.Rules) != 1 || config.Rules[0].ID == "" {
		t.Fatal("unexpected rules", config.Rules)
	}
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[]}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Sometimes","filter":{"prefix":""},"expiration":{"days":1}}]}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", "not json", http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Enabled","filter":{"prefix":"logs\u0001/"},"expiration":{"days":1}}]}`, http.StatusBadRequest)
	for _, filter := range []string{
		`{"objectSizeLessThan":null}`,
		`{"prefix":null}`,
		`{"tag":null}`,
		`{"tag":{"key":"team","value":null}}`,
		`{"and":null}`,
		`{"and":{"prefix":"logs/","objectSizeGreaterThan":null}}`,
		`{"and":{"prefix":"logs/","tags":null}}`,
		`{"prefx":"logs/"}`,
	} {
		expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Enabled","filter":`+filter+`,"expiration":{"days":1}}]}`, http.StatusBadRequest)
	}
	var stored s3.LifecycleConfiguration
	decode(expectStatus(http.MethodGet, "/buckets/photos/lifecycle", "", http.StatusOK), &stored)
	if !reflect.DeepEqual(stored, config) {
		t.Fatal("unexpected lifecycle configuration", stored)
	}
	expectStatus(http.MethodPut, "/buckets/photos/lifecycle", `{"rules":[{"status":"Enabled","filter":{},"expiration":{"days":1}}]}`, http.StatusOK)
	expectStatus(http.MethodDelete, "/buckets/photos/lifecycle", "", http.StatusOK)
	expectStatus(http.MethodGet, "/buckets/photos/lifecycle", "", http.StatusNotFound)

	// a bucket without tags reports an empty tag set
	assertNoTags := func() {
		t.Helper()
		var tagging s3.BucketTagging
		decode(expectStatus(http.MethodGet, "/buckets/photos/tags", "", http.StatusOK), &tagging)
		if tagging.Tags == nil || len(tagging.Tags) != 0 {
			t.Fatalf("expected an empty tag set, got %#v", tagging.Tags)
		}
	}
	assertNoTags()

	// tags round trip and are validated
	expectStatus(http.MethodPut, "/buckets/photos/tags", `{"tags":[{"key":"team","value":"media"}]}`, http.StatusOK)
	var tagging s3.BucketTagging
	decode(expectStatus(http.MethodGet, "/buckets/photos/tags", "", http.StatusOK), &tagging)
	if !reflect.DeepEqual(tagging.Tags, s3.TagSet{{Key: "team", Value: "media"}}) {
		t.Fatal("unexpected tags", tagging.Tags)
	}
	expectStatus(http.MethodPut, "/buckets/photos/tags", `{"tags":[{"key":"aws:team","value":"media"}]}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/tags", `{"tags":[{"key":"a","value":"1"},{"key":"A","value":"2"}]}`, http.StatusBadRequest)

	// a missing tag set, key or value is rejected and the stored tags are kept
	for _, invalid := range []string{
		`{}`, `{"tags":null}`, `{"tags":[{"key":"team"}]}`, `{"tags":[{"value":"media"}]}`,
		`{"tags":[],"extra":true}`,
		`{"tags":[{"key":"team","value":"media","extra":true}]}`,
	} {
		expectStatus(http.MethodPut, "/buckets/photos/tags", invalid, http.StatusBadRequest)
	}
	decode(expectStatus(http.MethodGet, "/buckets/photos/tags", "", http.StatusOK), &tagging)
	if !reflect.DeepEqual(tagging.Tags, s3.TagSet{{Key: "team", Value: "media"}}) {
		t.Fatal("unexpected tags", tagging.Tags)
	}

	// an empty value is accepted
	expectStatus(http.MethodPut, "/buckets/photos/tags", `{"tags":[{"key":"team","value":""}]}`, http.StatusOK)
	decode(expectStatus(http.MethodGet, "/buckets/photos/tags", "", http.StatusOK), &tagging)
	if !reflect.DeepEqual(tagging.Tags, s3.TagSet{{Key: "team", Value: ""}}) {
		t.Fatal("unexpected tags", tagging.Tags)
	}

	// an empty tag set removes the tags, as through S3
	expectStatus(http.MethodPut, "/buckets/photos/tags", `{"tags":[]}`, http.StatusOK)
	assertNoTags()

	// tags are deleted
	expectStatus(http.MethodPut, "/buckets/photos/tags", `{"tags":[{"key":"team","value":"media"}]}`, http.StatusOK)
	expectStatus(http.MethodDelete, "/buckets/photos/tags", "", http.StatusOK)
	assertNoTags()

	// versioning is enabled and suspended
	var versioning s3.BucketVersioning
	decode(expectStatus(http.MethodGet, "/buckets/photos/versioning", "", http.StatusOK), &versioning)
	if versioning.Status != "" {
		t.Fatal("unexpected status", versioning.Status)
	}
	expectStatus(http.MethodPut, "/buckets/photos/versioning", `{"status":"Enabled"}`, http.StatusOK)
	expectStatus(http.MethodPut, "/buckets/photos/versioning", `{"status":"Suspended"}`, http.StatusOK)
	decode(expectStatus(http.MethodGet, "/buckets/photos/versioning", "", http.StatusOK), &versioning)
	if versioning.Status != s3.VersioningStatusSuspended {
		t.Fatal("unexpected status", versioning.Status)
	}
	expectStatus(http.MethodPut, "/buckets/photos/versioning", `{"status":"Enabled","extra":true}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/versioning", `{"status":"Disabled"}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/photos/versioning", `{"status":""}`, http.StatusBadRequest)

	// versioning cannot be suspended on an object lock bucket
	expectStatus(http.MethodPut, "/buckets/vault/versioning", `{"status":"Suspended"}`, s3errs.ErrInvalidBucketState.HTTPStatus)
	decode(expectStatus(http.MethodGet, "/buckets/vault/versioning", "", http.StatusOK), &versioning)
	if versioning.Status != s3.VersioningStatusEnabled {
		t.Fatal("unexpected status", versioning.Status)
	}

	// a default retention round trips
	var lock s3.ObjectLockConfiguration
	decode(expectStatus(http.MethodGet, "/buckets/vault/objectlock", "", http.StatusOK), &lock)
	if lock.ObjectLockEnabled != s3.ObjectLockEnabled || lock.Rule != nil {
		t.Fatal("unexpected configuration", lock)
	}
	expectStatus(http.MethodPut, "/buckets/vault/objectlock", `{"objectLockEnabled":"Enabled","rule":{"defaultRetention":{"mode":"GOVERNANCE","days":1}}}`, http.StatusOK)
	decode(expectStatus(http.MethodGet, "/buckets/vault/objectlock", "", http.StatusOK), &lock)
	if lock.Rule == nil || lock.Rule.DefaultRetention == nil || lock.Rule.DefaultRetention.Mode != s3.ObjectLockModeGovernance || lock.Rule.DefaultRetention.Days == nil || *lock.Rule.DefaultRetention.Days != 1 {
		t.Fatal("unexpected configuration", lock)
	}
	expectStatus(http.MethodPut, "/buckets/vault/objectlock", `{"objectLockEnabled":"Enabled","rule":{"defaultRetention":{"mode":"COMPLIANCE","years":1}}}`, http.StatusOK)
	expectStatus(http.MethodPut, "/buckets/vault/objectlock", `{"objectLockEnabled":"Enabled","extra":true}`, http.StatusBadRequest)
	expectStatus(http.MethodPut, "/buckets/vault/objectlock", `{"objectLockEnabled":"Enabled","rule":{"defaultRetention":{"mode":"FOREVER","days":1}}}`, http.StatusBadRequest)

	// object lock needs versioning enabled
	expectStatus(http.MethodGet, "/buckets/photos/objectlock", "", http.StatusNotFound)
	expectStatus(http.MethodPut, "/buckets/photos/objectlock", `{"objectLockEnabled":"Enabled"}`, http.StatusConflict)
}

func TestAdminBucketListings(t *testing.T) {
	backend, _ := testutil.NewBackend(t)
	server := httptest.NewServer(s3.NewAdmin(backend))
	t.Cleanup(server.Close)
	baseURL, httpClient := server.URL, server.Client()

	status := func(method, path string, body any) int {
		t.Helper()
		resp := adminRequest(t, httpClient, method, baseURL+path, body)
		resp.Body.Close()
		return resp.StatusCode
	}
	get := func(path string, want int, v any) {
		t.Helper()
		resp := adminRequest(t, httpClient, http.MethodGet, baseURL+path, nil)
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("GET %s: expected %d, got %d", path, want, resp.StatusCode)
		} else if v == nil {
			return
		} else if err := json.UnmarshalRead(resp.Body, v); err != nil {
			t.Fatal(err)
		}
	}
	listObjects := func(query string) s3.AdminObjectList {
		t.Helper()
		var list s3.AdminObjectList
		get("/buckets/photos/objects?"+query, http.StatusOK, &list)
		return list
	}
	keys := func(objects []s3.AdminObject) []string {
		keys := make([]string, 0, len(objects))
		for _, obj := range objects {
			keys = append(keys, obj.Key)
		}
		return keys
	}

	// create a versioned bucket
	if s := status(http.MethodPost, "/users", s3.CreateUserRequest{Name: "alice"}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	} else if s := status(http.MethodPost, "/buckets", s3.CreateBucketRequest{Name: "photos", Owner: "alice"}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	} else if s := status(http.MethodPut, "/buckets/photos/versioning", s3.BucketVersioning{Status: s3.VersioningStatusEnabled}); s != http.StatusOK {
		t.Fatalf("expected 200, got %d", s)
	}
	info, err := backend.BucketAccessInfo(t.Context(), "photos")
	if err != nil {
		t.Fatal(err)
	}

	// add objects, overwriting one
	for _, key := range []string{"a.txt", "b.txt", "dir/c.txt", "dir/d.txt", "e.txt", "a.txt"} {
		data := []byte(key)
		if _, err := backend.PutObject(t.Context(), info.ID, key, bytes.NewReader(data), s3.PutObjectOptions{ContentLength: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
	}

	// page through the objects
	page1 := listObjects("limit=2")
	if !reflect.DeepEqual(keys(page1.Objects), []string{"a.txt", "b.txt"}) || page1.NextMarker != "b.txt" {
		t.Fatal("unexpected page", page1)
	}
	page2 := listObjects("limit=2&marker=" + page1.NextMarker)
	if !reflect.DeepEqual(keys(page2.Objects), []string{"dir/c.txt", "dir/d.txt"}) || page2.NextMarker != "dir/d.txt" {
		t.Fatal("unexpected page", page2)
	}
	page3 := listObjects("limit=2&marker=" + page2.NextMarker)
	if !reflect.DeepEqual(keys(page3.Objects), []string{"e.txt"}) || page3.NextMarker != "" {
		t.Fatal("unexpected page", page3)
	}

	// assert object details
	for _, obj := range page1.Objects {
		if obj.Size != int64(len(obj.Key)) || obj.ETag == "" || obj.LastModified.IsZero() {
			t.Fatal("unexpected object", obj)
		}
	}

	// roll keys up by a delimiter and filter by prefix
	if list := listObjects("delimiter=/"); !reflect.DeepEqual(keys(list.Objects), []string{"a.txt", "b.txt", "e.txt"}) || !reflect.DeepEqual(list.CommonPrefixes, []string{"dir/"}) {
		t.Fatal("unexpected list", list)
	} else if list := listObjects("prefix=dir/"); !reflect.DeepEqual(keys(list.Objects), []string{"dir/c.txt", "dir/d.txt"}) || len(list.CommonPrefixes) != 0 {
		t.Fatal("unexpected list", list)
	}

	// the limit is clamped, and must be a non-negative number
	if list := listObjects("limit=0"); len(list.Objects) != 1 {
		t.Fatal("unexpected list", list)
	} else if list := listObjects("limit=1000000"); len(list.Objects) != 5 || list.NextMarker != "" {
		t.Fatal("unexpected list", list)
	}
	get("/buckets/photos/objects?limit=-1", http.StatusBadRequest, nil)
	get("/buckets/photos/objects?limit=abc", http.StatusBadRequest, nil)
	get("/buckets/photos/objects?limit=99999999999999999999", http.StatusBadRequest, nil)

	// page through the versions of the overwritten object one at a time
	var versions s3.AdminObjectVersionList
	get("/buckets/photos/versions?limit=1", http.StatusOK, &versions)
	if len(versions.Versions) != 1 || versions.Versions[0].Key != "a.txt" || !versions.Versions[0].IsLatest {
		t.Fatal("unexpected versions", versions)
	} else if versions.NextKeyMarker != "a.txt" || versions.NextVersionMarker != versions.Versions[0].VersionID {
		t.Fatal("unexpected markers", versions)
	}
	latest := versions.Versions[0].VersionID
	get("/buckets/photos/versions?limit=1&keyMarker="+versions.NextKeyMarker+"&versionMarker="+versions.NextVersionMarker, http.StatusOK, &versions)
	if len(versions.Versions) != 1 || versions.Versions[0].Key != "a.txt" || versions.Versions[0].IsLatest {
		t.Fatal("unexpected versions", versions)
	} else if id := versions.Versions[0].VersionID; id == "" || id == latest || id != versions.NextVersionMarker {
		t.Fatal("unexpected markers", versions)
	}
	get("/buckets/photos/versions?limit=2&keyMarker="+versions.NextKeyMarker+"&versionMarker="+versions.NextVersionMarker, http.StatusOK, &versions)
	if len(versions.Versions) != 2 || versions.Versions[0].Key != "b.txt" || versions.Versions[1].Key != "dir/c.txt" {
		t.Fatal("unexpected versions", versions)
	}

	// a page that ends at a common prefix resumes from the key marker alone
	get("/buckets/photos/versions?delimiter=/&limit=4", http.StatusOK, &versions)
	if len(versions.Versions) != 3 || !reflect.DeepEqual(versions.CommonPrefixes, []string{"dir/"}) {
		t.Fatal("unexpected versions", versions)
	} else if versions.NextKeyMarker != "dir/" || versions.NextVersionMarker != "" {
		t.Fatal("unexpected markers", versions)
	}
	get("/buckets/photos/versions?delimiter=/&keyMarker="+versions.NextKeyMarker, http.StatusOK, &versions)
	if len(versions.Versions) != 1 || versions.Versions[0].Key != "e.txt" || len(versions.CommonPrefixes) != 0 || versions.NextKeyMarker != "" {
		t.Fatal("unexpected versions", versions)
	}
	get("/buckets/photos/versions?prefix=dir/", http.StatusOK, &versions)
	if len(versions.Versions) != 2 || versions.NextKeyMarker != "" {
		t.Fatal("unexpected versions", versions)
	}

	// a version marker needs a key marker
	get("/buckets/photos/versions?versionMarker=null", http.StatusBadRequest, nil)

	// a deleted object lists its delete marker ahead of its data version
	deleted, err := backend.DeleteObject(t.Context(), info.ID, s3.ObjectID{Key: "b.txt"}, s3.DeleteObjectOptions{})
	if err != nil {
		t.Fatal(err)
	}
	get("/buckets/photos/versions?prefix=b.txt", http.StatusOK, &versions)
	if len(versions.Versions) != 2 {
		t.Fatal("unexpected versions", versions)
	} else if marker := versions.Versions[0]; !marker.IsDeleteMarker || !marker.IsLatest || marker.VersionID != deleted.VersionID || marker.ETag != "" {
		t.Fatal("unexpected delete marker", marker)
	} else if version := versions.Versions[1]; version.IsDeleteMarker || version.IsLatest || version.ETag == "" {
		t.Fatal("unexpected version", version)
	}
}
