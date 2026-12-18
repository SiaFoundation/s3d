package s3_test

import (
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/aws/aws-sdk-go-v2/aws"
	service "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap/zaptest"
)

type corsLookupBackend struct {
	s3.Backend
	calls int
	err   error
}

func (b *corsLookupBackend) BucketCORSConfiguration(ctx context.Context, bucket string) (*s3.CORSConfiguration, error) {
	b.calls++
	if b.err != nil {
		return nil, b.err
	}
	return b.Backend.BucketCORSConfiguration(ctx, bucket)
}

func TestCORS(t *testing.T) {
	backend, _ := testutil.NewBackend(t)
	handler := s3.New(backend, s3.WithLogger(zaptest.NewLogger(t)))

	assertCORSHeaders := func(t *testing.T, h http.Header) {
		t.Helper()
		if got := h.Get("Access-Control-Allow-Origin"); got != "*" {
			t.Errorf("Access-Control-Allow-Origin = %q, want %q", got, "*")
		} else if got := h.Get("Access-Control-Allow-Methods"); got == "" {
			t.Error("Access-Control-Allow-Methods is missing")
		} else if got := h.Get("Access-Control-Allow-Headers"); got != "Authorization, *" {
			// the "*" wildcard does not authorize the Authorization header used by
			// AWS SigV4 signing, so it must be advertised explicitly.
			t.Errorf("Access-Control-Allow-Headers = %q, want %q", got, "Authorization, *")
		} else if got := h.Get("Access-Control-Expose-Headers"); got != "ETag" {
			t.Errorf("Access-Control-Expose-Headers = %q, want %q", got, "ETag")
		} else if got := h.Get("Access-Control-Max-Age"); got == "" {
			t.Error("Access-Control-Max-Age is missing")
		} else if got := h.Get("Vary"); got != "Origin" {
			t.Errorf("Vary = %q, want %q", got, "Origin")
		}
	}

	t.Run("preflight", func(t *testing.T) {
		for _, target := range []string{"http://localhost/", "http://localhost/bucket", "http://localhost/bucket/object"} {
			t.Run(target, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodOptions, target, nil)
				req.Header.Set("Origin", "https://example.com")
				req.Header.Set("Access-Control-Request-Method", http.MethodPut)
				req.Header.Set("Access-Control-Request-Headers", "authorization,x-amz-content-sha256")
				rec := httptest.NewRecorder()

				handler.ServeHTTP(rec, req)

				if rec.Code != http.StatusNoContent {
					t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
				}
				assertCORSHeaders(t, rec.Header())
			})
		}
	})

	t.Run("response", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
		req.Header.Set("Origin", "https://example.com")
		rec := httptest.NewRecorder()

		handler.ServeHTTP(rec, req)

		assertCORSHeaders(t, rec.Header())
	})
}

func TestBucketCORSConfiguration(t *testing.T) {
	s3Tester := testutil.NewTester(t, testutil.WithKeyPair("other", "foo", "bar"))
	client := s3Tester.Client()

	const bucket = "cors-bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	getCORS := func(c *service.Client) (*service.GetBucketCorsOutput, error) {
		t.Helper()
		return c.GetBucketCors(t.Context(), &service.GetBucketCorsInput{Bucket: aws.String(bucket)})
	}

	// no configuration yet
	_, err := getCORS(client)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchCORSConfiguration, err)

	rules := []types.CORSRule{
		{
			ID:             aws.String("uploads"),
			AllowedOrigins: []string{"https://example.com", "https://*.example.com"},
			AllowedMethods: []string{http.MethodGet, http.MethodPut},
			AllowedHeaders: []string{"*"},
			ExposeHeaders:  []string{"ETag"},
			MaxAgeSeconds:  aws.Int32(3600),
		},
		{
			AllowedOrigins: []string{"*"},
			AllowedMethods: []string{http.MethodHead},
		},
	}

	// store the configuration
	if _, err := client.PutBucketCors(t.Context(), &service.PutBucketCorsInput{
		Bucket:            aws.String(bucket),
		CORSConfiguration: &types.CORSConfiguration{CORSRules: rules},
	}); err != nil {
		t.Fatal(err)
	}

	// read it back
	resp, err := getCORS(client)
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(resp.CORSRules, rules) {
		t.Fatalf("mismatch %+v", resp.CORSRules)
	}

	// a bucket we don't own is forbidden
	_, err = getCORS(s3Tester.ChangeAccessKey(t, "foo", "bar").Client())
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// delete the configuration
	if _, err := client.DeleteBucketCors(t.Context(), &service.DeleteBucketCorsInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	_, err = getCORS(client)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchCORSConfiguration, err)
}

func TestBucketCORSValidation(t *testing.T) {
	s3Tester := testutil.NewTester(t)
	client := s3Tester.Client()

	const bucket = "cors-bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	putCORS := func(rules []types.CORSRule) error {
		t.Helper()
		_, err := client.PutBucketCors(t.Context(), &service.PutBucketCorsInput{
			Bucket:            aws.String(bucket),
			CORSConfiguration: &types.CORSConfiguration{CORSRules: rules},
		})
		return err
	}
	valid := types.CORSRule{AllowedOrigins: []string{"*"}, AllowedMethods: []string{http.MethodGet}}
	rule := func(mutate func(*types.CORSRule)) []types.CORSRule {
		r := valid
		mutate(&r)
		return []types.CORSRule{r}
	}

	assertInvalidRequest := func(err error, description string) {
		t.Helper()
		testutil.AssertS3Error(t, s3errs.ErrInvalidRequest, err)
		if !strings.Contains(err.Error(), description) {
			t.Fatal("unexpected description", err)
		}
	}

	// too many rules
	tooMany := make([]types.CORSRule, 101)
	for i := range tooMany {
		tooMany[i] = valid
	}
	assertInvalidRequest(putCORS(tooMany), "The number of CORS rules should not exceed allowed limit of 100 rules.")

	// unsupported method
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.AllowedMethods = []string{"PATCH"} })), "Found unsupported HTTP method in CORS config. Unsupported method is PATCH")

	// more than one wildcard
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.AllowedOrigins = []string{"https://*.*.com"} })), `AllowedOrigin "https://*.*.com" can not have more than one wildcard.`)
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.AllowedHeaders = []string{"x-*-*"} })), `AllowedHeader "x-*-*" can not have more than one wildcard.`)

	// wildcard in an exposed header
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.ExposeHeaders = []string{"*"} })), `ExposeHeader "*" contains wildcard. We currently do not support wildcard for ExposeHeader.`)
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.ExposeHeaders = []string{"x-amz-meta-*"} })), `ExposeHeader "x-amz-meta-*" contains wildcard.`)

	// empty origin or header
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.AllowedOrigins = []string{" \n"} })))
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.AllowedHeaders = []string{""} })))

	// ID too long
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.ID = aws.String(strings.Repeat("a", 256)) })), "CORS rule ID exceeds the maximum length of 255 characters.")
	assertInvalidRequest(putCORS(rule(func(r *types.CORSRule) { r.ID = aws.String(strings.Repeat("é", 256)) })), "CORS rule ID exceeds the maximum length of 255 characters.")

	// document too large
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.AllowedOrigins = []string{strings.Repeat("a", 64<<10)} })))

	// negative max age
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.MaxAgeSeconds = aws.Int32(-1) })))

	// nothing was stored
	_, err := client.GetBucketCors(t.Context(), &service.GetBucketCorsInput{Bucket: aws.String(bucket)})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchCORSConfiguration, err)

	// the ID limit counts characters, not bytes
	if err := putCORS(rule(func(r *types.CORSRule) { r.ID = aws.String(strings.Repeat("é", 255)) })); err != nil {
		t.Fatal(err)
	}

	// origins and headers are trimmed
	if err := putCORS(rule(func(r *types.CORSRule) {
		r.AllowedOrigins = []string{"\n  https://app.example\n"}
		r.AllowedHeaders = []string{" x-amz-* "}
	})); err != nil {
		t.Fatal(err)
	}
	resp, err := client.GetBucketCors(t.Context(), &service.GetBucketCorsInput{Bucket: aws.String(bucket)})
	if err != nil {
		t.Fatal(err)
	} else if !reflect.DeepEqual(resp.CORSRules[0].AllowedOrigins, []string{"https://app.example"}) || !reflect.DeepEqual(resp.CORSRules[0].AllowedHeaders, []string{"x-amz-*"}) {
		t.Fatalf("mismatch %+v", resp.CORSRules[0])
	}
}

func TestBucketCORSMiddleware(t *testing.T) {
	const bucket = "cors-bucket"
	const unconfigured = "unconfigured-bucket"
	const origin = "https://app.example"
	const bucketURL = "http://localhost/" + bucket
	backend, _ := testutil.NewBackend(t)
	tester := testutil.NewTester(t, testutil.WithBackend(backend))
	for _, name := range []string{bucket, unconfigured} {
		if err := tester.CreateBucket(t.Context(), name); err != nil {
			t.Fatal(err)
		}
	}
	client := tester.Client()
	if _, err := client.PutBucketPolicy(t.Context(), &service.PutBucketPolicyInput{
		Bucket: aws.String(bucket),
		Policy: aws.String(`{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::` + bucket + `"}}`),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.PutBucketCors(t.Context(), &service.PutBucketCorsInput{
		Bucket: aws.String(bucket),
		CORSConfiguration: &types.CORSConfiguration{CORSRules: []types.CORSRule{
			{
				AllowedOrigins: []string{origin, "https://app-*.example"},
				AllowedMethods: []string{http.MethodGet, http.MethodPut},
				AllowedHeaders: []string{"X-Amz-*", "Content-Type"},
				ExposeHeaders:  []string{"ETag"},
				MaxAgeSeconds:  aws.Int32(60),
			},
			{
				AllowedOrigins: []string{origin},
				AllowedMethods: []string{http.MethodPut},
				AllowedHeaders: []string{"*"},
				ExposeHeaders:  []string{"X-Other"},
			},
			{
				AllowedOrigins: []string{"*"},
				AllowedMethods: []string{http.MethodHead},
			},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	wrapped := &corsLookupBackend{Backend: backend}
	handler := s3.New(wrapped, s3.WithLogger(zaptest.NewLogger(t)))
	serve := func(req *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	preflight := func(target, origin, method string) *http.Request {
		req := httptest.NewRequest(http.MethodOptions, target, nil)
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		if method != "" {
			req.Header.Set("Access-Control-Request-Method", method)
		}
		return req
	}
	assertError := func(t *testing.T, rec *httptest.ResponseRecorder, want s3errs.Error) {
		t.Helper()
		var resp s3.ErrorResponse
		if rec.Code != want.HTTPStatus {
			t.Fatalf("unexpected status %d: %s", rec.Code, rec.Body)
		} else if err := xml.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		} else if resp.Code != want.Code {
			t.Fatal("unexpected code", resp.Code)
		}
	}
	assertNoCORS := func(t *testing.T, rec *httptest.ResponseRecorder) {
		t.Helper()
		for name := range rec.Header() {
			if strings.HasPrefix(name, "Access-Control-") {
				t.Fatal("unexpected CORS header", name)
			}
		}
	}

	t.Run("PreflightMatch", func(t *testing.T) {
		req := preflight(bucketURL+"/object", origin, http.MethodPut)
		req.Header.Set("Access-Control-Request-Headers", "x-AMZ-date, Content-Type")
		rec := serve(req)
		if rec.Code != http.StatusOK {
			t.Fatal("unexpected status", rec.Code)
		}
		for name, want := range map[string]string{
			"Access-Control-Allow-Origin":      origin,
			"Access-Control-Allow-Credentials": "true",
			"Access-Control-Allow-Methods":     "GET, PUT",
			"Access-Control-Allow-Headers":     "x-AMZ-date, Content-Type",
			"Access-Control-Expose-Headers":    "ETag",
			"Access-Control-Max-Age":           "60",
			"Vary":                             "Origin, Access-Control-Request-Headers, Access-Control-Request-Method",
		} {
			if got := rec.Header().Get(name); got != want {
				t.Fatalf("%s = %q, want %q", name, got, want)
			}
		}

		req.Header.Set("Access-Control-Request-Headers", "X-Custom")
		rec = serve(req)
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Expose-Headers") != "X-Other" {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		}
	})
	t.Run("PreflightMiss", func(t *testing.T) {
		rec := serve(preflight(bucketURL, "https://evil.example", http.MethodPut))
		assertError(t, rec, s3errs.ErrAccessForbidden)
		assertNoCORS(t, rec)
	})
	t.Run("MissingRequestMethod", func(t *testing.T) {
		rec := serve(preflight(bucketURL, origin, ""))
		assertError(t, rec, s3errs.ErrAccessForbidden)
		assertNoCORS(t, rec)
	})
	t.Run("OptionsWithoutOrigin", func(t *testing.T) {
		req := preflight(bucketURL+"/object", "", http.MethodGet)
		rec := serve(req)
		assertError(t, rec, s3errs.ErrBadRequestMissingOrigin)
		assertNoCORS(t, rec)
	})
	t.Run("ActualMiss", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, bucketURL, nil)
		req.Header.Set("Origin", "https://evil.example")
		rec := serve(req)
		if rec.Code != http.StatusOK {
			t.Fatal("unexpected status", rec.Code)
		}
		assertNoCORS(t, rec)
	})
	t.Run("UnconfiguredBucket", func(t *testing.T) {
		rec := serve(preflight("http://localhost/"+unconfigured, origin, ""))
		if rec.Code != http.StatusNoContent || rec.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		}
	})
	t.Run("LookupError", func(t *testing.T) {
		wrapped.err = errors.New("CORS lookup failed")
		defer func() { wrapped.err = nil }()

		rec := serve(preflight(bucketURL, origin, http.MethodGet))
		assertError(t, rec, s3errs.ErrInternalError)
		assertNoCORS(t, rec)

		req := httptest.NewRequest(http.MethodGet, bucketURL, nil)
		req.Header.Set("Origin", origin)
		rec = serve(req)
		if rec.Code != http.StatusOK || rec.Header().Get("Vary") != "Origin" {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		}
		assertNoCORS(t, rec)
	})
	t.Run("VirtualHostedPreflight", func(t *testing.T) {
		req := preflight("http://"+bucket+".localhost:9000/object", origin, http.MethodGet)
		rec := serve(req)
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != origin {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		} else if req.URL.Path != "/object" {
			t.Fatal("unexpected path", req.URL.Path)
		}
	})
	t.Run("AuthenticationErrorRetainsCORS", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, bucketURL, nil)
		req.Header.Set("Origin", origin)
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 invalid")
		rec := serve(req)
		assertError(t, rec, s3errs.ErrInvalidRequest)
		if rec.Header().Get("Access-Control-Allow-Origin") != origin {
			t.Fatal("unexpected headers", rec.Header())
		}
	})
	t.Run("WithoutOriginSkipsLookup", func(t *testing.T) {
		before := wrapped.calls
		rec := serve(httptest.NewRequest(http.MethodGet, bucketURL, nil))
		if rec.Code != http.StatusOK {
			t.Fatal("unexpected status", rec.Code)
		} else if got := wrapped.calls - before; got != 0 {
			t.Fatal("unexpected CORS lookups", got)
		}
		assertNoCORS(t, rec)

		serve(preflight(bucketURL, origin, http.MethodGet))
		if got := wrapped.calls - before; got != 1 {
			t.Fatal("unexpected CORS lookups", got)
		}
	})
	t.Run("HeaderList", func(t *testing.T) {
		req := preflight(bucketURL, origin, http.MethodPut)
		req.Header.Set("Access-Control-Request-Headers", "content-type,,x-amz-date")
		rec := serve(req)
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Headers") != "content-type, x-amz-date" {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		}

		for _, blank := range []string{"", " ,, "} {
			req.Header.Set("Access-Control-Request-Headers", blank)
			rec = serve(req)
			if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Headers") != "" {
				t.Fatal("unexpected response", rec.Code, rec.Header())
			}
		}

		for _, list := range []string{"bad name", "x-amz-" + strings.Repeat("a", 8<<10), strings.Repeat("x-amz-date,", 129)} {
			req.Header.Set("Access-Control-Request-Headers", list)
			rec = serve(req)
			assertError(t, rec, s3errs.ErrAccessForbidden)
			assertNoCORS(t, rec)
		}
	})
	t.Run("MiddleOriginWildcard", func(t *testing.T) {
		const matched = "https://app-preview.example"
		rec := serve(preflight(bucketURL, matched, http.MethodPut))
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != matched {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		}

		rec = serve(preflight(bucketURL, matched+".evil", http.MethodPut))
		assertError(t, rec, s3errs.ErrAccessForbidden)
		assertNoCORS(t, rec)
	})
	t.Run("WildcardOrigin", func(t *testing.T) {
		rec := serve(preflight(bucketURL, "https://other.example", http.MethodHead))
		if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatal("unexpected response", rec.Code, rec.Header())
		} else if rec.Header().Get("Access-Control-Allow-Credentials") != "" {
			t.Fatal("credentials allowed for a wildcard origin")
		}
	})
}
