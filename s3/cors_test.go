package s3_test

import (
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
	rule := func(mutate func(*types.CORSRule)) []types.CORSRule {
		r := types.CORSRule{AllowedOrigins: []string{"*"}, AllowedMethods: []string{http.MethodGet}}
		mutate(&r)
		return []types.CORSRule{r}
	}

	// too many rules
	tooMany := make([]types.CORSRule, 101)
	for i := range tooMany {
		tooMany[i] = rule(func(*types.CORSRule) {})[0]
	}
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(tooMany))

	// unsupported method
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.AllowedMethods = []string{"PATCH"} })))

	// more than one wildcard
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.AllowedOrigins = []string{"https://*.*.com"} })))
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.AllowedHeaders = []string{"x-*-*"} })))

	// ID too long
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.ID = aws.String(strings.Repeat("a", 256)) })))
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.ID = aws.String(strings.Repeat("é", 256)) })))

	// negative max age
	testutil.AssertS3Error(t, s3errs.ErrMalformedXML, putCORS(rule(func(r *types.CORSRule) { r.MaxAgeSeconds = aws.Int32(-1) })))

	// nothing was stored
	_, err := client.GetBucketCors(t.Context(), &service.GetBucketCorsInput{Bucket: aws.String(bucket)})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchCORSConfiguration, err)

	// the ID limit counts characters, not bytes
	if err := putCORS(rule(func(r *types.CORSRule) { r.ID = aws.String(strings.Repeat("é", 255)) })); err != nil {
		t.Fatal(err)
	}
}
