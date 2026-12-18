package s3_test

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/aws/aws-sdk-go-v2/aws"
	service "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestBucketLifecycleConfiguration(t *testing.T) {
	s3Tester := testutil.NewTester(t, testutil.WithKeyPair("other", "foo", "bar"))

	const bucket = "lifecycle-bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// no configuration yet
	_, err := s3Tester.GetBucketLifecycleConfiguration(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchLifecycleConfiguration, err)

	rules := []types.LifecycleRule{
		{
			ID:     aws.String("abort-incomplete"),
			Status: types.ExpirationStatusEnabled,
			Filter: &types.LifecycleRuleFilter{Prefix: aws.String("uploads/")},
			AbortIncompleteMultipartUpload: &types.AbortIncompleteMultipartUpload{
				DaysAfterInitiation: aws.Int32(7),
			},
		},
		{
			ID:         aws.String("expire-logs"),
			Status:     types.ExpirationStatusEnabled,
			Filter:     &types.LifecycleRuleFilter{Prefix: aws.String("logs/")},
			Expiration: &types.LifecycleExpiration{Days: aws.Int32(30)},
		},
	}

	// store the configuration
	if err := s3Tester.PutBucketLifecycleConfiguration(t.Context(), bucket, rules); err != nil {
		t.Fatal(err)
	}

	// read it back
	resp, err := s3Tester.GetBucketLifecycleConfiguration(t.Context(), bucket)
	if err != nil {
		t.Fatal(err)
	} else if len(resp.Rules) != 2 {
		t.Fatalf("expected 2 rules, got %d", len(resp.Rules))
	} else if abort := resp.Rules[0].AbortIncompleteMultipartUpload; abort == nil || aws.ToInt32(abort.DaysAfterInitiation) != 7 {
		t.Fatalf("unexpected abort rule: %+v", resp.Rules[0])
	} else if exp := resp.Rules[1].Expiration; exp == nil || aws.ToInt32(exp.Days) != 30 {
		t.Fatalf("unexpected expiration rule: %+v", resp.Rules[1])
	}

	// a bucket we don't own is forbidden
	otherTester := s3Tester.ChangeAccessKey(t, "foo", "bar")
	_, err = otherTester.GetBucketLifecycleConfiguration(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// delete the configuration
	if err := s3Tester.DeleteBucketLifecycle(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.GetBucketLifecycleConfiguration(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchLifecycleConfiguration, err)

	// delete is idempotent
	if err := s3Tester.DeleteBucketLifecycle(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// unknown bucket
	err = s3Tester.PutBucketLifecycleConfiguration(t.Context(), "nonexistent", rules)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// a rule without an action is refused as S3 refuses it
	err = s3Tester.PutBucketLifecycleConfiguration(t.Context(), bucket, []types.LifecycleRule{{
		Status: types.ExpirationStatusEnabled,
		Filter: &types.LifecycleRuleFilter{Prefix: aws.String("")},
	}})
	testutil.AssertS3Error(t, s3errs.ErrInvalidRequestLifecycleAction, err)

	// an unsupported feature maps onto ErrNotImplemented; a transition must be
	// rejected, not silently dropped from the stored configuration
	err = s3Tester.PutBucketLifecycleConfiguration(t.Context(), bucket, []types.LifecycleRule{{
		Status:     types.ExpirationStatusEnabled,
		Filter:     &types.LifecycleRuleFilter{Prefix: aws.String("")},
		Expiration: &types.LifecycleExpiration{Days: aws.Int32(1)},
		Transitions: []types.Transition{{
			Days:         aws.Int32(1),
			StorageClass: types.TransitionStorageClassGlacier,
		}},
	}})
	testutil.AssertS3Error(t, s3errs.ErrNotImplemented, err)
}

func TestLifecycleExpirationResponseHeader(t *testing.T) {
	s3Tester := testutil.NewTester(t)
	client := s3Tester.Client()

	const bucket = "lifecycle-bucket"
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// a fixed future Date keeps the expected header deterministic regardless of
	// when the object is created
	expiry := time.Date(2999, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := s3Tester.PutBucketLifecycleConfiguration(t.Context(), bucket, []types.LifecycleRule{{
		ID:         aws.String("expire-logs"),
		Status:     types.ExpirationStatusEnabled,
		Filter:     &types.LifecycleRuleFilter{Prefix: aws.String("logs/")},
		Expiration: &types.LifecycleExpiration{Date: aws.Time(expiry)},
	}}); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("expiry-date=%q, rule-id=%q", expiry.Format(http.TimeFormat), "expire-logs")

	// PutObject, GetObject and HeadObject all advertise the applicable rule
	const object = "logs/app.log"
	put, err := client.PutObject(t.Context(), &service.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
		Body:   strings.NewReader("hello"),
	})
	if err != nil {
		t.Fatal(err)
	} else if got := aws.ToString(put.Expiration); got != want {
		t.Fatalf("expected PutObject expiration %q, got %q", want, got)
	}

	get, err := client.GetObject(t.Context(), &service.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
	})
	if err != nil {
		t.Fatal(err)
	}
	get.Body.Close()
	if got := aws.ToString(get.Expiration); got != want {
		t.Fatalf("expected GetObject expiration %q, got %q", want, got)
	}

	head, err := client.HeadObject(t.Context(), &service.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
	})
	if err != nil {
		t.Fatal(err)
	} else if got := aws.ToString(head.Expiration); got != want {
		t.Fatalf("expected HeadObject expiration %q, got %q", want, got)
	}

	// an object outside the rule's prefix carries no expiration header
	const unmatched = "data/app.log"
	if _, err := client.PutObject(t.Context(), &service.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(unmatched),
		Body:   strings.NewReader("hello"),
	}); err != nil {
		t.Fatal(err)
	}
	get, err = client.GetObject(t.Context(), &service.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(unmatched),
	})
	if err != nil {
		t.Fatal(err)
	}
	get.Body.Close()
	if get.Expiration != nil {
		t.Fatalf("expected no expiration header, got %q", aws.ToString(get.Expiration))
	}
}

func TestLifecycleCutoffs(t *testing.T) {
	now := time.Date(2026, 6, 9, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		exp         *s3.LifecycleExpiration
		dayDuration time.Duration // zero defaults to 24h
		want        time.Time
		ok          bool
	}{
		{"nil", nil, 0, time.Time{}, false},
		// Days is anchored to the start of the current UTC day, not a rolling
		// window from now: 3 days before 2026-06-09T12:00Z is 2026-06-06T00:00Z.
		{"days", &s3.LifecycleExpiration{Days: 3}, 0, time.Date(2026, 6, 6, 0, 0, 0, 0, time.UTC), true},
		// a shortened day duration drops the calendar anchoring: 5 "days" of
		// 10s is a flat 50s before now.
		{"accelerated days", &s3.LifecycleExpiration{Days: 5}, 10 * time.Second, now.Add(-50 * time.Second), true},
		// a window that overflows int64 nanoseconds reaches nothing rather
		// than wrapping to a cutoff in the future
		{"overflowing days", &s3.LifecycleExpiration{Days: 106752}, 0, time.Time{}, true},
		{"past date", &s3.LifecycleExpiration{Date: "2020-01-01T00:00:00.000Z"}, 0, now, true},
		{"future date", &s3.LifecycleExpiration{Date: "2030-01-01T00:00:00.000Z"}, 0, time.Time{}, false},
		{"delete marker only", &s3.LifecycleExpiration{ExpiredObjectDeleteMarker: aws.Bool(true)}, 0, time.Time{}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dayDuration := tc.dayDuration
			if dayDuration == 0 {
				dayDuration = 24 * time.Hour
			}
			if got, ok := tc.exp.ExpiryCutoff(now, dayDuration); ok != tc.ok {
				t.Fatalf("expected ok=%v, got %v", tc.ok, ok)
			} else if ok && !got.Equal(tc.want) {
				t.Fatalf("expected cutoff %v, got %v", tc.want, got)
			}
		})
	}

	// AbortCutoff is anchored the same way as Days expiration: 5 days before
	// 2026-06-09T12:00Z is 2026-06-04T00:00Z.
	abort := &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 5}
	want := time.Date(2026, 6, 4, 0, 0, 0, 0, time.UTC)
	if got := abort.AbortCutoff(now, 24*time.Hour); !got.Equal(want) {
		t.Fatalf("expected abort cutoff %v, got %v", want, got)
	}

	// NoncurrentDays is anchored the same way, 30 days before 2026-06-09T12:00Z
	// is 2026-05-10T00:00Z
	aged := &s3.LifecycleNoncurrentVersionExpiration{NoncurrentDays: 30}
	want = time.Date(2026, 5, 10, 0, 0, 0, 0, time.UTC)
	if got := aged.NoncurrentCutoff(now, 24*time.Hour); !got.Equal(want) {
		t.Fatalf("expected noncurrent cutoff %v, got %v", want, got)
	}

	// without NoncurrentDays the cutoff is now, so a version demoted moments
	// ago still qualifies and only the retain count holds it back
	counted := &s3.LifecycleNoncurrentVersionExpiration{NewerNoncurrentVersions: aws.Int(5)}
	if got := counted.NoncurrentCutoff(now, 24*time.Hour); !got.Equal(now) {
		t.Fatalf("expected noncurrent cutoff %v, got %v", now, got)
	}
	if got := counted.Retain(); got != 5 {
		t.Fatalf("expected retain 5, got %d", got)
	}
	if got := aged.Retain(); got != 0 {
		t.Fatalf("expected retain 0 when unset, got %d", got)
	}
}

func TestLifecycleConfigurationValidate(t *testing.T) {
	enabled := func(rule s3.LifecycleRule) s3.LifecycleConfiguration {
		rule.Status = s3.LifecycleStatusEnabled
		if rule.Prefix == nil && rule.Filter == nil {
			// an explicitly empty filter matches the whole bucket
			rule.Filter = &s3.LifecycleFilter{}
		}
		return s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{rule}}
	}

	// wantErr is the expected wrapped sentinel error, or nil when the
	// configuration is valid.
	tests := []struct {
		name    string
		config  s3.LifecycleConfiguration
		wantErr error
	}{
		{"valid abort", enabled(s3.LifecycleRule{AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 7}}), nil},
		{"valid days", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: 30}}), nil},
		{"valid date", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Date: "2020-01-01T00:00:00.000Z"}}), nil},
		{"id at limit", enabled(s3.LifecycleRule{ID: strings.Repeat("a", 255), Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"id too long", enabled(s3.LifecycleRule{ID: strings.Repeat("a", 256), Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrInvalidArgument},
		{"control character in id", enabled(s3.LifecycleRule{ID: "a\x01", Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"control character in prefix", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Prefix: aws.String("logs\x01/")}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"duplicate ids", s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{
			{ID: "dup", Status: s3.LifecycleStatusEnabled, Filter: &s3.LifecycleFilter{}, Expiration: &s3.LifecycleExpiration{Days: 1}},
			{ID: "dup", Status: s3.LifecycleStatusEnabled, Filter: &s3.LifecycleFilter{}, Expiration: &s3.LifecycleExpiration{Days: 2}},
		}}, s3errs.ErrInvalidArgument},
		{"no rules", s3.LifecycleConfiguration{}, s3errs.ErrMalformedXML},
		{"bad status", s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{{Status: "Bogus", Expiration: &s3.LifecycleExpiration{Days: 1}}}}, s3errs.ErrMalformedXML},
		{"prefix and filter", enabled(s3.LifecycleRule{Prefix: aws.String(""), Filter: &s3.LifecycleFilter{}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"no prefix or filter", s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{{Status: s3.LifecycleStatusEnabled, Expiration: &s3.LifecycleExpiration{Days: 1}}}}, s3errs.ErrMalformedXML},
		{"no action", enabled(s3.LifecycleRule{}), s3errs.ErrInvalidRequestLifecycleAction},
		{"days and date", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: 1, Date: "2020-01-01T00:00:00.000Z"}}), s3errs.ErrMalformedXML},
		{"negative days", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: -1}}), s3errs.ErrInvalidArgument},
		{"zero days", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{}}), s3errs.ErrInvalidArgument},
		{"bad date", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Date: "not-a-date"}}), s3errs.ErrMalformedXML},
		{"non-midnight date", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Date: "2020-01-01T12:34:56Z"}}), s3errs.ErrInvalidArgument},
		{"days and expired delete marker", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: 1, ExpiredObjectDeleteMarker: aws.Bool(true)}}), s3errs.ErrMalformedXML},
		{"abort zero days", enabled(s3.LifecycleRule{AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 0}}), s3errs.ErrMalformedXML},
		{"tag filter", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Tag: &s3.Tag{Key: "k", Value: "v"}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"filter prefix and and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String("a/"), And: &s3.LifecycleAndOperator{Prefix: aws.String("b/")}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"empty and filter", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"size greater than filter", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(128)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"size less than filter", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeLessThan: aws.Int64(1024)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"and size bound only", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{ObjectSizeGreaterThan: aws.Int64(128)}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"and prefix and size range", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Prefix: aws.String("logs/"), ObjectSizeGreaterThan: aws.Int64(128), ObjectSizeLessThan: aws.Int64(1024)}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"size range without and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(128), ObjectSizeLessThan: aws.Int64(1024)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"prefix and size without and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String("logs/"), ObjectSizeGreaterThan: aws.Int64(128)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"empty prefix and size without and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String(""), ObjectSizeGreaterThan: aws.Int64(2000)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"empty prefix and size range without and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String(""), ObjectSizeGreaterThan: aws.Int64(128), ObjectSizeLessThan: aws.Int64(1024)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		// an outer prefix alongside And would be read by EffectivePrefix and
		// widen the rule past the And prefix, so both forms are rejected
		{"empty prefix and and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String(""), And: &s3.LifecycleAndOperator{Prefix: aws.String("logs/"), ObjectSizeGreaterThan: aws.Int64(50)}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		{"empty prefix and bare and", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String(""), And: &s3.LifecycleAndOperator{Prefix: aws.String("logs/")}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrMalformedXML},
		// an incomplete upload has no object size, so a bound cannot bind it
		{"size filter with abort", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(1000)}, AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 7}}), s3errs.ErrInvalidRequest},
		{"and size filter with abort", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Prefix: aws.String("logs/"), ObjectSizeLessThan: aws.Int64(1000)}}, AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 7}}), s3errs.ErrInvalidRequest},
		{"size filter with abort and expiration", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(1000)}, Expiration: &s3.LifecycleExpiration{Days: 1}, AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 7}}), s3errs.ErrInvalidRequest},
		{"prefix filter with abort", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String("logs/")}, AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 7}}), nil},
		{"inverted size range", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{ObjectSizeGreaterThan: aws.Int64(1024), ObjectSizeLessThan: aws.Int64(128)}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrInvalidRequestLifecycleSize},
		{"empty size range", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{ObjectSizeGreaterThan: aws.Int64(128), ObjectSizeLessThan: aws.Int64(128)}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrInvalidRequestLifecycleSize},
		{"negative size bound", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(-1)}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrInvalidArgument},
		{"and tag filter", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Prefix: aws.String("logs/"), Tags: s3.TagSet{{Key: "k", Value: "v"}}}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), nil},
		{"duplicate tag keys", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Tags: s3.TagSet{{Key: "k", Value: "v"}, {Key: "k", Value: "w"}}}}, Expiration: &s3.LifecycleExpiration{Days: 1}}), s3errs.ErrInvalidTag},
		{"abort with tag filter", enabled(s3.LifecycleRule{Filter: &s3.LifecycleFilter{Tag: &s3.Tag{Key: "k", Value: "v"}}, AbortIncompleteMultipartUpload: &s3.AbortIncompleteMultipartUpload{DaysAfterInitiation: 1}}), s3errs.ErrInvalidRequest},
		{"transition action", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: 1}, Transitions: []s3.LifecycleUnsupportedAction{{}}}), s3errs.ErrNotImplemented},
		{"noncurrent version transition action", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: 1}, NoncurrentVersionTransitions: []s3.LifecycleUnsupportedAction{{}}}), s3errs.ErrNotImplemented},
		{"noncurrent days", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NoncurrentDays: 30}}), nil},
		{"noncurrent days with expiration", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{Days: 60}, NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NoncurrentDays: 30}}), nil},
		{"newer noncurrent versions", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NewerNoncurrentVersions: aws.Int(10)}}), nil},
		{"newer noncurrent versions at limit", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NewerNoncurrentVersions: aws.Int(100)}}), nil},
		{"newer noncurrent versions above limit", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NewerNoncurrentVersions: aws.Int(101)}}), s3errs.ErrInvalidArgument},
		{"newer noncurrent versions below one", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NewerNoncurrentVersions: aws.Int(0)}}), s3errs.ErrInvalidArgument},
		{"newer noncurrent versions without filter", s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{{Status: s3.LifecycleStatusEnabled, Prefix: aws.String("logs/"), NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NewerNoncurrentVersions: aws.Int(10)}}}}, s3errs.ErrInvalidRequest},
		{"negative noncurrent days", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NoncurrentDays: -1}}), s3errs.ErrInvalidArgumentNoncurrentDays},
		{"empty noncurrent expiration", enabled(s3.LifecycleRule{NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{}}), s3errs.ErrInvalidArgumentNoncurrentDays},
		{"expired delete marker", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{ExpiredObjectDeleteMarker: aws.Bool(true)}}), nil},
		{"expired delete marker with noncurrent expiration", enabled(s3.LifecycleRule{Expiration: &s3.LifecycleExpiration{ExpiredObjectDeleteMarker: aws.Bool(true)}, NoncurrentVersionExpiration: &s3.LifecycleNoncurrentVersionExpiration{NoncurrentDays: 30}}), nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.config.Validate(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestLifecycleExpirationHeader(t *testing.T) {
	// last-modified just after midnight so the +Days window rounds up to a
	// predictable midnight boundary.
	mod := time.Date(2026, 6, 11, 9, 30, 0, 0, time.UTC)

	config := s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{
		{ID: "disabled", Status: s3.LifecycleStatusDisabled, Prefix: aws.String("logs/"), Expiration: &s3.LifecycleExpiration{Days: 1}},
		{ID: "soon", Status: s3.LifecycleStatusEnabled, Prefix: aws.String("logs/"), Expiration: &s3.LifecycleExpiration{Days: 3}},
		{ID: "later", Status: s3.LifecycleStatusEnabled, Prefix: aws.String("logs/"), Expiration: &s3.LifecycleExpiration{Days: 10}},
	}}

	// the soonest applicable enabled rule wins: 2026-06-11 09:30 + 3 days =
	// 2026-06-14 09:30, rounded up to the next midnight = 2026-06-15.
	want := `expiry-date="Mon, 15 Jun 2026 00:00:00 GMT", rule-id="soon"`
	if got := config.ExpirationHeader("logs/app.log", 512, mod, nil); got != want {
		t.Fatalf("expected %q, got %q", want, got)
	}

	// no rule matches a different prefix
	if got := config.ExpirationHeader("data/app.log", 512, mod, nil); got != "" {
		t.Fatalf("expected no header, got %q", got)
	}

	// a rule bounding size is reported only for an object the bounds admit,
	// and never when the size is unknown
	sized := s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{
		{ID: "big", Status: s3.LifecycleStatusEnabled, Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(1024)}, Expiration: &s3.LifecycleExpiration{Days: 3}},
	}}
	if got := sized.ExpirationHeader("logs/app.log", 2048, mod, nil); got == "" {
		t.Fatal("expected a header for an object above the lower bound")
	}
	if got := sized.ExpirationHeader("logs/app.log", 1024, mod, nil); got != "" {
		t.Fatalf("expected no header at the excluded bound, got %q", got)
	}
	if got := sized.ExpirationHeader("logs/app.log", -1, mod, nil); got != "" {
		t.Fatalf("expected no header for an unknown size, got %q", got)
	}

	// a rule filtering by tags is reported only for an object carrying all of
	// them, as well as matching the rule's prefix
	tagged := s3.LifecycleConfiguration{Rules: []s3.LifecycleRule{
		{ID: "tagged", Status: s3.LifecycleStatusEnabled, Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Prefix: aws.String("logs/"), Tags: s3.TagSet{{Key: "project", Value: "one"}, {Key: "empty", Value: ""}}}}, Expiration: &s3.LifecycleExpiration{Days: 3}},
	}}
	if got := tagged.ExpirationHeader("logs/app.log", 512, mod, s3.TagSet{{Key: "empty", Value: ""}, {Key: "project", Value: "one"}, {Key: "extra", Value: "x"}}); got == "" {
		t.Fatal("expected a header for an object carrying every tag")
	}
	if got := tagged.ExpirationHeader("logs/app.log", 512, mod, s3.TagSet{{Key: "project", Value: "one"}}); got != "" {
		t.Fatalf("expected no header for an object missing a tag, got %q", got)
	}
	if got := tagged.ExpirationHeader("logs/app.log", 512, mod, s3.TagSet{{Key: "project", Value: "two"}, {Key: "empty", Value: ""}}); got != "" {
		t.Fatalf("expected no header for a different tag value, got %q", got)
	}
	if got := tagged.ExpirationHeader("data/app.log", 512, mod, s3.TagSet{{Key: "project", Value: "one"}, {Key: "empty", Value: ""}}); got != "" {
		t.Fatalf("expected no header for a different prefix, got %q", got)
	}
}

func TestLifecycleEffectivePrefix(t *testing.T) {
	tests := []struct {
		name string
		rule s3.LifecycleRule
		want string
	}{
		{"none", s3.LifecycleRule{}, ""},
		{"rule prefix", s3.LifecycleRule{Prefix: aws.String("a/")}, "a/"},
		{"filter prefix", s3.LifecycleRule{Filter: &s3.LifecycleFilter{Prefix: aws.String("b/")}}, "b/"},
		{"and prefix", s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{Prefix: aws.String("c/")}}}, "c/"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.rule.EffectivePrefix(); got != tc.want {
				t.Fatalf("expected %q, got %q", tc.want, got)
			}
		})
	}
}

func TestLifecycleEffectiveSizeRange(t *testing.T) {
	tests := []struct {
		name   string
		rule   s3.LifecycleRule
		wantGT *int64
		wantLT *int64
	}{
		{"none", s3.LifecycleRule{}, nil, nil},
		{"rule prefix only", s3.LifecycleRule{Prefix: aws.String("a/")}, nil, nil},
		{"filter bounds", s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeGreaterThan: aws.Int64(128)}}, aws.Int64(128), nil},
		{"and bounds", s3.LifecycleRule{Filter: &s3.LifecycleFilter{And: &s3.LifecycleAndOperator{ObjectSizeGreaterThan: aws.Int64(128), ObjectSizeLessThan: aws.Int64(1024)}}}, aws.Int64(128), aws.Int64(1024)},
		{"and wins over filter", s3.LifecycleRule{Filter: &s3.LifecycleFilter{ObjectSizeLessThan: aws.Int64(1), And: &s3.LifecycleAndOperator{ObjectSizeLessThan: aws.Int64(1024)}}}, nil, aws.Int64(1024)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gt, lt := tc.rule.EffectiveSizeRange()
			if !reflect.DeepEqual(gt, tc.wantGT) || !reflect.DeepEqual(lt, tc.wantLT) {
				t.Fatalf("expected (%v, %v), got (%v, %v)", tc.wantGT, tc.wantLT, gt, lt)
			}
		})
	}
}
