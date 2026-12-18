package s3

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestValidateBucketName(t *testing.T) {
	type tcase struct {
		name string
		err  *s3errs.Error
	}

	baseCases := []tcase{
		{"", &s3errs.ErrInvalidBucketName},

		// This is not in nameCases because appending labels to it will cause an error:
		{strings.Repeat("1", 63), nil},

		// Appending labels to these causes them to pass:
		{"192.168.1.1", &s3errs.ErrInvalidBucketName},     // IP addresses are not allowed as bucket names. These may trip the "3-char min" rule first.
		{"192.168.111.111", &s3errs.ErrInvalidBucketName}, // These should not trip the 3-char min but should still fail.
	}

	nameCases := []tcase{
		{"yep", nil},
		{"0yep", nil},
		{"yep0", nil},
		{"y-p", nil},
		{"y--p", nil},

		{"NUP", &s3errs.ErrInvalidBucketName},
		{"n🤡p", &s3errs.ErrInvalidBucketName}, // UTF-8 is effectively invalid because the high bytes fall outside the legal range
		{"-nup", &s3errs.ErrInvalidBucketName},
		{"nup-", &s3errs.ErrInvalidBucketName},
		{"-nup-", &s3errs.ErrInvalidBucketName},

		{"1", &s3errs.ErrInvalidBucketName},  // Too short
		{"12", &s3errs.ErrInvalidBucketName}, // Too short
		{"123", nil},
		{strings.Repeat("1", 64), &s3errs.ErrInvalidBucketName},
	}

	// All the same rules that apply to names apply to "labels" (the "."-separated
	// portions of a bucket name, like DNS):
	var labelCases []tcase
	for _, tc := range nameCases {
		labelCases = append(labelCases, []tcase{
			{name: fmt.Sprintf("%s.label", tc.name), err: tc.err},
			{name: fmt.Sprintf("label.%s", tc.name), err: tc.err},
			{name: fmt.Sprintf("label.%s.label", tc.name), err: tc.err},
		}...)
	}

	var cases []tcase
	cases = append(cases, baseCases...)
	cases = append(cases, nameCases...)
	cases = append(cases, labelCases...)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateBucketName(tc.name)
			if tc.err != nil && !errors.Is(err, *tc.err) {
				t.Fatalf("name %q: expected error %v, got %v", tc.name, tc.err, err)
			} else if tc.err == nil && err != nil {
				t.Fatalf("name %q: expected no error, got %v", tc.name, err)
			}
		})
	}
}

// TestMetadataHeaders checks that only the object's own headers are stored.
func TestMetadataHeaders(t *testing.T) {
	kept := map[string]string{
		"X-Amz-Meta-Colour":   "blue",
		"Content-Type":        "text/plain",
		"Content-Disposition": "inline",
		"Content-Encoding":    "gzip",
		"Content-Language":    "en-GB",
		"Cache-Control":       "no-cache",
		"Expires":             "Thu, 01 Jan 2026 00:00:00 GMT",
	}
	dropped := []string{
		// signing
		"X-Amz-Content-Sha256",
		"X-Amz-Date",
		"X-Amz-Decoded-Content-Length",
		"X-Amz-Sdk-Checksum-Algorithm",
		"X-Amz-Trailer",
		"X-Amz-Security-Token",
		// the whole checksum family is written by the backend next to the
		// digest it computed, or read off the request and never stored
		"X-Amz-Checksum-Algorithm",
		"X-Amz-Checksum-Mode",
		"X-Amz-Checksum-Type",
		"X-Amz-Checksum-Crc32",
		"X-Amz-Checksum-Crc32c",
		"X-Amz-Checksum-Crc64nvme",
		"X-Amz-Checksum-Md5",
		"X-Amz-Checksum-Sha1",
		"X-Amz-Checksum-Sha256",
		"X-Amz-Checksum-Sha512",
		// routing
		"X-Amz-Copy-Source",
		"X-Amz-Metadata-Directive",
		// accepted and not implemented, so they must not read back as applied
		"X-Amz-Acl",
		"X-Amz-Storage-Class",
		"X-Amz-Website-Redirect-Location",
		// stored separately on the version, never as metadata
		"X-Amz-Tagging",
		"X-Amz-Tagging-Directive",
		"X-Amz-Object-Lock-Mode",
		"X-Amz-Object-Lock-Retain-Until-Date",
		"X-Amz-Object-Lock-Legal-Hold",
		// encryption
		"X-Amz-Server-Side-Encryption",
		"X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id",
		"X-Amz-Server-Side-Encryption-Customer-Key",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key",
		"X-Amz-Server-Side-Encryption-Not-Yet-Invented",
	}

	h := http.Header{}
	for k, v := range kept {
		h.Set(k, v)
	}
	for _, k := range dropped {
		h.Set(k, "value")
	}

	meta, err := metadataHeaders(h, MetadataSizeLimit)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range kept {
		if meta[k] != want {
			t.Fatal("mismatch", k, meta[k])
		}
	}
	for _, k := range dropped {
		if got, ok := meta[k]; ok {
			t.Fatal("stored", k, got)
		}
	}
	if len(meta) != len(kept) {
		t.Fatal("unexpected", len(meta))
	}
}

// TestWriteGetOrHeadObjectHeaders checks that metadata stored by an earlier
// version is filtered out of a response rather than served back.
func TestWriteGetOrHeadObjectHeaders(t *testing.T) {
	obj := &Object{
		LastModified: time.Now(),
		Metadata: map[string]string{
			"X-Amz-Server-Side-Encryption-Customer-Key": "pO3upElrwuEXSoFwCfnZPdSsmt/xWeFa0N9KgDijwVs=",
			"X-Amz-Security-Token":                      "session",
			"X-Amz-Date":                                "20260908T000000Z",
			"X-Amz-Object-Lock-Mode":                    "GOVERNANCE",
			"x-amz-meta-keep":                           "kept",
			"Content-Type":                              "text/plain",
			"X-Amz-Checksum-Type":                       "FULL_OBJECT",
			"X-Amz-Checksum-Crc32":                      "NhCmhg==",
		},
	}

	r := httptest.NewRequest(http.MethodGet, "/bucket/object", nil)
	r.Header.Set(HeaderXAMZChecksumMode, "ENABLED")

	w := httptest.NewRecorder()
	if err := writeGetOrHeadObjectHeaders(obj, w, r); err != nil {
		t.Fatal(err)
	}

	for _, k := range []string{
		"X-Amz-Server-Side-Encryption-Customer-Key",
		"X-Amz-Security-Token",
		"X-Amz-Date",
		"X-Amz-Object-Lock-Mode",
	} {
		if got := w.Header().Get(k); got != "" {
			t.Fatal("served", k, got)
		}
	}
	// user metadata keys are served lowercased
	if got := w.Header()["X-Amz-Meta-keep"]; len(got) != 1 || got[0] != "kept" {
		t.Fatal("mismatch", got)
	}
	if got := w.Header().Get("Content-Type"); got != "text/plain" {
		t.Fatal("mismatch", got)
	}
	// the stored checksum is served back even though a request cannot store it
	if got := w.Header().Get("X-Amz-Checksum-Type"); got != "FULL_OBJECT" {
		t.Fatal("mismatch", got)
	}
	if got := w.Header().Get("X-Amz-Checksum-Crc32"); got != "NhCmhg==" {
		t.Fatal("mismatch", got)
	}

	w = httptest.NewRecorder()
	if err := writeGetOrHeadObjectHeaders(obj, w, httptest.NewRequest(http.MethodGet, "/bucket/object", nil)); err != nil {
		t.Fatal(err)
	}
	if got := w.Header().Get("X-Amz-Checksum-Type"); got != "" {
		t.Fatal("served", got)
	}
	if got := w.Header().Get("X-Amz-Checksum-Crc32"); got != "" {
		t.Fatal("served", got)
	}

	// a part read of a multipart object that stored no part digest reports
	// nothing, since the object checksum covers more than the part served
	obj.Range = &ObjectRange{Start: 0, Length: 10}
	obj.Size = 30
	obj.PartsCount = aws.Int32(3)
	obj.Metadata["X-Amz-Checksum-Sha256"] = "arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+0="

	partRequest := httptest.NewRequest(http.MethodGet, "/bucket/object?partNumber=1", nil)
	partRequest.Header.Set(HeaderXAMZChecksumMode, "ENABLED")

	w = httptest.NewRecorder()
	if err := writeGetOrHeadObjectHeaders(obj, w, partRequest); err != nil {
		t.Fatal(err)
	}
	if got := w.Header().Get("X-Amz-Checksum-Sha256"); got != "" {
		t.Fatal("served", got)
	}

	// the same read of a single part object reports the object's digest, which
	// covers that one part in full
	obj.PartsCount = aws.Int32(1)

	w = httptest.NewRecorder()
	if err := writeGetOrHeadObjectHeaders(obj, w, partRequest); err != nil {
		t.Fatal(err)
	}
	if got := w.Header().Get("X-Amz-Checksum-Sha256"); got == "" {
		t.Fatal("served nothing")
	}
}

// TestRequestObjectLock checks the per version lock headers a write may carry.
func TestRequestObjectLock(t *testing.T) {
	futureTime := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	future := futureTime.Format(time.RFC3339Nano)
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)

	tests := []struct {
		name    string
		headers map[string]string
		err     *s3errs.Error
		want    *ObjectLockState
	}{
		{name: "None"},
		{
			name:    "Governance",
			headers: map[string]string{HeaderObjectLockMode: ObjectLockModeGovernance, HeaderObjectLockRetainUntilDate: future},
			want:    &ObjectLockState{Mode: ObjectLockModeGovernance, RetainUntil: futureTime},
		},
		{
			name:    "Compliance",
			headers: map[string]string{HeaderObjectLockMode: ObjectLockModeCompliance, HeaderObjectLockRetainUntilDate: future},
			want:    &ObjectLockState{Mode: ObjectLockModeCompliance, RetainUntil: futureTime},
		},
		{
			name:    "LegalHoldAlone",
			headers: map[string]string{HeaderObjectLockLegalHold: LegalHoldOn},
			want:    &ObjectLockState{LegalHold: LegalHoldOn},
		},
		{
			name:    "LegalHoldOff",
			headers: map[string]string{HeaderObjectLockLegalHold: LegalHoldOff},
			want:    &ObjectLockState{LegalHold: LegalHoldOff},
		},
		{
			name:    "ModeWithoutDate",
			headers: map[string]string{HeaderObjectLockMode: ObjectLockModeGovernance},
			err:     &s3errs.ErrInvalidArgumentLockHeaders,
		},
		{
			name:    "DateWithoutMode",
			headers: map[string]string{HeaderObjectLockRetainUntilDate: future},
			err:     &s3errs.ErrInvalidArgumentLockHeaders,
		},
		{
			name:    "UnknownMode",
			headers: map[string]string{HeaderObjectLockMode: "governance", HeaderObjectLockRetainUntilDate: future},
			err:     &s3errs.ErrInvalidArgumentLockMode,
		},
		{
			name:    "DateInThePast",
			headers: map[string]string{HeaderObjectLockMode: ObjectLockModeGovernance, HeaderObjectLockRetainUntilDate: past},
			err:     &s3errs.ErrInvalidArgumentRetainUntilDate,
		},
		{
			name:    "UnparseableDate",
			headers: map[string]string{HeaderObjectLockMode: ObjectLockModeGovernance, HeaderObjectLockRetainUntilDate: "2030-01-01"},
			err:     &s3errs.ErrInvalidRequest,
		},
		{
			name:    "UnknownLegalHold",
			headers: map[string]string{HeaderObjectLockLegalHold: "on"},
			err:     &s3errs.ErrInvalidArgumentLegalHold,
		},
		{
			name:    "EventHold",
			headers: map[string]string{HeaderObjectLockEventHold: "ON"},
			err:     &s3errs.ErrNotImplemented,
		},
		{
			name:    "EventHoldDurationDays",
			headers: map[string]string{HeaderObjectLockEventHoldDurationDays: "1"},
			err:     &s3errs.ErrNotImplemented,
		},
		{
			name:    "EventHoldDurationYears",
			headers: map[string]string{HeaderObjectLockEventHoldDurationYears: "1"},
			err:     &s3errs.ErrNotImplemented,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := http.Header{}
			for k, v := range tt.headers {
				h.Set(k, v)
			}

			got, err := requestObjectLock(h)
			if tt.err != nil {
				if !errors.Is(err, *tt.err) {
					t.Fatalf("expected %v, got %v", tt.err, err)
				}
				return
			} else if err != nil {
				t.Fatal(err)
			}

			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("expected %+v, got %+v", tt.want, got)
			}
		})
	}
}

func TestTagSetValidate(t *testing.T) {
	tests := []struct {
		name    string
		tags    TagSet
		limits  tagLimits
		wantErr error
	}{
		{"empty set", nil, objectTagLimits, nil},
		{"empty value", TagSet{{Key: "key", Value: ""}}, objectTagLimits, nil},
		{"unicode", TagSet{{Key: "日本語", Value: "Résumé 123 _.:/=+@-"}}, objectTagLimits, nil},
		{"separator spaces", TagSet{{Key: "key", Value: "a b c　d"}}, objectTagLimits, nil},
		{"empty key", TagSet{{Key: "", Value: "value"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"duplicate key", TagSet{{Key: "key", Value: "one"}, {Key: "key", Value: "two"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"keys differing only in case", TagSet{{Key: "classification", Value: "public"}, {Key: "Classification", Value: "secret"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"reserved prefix", TagSet{{Key: "aws:owner", Value: "one"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"reserved prefix uppercase", TagSet{{Key: "AWS:owner", Value: "one"}}, bucketTagLimits, s3errs.ErrInvalidTag},
		{"invalid character", TagSet{{Key: "key", Value: "value&"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"invalid utf8", TagSet{{Key: "key", Value: "\xff"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"tab", TagSet{{Key: "key", Value: "a\tb"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"newline", TagSet{{Key: "key\n", Value: "v"}}, bucketTagLimits, s3errs.ErrInvalidTag},
		{"carriage return", TagSet{{Key: "key", Value: "a\rb"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"max key", TagSet{{Key: strings.Repeat("界", 128), Value: "v"}}, objectTagLimits, nil},
		{"long key", TagSet{{Key: strings.Repeat("界", 129), Value: "v"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"max value", TagSet{{Key: "k", Value: strings.Repeat("界", 256)}}, objectTagLimits, nil},
		{"long value", TagSet{{Key: "k", Value: strings.Repeat("界", 257)}}, objectTagLimits, s3errs.ErrInvalidTag},
		// object tags count UTF-16 code units, bucket tags characters
		{"utf16 boundary", TagSet{{Key: strings.Repeat("𐐀", 64), Value: "v"}}, objectTagLimits, nil},
		{"utf16 exceeded", TagSet{{Key: strings.Repeat("𐐀", 65), Value: "v"}}, objectTagLimits, s3errs.ErrInvalidTag},
		{"bucket characters", TagSet{{Key: strings.Repeat("𐐀", 128), Value: "v"}}, bucketTagLimits, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.tags.validate(tc.limits); !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
		})
	}

	// each kind of tag set has its own limit on the number of tags
	for _, limits := range []tagLimits{objectTagLimits, bucketTagLimits} {
		t.Run(fmt.Sprintf("%d tags", limits.count), func(t *testing.T) {
			tags := make(TagSet, limits.count)
			for i := range tags {
				tags[i] = Tag{Key: fmt.Sprint(i), Value: "v"}
			}
			if err := tags.validate(limits); err != nil {
				t.Fatal(err)
			}
			tags = append(tags, Tag{Key: "extra", Value: "v"})
			if err := tags.validate(limits); !errors.Is(err, limits.tooMany) {
				t.Fatalf("expected %v, got %v", limits.tooMany, err)
			}
		})
	}
}

func TestParseTaggingXML(t *testing.T) {
	tests := []struct {
		name     string
		document string
		wantErr  error
	}{
		{"empty tag set", `<Tagging><TagSet/></Tagging>`, nil},
		{"namespaced", `<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>k</Key><Value/></Tag></TagSet></Tagging>`, nil},
		{"prolog", "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<!-- comment -->\n<Tagging><TagSet/></Tagging>\n", nil},
		{"empty document", ``, s3errs.ErrMalformedXML},
		{"leading text", `junk<Tagging><TagSet/></Tagging>`, s3errs.ErrMalformedXML},
		{"doctype", `<!DOCTYPE Tagging><Tagging><TagSet/></Tagging>`, s3errs.ErrMalformedXML},
		{"wrong namespace", `<Tagging xmlns="urn:wrong"><TagSet/></Tagging>`, s3errs.ErrMalformedXML},
		{"unknown attribute", `<Tagging extra="no"><TagSet/></Tagging>`, s3errs.ErrMalformedXML},
		{"wrong root", `<Other><TagSet/></Other>`, s3errs.ErrMalformedXML},
		// a missing TagSet must not clear the tags
		{"missing tag set", `<Tagging/>`, s3errs.ErrMalformedXML},
		{"two tag sets", `<Tagging><TagSet/><TagSet/></Tagging>`, s3errs.ErrMalformedXML},
		{"missing value", `<Tagging><TagSet><Tag><Key>k</Key></Tag></TagSet></Tagging>`, s3errs.ErrMalformedXML},
		{"missing key", `<Tagging><TagSet><Tag><Value>v</Value></Tag></TagSet></Tagging>`, s3errs.ErrMalformedXML},
		{"two keys", `<Tagging><TagSet><Tag><Key>k</Key><Key>v</Key></Tag></TagSet></Tagging>`, s3errs.ErrMalformedXML},
		{"unknown element", `<Tagging><TagSet><Unknown/></TagSet></Tagging>`, s3errs.ErrMalformedXML},
		{"nested key", `<Tagging><TagSet><Tag><Key><Nested/></Key><Value>v</Value></Tag></TagSet></Tagging>`, s3errs.ErrMalformedXML},
		{"trailing element", `<Tagging><TagSet/></Tagging><Other/>`, s3errs.ErrMalformedXML},
		{"trailing text", `<Tagging><TagSet/></Tagging>junk`, s3errs.ErrMalformedXML},
		{"text in tag set", `<Tagging><TagSet>junk</TagSet></Tagging>`, s3errs.ErrMalformedXML},
		{"duplicate key", `<Tagging><TagSet><Tag><Key>k</Key><Value>a</Value></Tag><Tag><Key>k</Key><Value>b</Value></Tag></TagSet></Tagging>`, s3errs.ErrInvalidTag},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseTaggingXML([]byte(tc.document), objectTagLimits); !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestParseCORSXML(t *testing.T) {
	const rule = `<CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule>`
	tests := []struct {
		name     string
		document string
		wantErr  error
	}{
		{"minimal", `<CORSConfiguration>` + rule + `</CORSConfiguration>`, nil},
		{"byte order mark", "\ufeff<CORSConfiguration>" + rule + `</CORSConfiguration>`, nil},
		{"namespaced", `<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` + rule + `</CORSConfiguration>`, nil},
		{"padded max age", `<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod><MaxAgeSeconds> 60 </MaxAgeSeconds></CORSRule></CORSConfiguration>`, nil},
		{"no rules", `<CORSConfiguration/>`, s3errs.ErrMalformedXML},
		{"wrong root", `<Other>` + rule + `</Other>`, s3errs.ErrMalformedXML},
		{"wrong namespace", `<CORSConfiguration xmlns="urn:wrong">` + rule + `</CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"unknown rule element", `<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedHeaders>*</AllowedHeaders></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"wrong case", `<CORSConfiguration><CORSRule><allowedOrigin>*</allowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"unknown root element", `<CORSConfiguration>` + rule + `<Other/></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"repeated ID", `<CORSConfiguration><CORSRule><ID>a</ID><ID>b</ID><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"repeated max age", `<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod><MaxAgeSeconds>1</MaxAgeSeconds><MaxAgeSeconds>2</MaxAgeSeconds></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"empty max age", `<CORSConfiguration><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod><MaxAgeSeconds/></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"nested element", `<CORSConfiguration><CORSRule><AllowedOrigin><Nested/></AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"text in rule", `<CORSConfiguration><CORSRule>junk<AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
		{"trailing element", `<CORSConfiguration>` + rule + `</CORSConfiguration><Other/>`, s3errs.ErrMalformedXML},
		{"trailing text", `<CORSConfiguration>` + rule + `</CORSConfiguration>junk`, s3errs.ErrMalformedXML},
		{"empty origin", `<CORSConfiguration><CORSRule><AllowedOrigin> </AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`, s3errs.ErrMalformedXML},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			config, err := parseCORSXML([]byte(tc.document))
			if err == nil {
				err = config.Validate()
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestRequestTags(t *testing.T) {
	tests := []struct {
		name    string
		header  string
		want    TagSet
		wantErr error
	}{
		{"empty", "", nil, nil},
		// the client's order is kept
		{"order", "b=2&a=1", TagSet{{Key: "b", Value: "2"}, {Key: "a", Value: "1"}}, nil},
		{"empty values", "key&&other=", TagSet{{Key: "key", Value: ""}, {Key: "other", Value: ""}}, nil},
		{"escaped", "spaced+key=a%20b", TagSet{{Key: "spaced key", Value: "a b"}}, nil},
		{"duplicate key", "a=1&a=2", nil, s3errs.ErrInvalidTag},
		{"semicolon", "a=1;b=2", nil, s3errs.ErrInvalidTag},
		{"bad escape", "a=%zz", nil, s3errs.ErrInvalidTag},
		{"too many", "a&b&c&d&e&f&g&h&i&j&k", nil, s3errs.ErrBadRequestObjectTagCount},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := requestTags(http.Header{HeaderTagging: {tc.header}})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			} else if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, got)
			}
		})
	}
}
