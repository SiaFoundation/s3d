package sia_test

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/aws/aws-sdk-go-v2/aws"
	service "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap/zaptest"
)

// publicCaller is one kind of caller a "*" principal covers, which includes
// unsigned requests and signed requests from non-owners. Both are asserted.
type publicCaller struct {
	client *testutil.S3Tester
	// missingBucket is what this caller sees for a bucket that does not exist;
	// an anonymous one must not learn that.
	missingBucket *s3errs.Error
}

// forEachPublicCaller runs fn for both kinds of caller. The tester must have
// been created with the "other" key pair registered.
func forEachPublicCaller(t *testing.T, s3Tester *testutil.S3Tester, fn func(*testing.T, publicCaller)) {
	t.Helper()
	for _, c := range []struct {
		name   string
		caller publicCaller
	}{
		{"anonymous", publicCaller{s3Tester.Anonymous(), &s3errs.ErrAccessDenied}},
		{"other user", publicCaller{s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey), &s3errs.ErrNoSuchBucket}},
	} {
		t.Run(c.name, func(t *testing.T) { fn(t, c.caller) })
	}
}

// publicReadPolicy makes every object in the bucket readable by anyone.
func publicReadPolicy(bucket string) string {
	return fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "PublicRead",
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::%s/*"
    }
  ]
}`, bucket)
}

// readAndListPolicy grants every action s3d can hand to anonymous callers.
func readAndListPolicy(bucket string) string {
	return fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": ["s3:GetObject", "s3:GetObjectVersion"],
      "Resource": "arn:aws:s3:::%s/*"
    },
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": ["s3:ListBucket", "s3:ListBucketVersions"],
      "Resource": "arn:aws:s3:::%s"
    }
  ]
}`, bucket, bucket)
}

// rawRequest sends an anonymous request without the AWS SDK, so it carries no
// X-Amz-Content-Sha256 header, and returns the response body and headers.
func rawRequest(t *testing.T, server *httptest.Server, method, path, body string) ([]byte, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	} else if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s: expected status %d, got %d: %s", method, path, http.StatusOK, resp.StatusCode, data)
	}
	return data, resp.Header
}

func TestBucketPolicyPublicRead(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)
	contents := []byte("value")

	s3Tester := testutil.NewTester(t)
	anon := s3Tester.Anonymous()

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObject(t.Context(), bucket, object, bytes.NewReader(contents), nil); err != nil {
		t.Fatal(err)
	}

	// a bucket with no policy has none to get
	_, err := s3Tester.GetBucketPolicy(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucketPolicy, err)

	// and is not public
	if public, err := s3Tester.GetBucketPolicyStatus(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if public {
		t.Fatal("expected bucket without a policy to not be public")
	}

	// so an anonymous read is denied
	_, err = anon.GetObjectVersion(t.Context(), bucket, object, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// make the bucket public
	policy := publicReadPolicy(bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	// the document must round-trip byte-for-byte
	if got, err := s3Tester.GetBucketPolicy(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if got != policy {
		t.Fatalf("expected policy %q, got %q", policy, got)
	}

	if public, err := s3Tester.GetBucketPolicyStatus(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if !public {
		t.Fatal("expected bucket to be public")
	}

	// the anonymous read now succeeds
	if body, err := anon.GetObjectVersion(t.Context(), bucket, object, nil); err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(body, contents) {
		t.Fatalf("expected %q, got %q", contents, body)
	}

	// removing the policy revokes the access again
	if err := s3Tester.DeleteBucketPolicy(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.GetBucketPolicy(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucketPolicy, err)

	_, err = anon.GetObjectVersion(t.Context(), bucket, object, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// TestBucketPolicyPublicReadScope checks that a public-read policy opens up
// exactly what it describes and nothing more.
func TestBucketPolicyPublicReadScope(t *testing.T) {
	const (
		bucket  = "bucket"
		private = "private-bucket"
		object  = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))

	for _, b := range []string{bucket, private} {
		if err := s3Tester.CreateBucket(t.Context(), b); err != nil {
			t.Fatal(err)
		} else if _, err := s3Tester.PutObject(t.Context(), b, object, bytes.NewReader([]byte("value")), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, publicReadPolicy(bucket)); err != nil {
		t.Fatal(err)
	}

	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		// a HEAD response carries no body, so only its status is checkable.
		// s3:ListBucket also authorizes HeadBucket, and is not granted here.
		testutil.AssertS3StatusCode(t, s3errs.ErrAccessDenied, c.client.HeadBucket(t.Context(), bucket))

		tests := []struct {
			name string
			do   func() error
			err  *s3errs.Error
		}{
			{
				name: "read the public object",
				do: func() error {
					_, err := c.client.GetObjectVersion(t.Context(), bucket, object, nil)
					return err
				},
			},
			{
				name: "head the public object",
				do: func() error {
					_, err := c.client.HeadObject(t.Context(), bucket, object, nil)
					return err
				},
			},
			{
				name: "a missing key is hidden, not reported as missing",
				do: func() error {
					_, err := c.client.GetObjectVersion(t.Context(), bucket, "missing", nil)
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				// s3:GetObject does not cover addressing a specific version
				name: "read a specific version",
				do: func() error {
					_, err := c.client.GetObjectVersion(t.Context(), bucket, object, aws.String("null"))
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				// the policy grants no s3:ListBucket
				name: "list the bucket",
				do: func() error {
					_, err := c.client.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				// nor s3:ListBucketVersions
				name: "list the bucket's versions",
				do: func() error {
					_, err := c.client.ListObjectVersionsPage(t.Context(), bucket, nil)
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				name: "write an object",
				do: func() error {
					_, err := c.client.PutObject(t.Context(), bucket, "other", bytes.NewReader([]byte("nope")), nil)
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				name: "delete the object",
				do:   func() error { return c.client.DeleteObject(t.Context(), bucket, object) },
				err:  &s3errs.ErrAccessDenied,
			},
			{
				name: "read the policy",
				do: func() error {
					_, err := c.client.GetBucketPolicy(t.Context(), bucket)
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				name: "the policy covers only its own bucket",
				do: func() error {
					_, err := c.client.GetObjectVersion(t.Context(), private, object, nil)
					return err
				},
				err: &s3errs.ErrAccessDenied,
			},
			{
				// an anonymous caller must not learn whether a bucket it may not
				// touch exists; a signed one already gets NoSuchBucket from the
				// ordinary ownership check
				name: "a bucket that does not exist",
				do: func() error {
					_, err := c.client.GetObjectVersion(t.Context(), "nonexistent", object, nil)
					return err
				},
				err: c.missingBucket,
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				err := test.do()
				if test.err == nil {
					if err != nil {
						t.Fatalf("expected success, got %v", err)
					}
					return
				}
				testutil.AssertS3Error(t, *test.err, err)
			})
		}
	})
}

// TestBucketPolicyOwnership checks that only the owner can read or change the
// policy.
func TestBucketPolicyOwnership(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	policy := publicReadPolicy(bucket)
	err := other.PutBucketPolicy(t.Context(), bucket, policy)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	// a publicly readable bucket does not have a publicly readable configuration
	_, err = other.GetBucketPolicy(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	err = other.DeleteBucketPolicy(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the owner's policy survived
	if got, err := s3Tester.GetBucketPolicy(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if got != policy {
		t.Fatalf("expected policy %q, got %q", policy, got)
	}

	// nor does a public bucket show up in anyone else's bucket list
	if buckets, err := other.ListBuckets(t.Context()); err != nil {
		t.Fatal(err)
	} else if len(buckets) != 0 {
		t.Fatalf("expected no buckets for the other user, got %v", buckets)
	}
}

// TestBucketPolicyRejected checks that a malformed policy is refused and leaves
// no trace.
func TestBucketPolicyRejected(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		policy string
		err    s3errs.Error
	}{
		{
			name:   "malformed",
			policy: `not a policy`,
			err:    s3errs.ErrMalformedPolicy,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := s3Tester.PutBucketPolicy(t.Context(), bucket, test.policy)
			testutil.AssertS3Error(t, test.err, err)

			// a rejected policy must leave no trace
			_, err = s3Tester.GetBucketPolicy(t.Context(), bucket)
			testutil.AssertS3Error(t, s3errs.ErrNoSuchBucketPolicy, err)
		})
	}
}

// TestBucketPolicyPublicListAndVersions checks the list and version grants.
func TestBucketPolicyPublicListAndVersions(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t)
	anon := s3Tester.Anonymous()

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}

	// two versions, so a versioned read has an older one to address
	oldVersion, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("old"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("new")); err != nil {
		t.Fatal(err)
	}

	// none of it is reachable before the policy exists
	_, err = anon.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, readAndListPolicy(bucket)); err != nil {
		t.Fatal(err)
	}

	// ListObjects v1 and v2
	// s3:ListBucket also authorizes HeadBucket
	if err := anon.HeadBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	v1, err := anon.ListObjects(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
	if err != nil {
		t.Fatal(err)
	} else if len(v1.Contents) != 1 || aws.ToString(v1.Contents[0].Key) != object {
		t.Fatalf("unexpected v1 listing: %v", v1.Contents)
	}

	v2, err := anon.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
	if err != nil {
		t.Fatal(err)
	} else if len(v2.Contents) != 1 || aws.ToString(v2.Contents[0].Key) != object {
		t.Fatalf("unexpected v2 listing: %v", v2.Contents)
	}

	// ListObjectVersions
	versions, err := anon.ListObjectVersionsPage(t.Context(), bucket, nil)
	if err != nil {
		t.Fatal(err)
	} else if len(versions.Versions) != 2 {
		t.Fatalf("expected 2 versions, got %d", len(versions.Versions))
	}

	// the current version, and an older one by ID
	if body, err := anon.GetObjectVersion(t.Context(), bucket, object, nil); err != nil {
		t.Fatal(err)
	} else if string(body) != "new" {
		t.Fatalf("expected %q, got %q", "new", body)
	}
	if body, err := anon.GetObjectVersion(t.Context(), bucket, object, aws.String(oldVersion)); err != nil {
		t.Fatal(err)
	} else if string(body) != "old" {
		t.Fatalf("expected %q, got %q", "old", body)
	}

	// writes are still denied
	_, err = anon.PutObject(t.Context(), bucket, "other", bytes.NewReader([]byte("nope")), nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// TestBucketPolicyGrantsAreIndependent checks that allowing listing does not
// also allow reading, or vice versa.
func TestBucketPolicyGrantsAreIndependent(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	// each policy grants exactly one action; every other action must stay denied
	grants := []struct{ action, resource string }{
		{"s3:GetObject", bucket + "/*"},
		{"s3:GetObjectVersion", bucket + "/*"},
		{"s3:ListBucket", bucket},
		{"s3:ListBucketVersions", bucket},
	}

	for _, grant := range grants {
		t.Run(grant.action, func(t *testing.T) {
			s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
			if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
				t.Fatal(err)
			} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
				t.Fatal(err)
			}
			version, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("value"))
			if err != nil {
				t.Fatal(err)
			}
			if err := s3Tester.PutBucketPolicy(t.Context(), bucket, statementPolicy(grant.resource, grant.action)); err != nil {
				t.Fatal(err)
			}

			forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
				// what each action does when the policy allows it
				attempts := []struct {
					action string
					do     func() error
				}{
					{"s3:GetObject", func() error {
						_, err := c.client.GetObjectVersion(t.Context(), bucket, object, nil)
						return err
					}},
					{"s3:GetObjectVersion", func() error {
						_, err := c.client.GetObjectVersion(t.Context(), bucket, object, aws.String(version))
						return err
					}},
					{"s3:ListBucket", func() error {
						_, err := c.client.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
						return err
					}},
					{"s3:ListBucketVersions", func() error {
						_, err := c.client.ListObjectVersionsPage(t.Context(), bucket, nil)
						return err
					}},
				}

				for _, attempt := range attempts {
					t.Run(attempt.action, func(t *testing.T) {
						err := attempt.do()
						if attempt.action == grant.action {
							if err != nil {
								t.Fatalf("expected the granted action to succeed, got %v", err)
							}
							return
						}
						testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
					})
				}
			})
		})
	}
}

// statementPolicy grants actions on resource to everyone.
func statementPolicy(resource string, actions ...string) string {
	return fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",
		"Action":["%s"],"Resource":"arn:aws:s3:::%s"}]}`, strings.Join(actions, `","`), resource)
}

// TestBucketPolicyListingReportsBucketOwner checks that a listing attributes
// objects to the bucket's owner rather than to whoever asked for the listing.
func TestBucketPolicyListingReportsBucketOwner(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObject(t.Context(), bucket, object, bytes.NewReader([]byte("value")), nil); err != nil {
		t.Fatal(err)
	}
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, readAndListPolicy(bucket)); err != nil {
		t.Fatal(err)
	}

	assertOwner := func(t *testing.T, owner *types.Owner) {
		t.Helper()
		if owner == nil {
			t.Fatal("expected an owner")
		} else if aws.ToString(owner.ID) != testutil.Owner {
			t.Fatalf("expected owner %q, got %q", testutil.Owner, aws.ToString(owner.ID))
		}
	}

	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		v1, err := c.client.ListObjects(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
		if err != nil {
			t.Fatal(err)
		} else if len(v1.Contents) != 1 {
			t.Fatalf("unexpected v1 listing: %v", v1.Contents)
		}
		assertOwner(t, v1.Contents[0].Owner)

		listed, err := c.client.ListObjectsV2(t.Context(), bucket, nil, nil, s3.ListObjectsPage{FetchOwner: aws.Bool(true)})
		if err != nil {
			t.Fatal(err)
		} else if len(listed.Contents) != 1 {
			t.Fatalf("unexpected listing: %v", listed.Contents)
		}
		assertOwner(t, listed.Contents[0].Owner)

		// the versions endpoint always asks for owner data
		versions, err := c.client.ListObjectVersionsPage(t.Context(), bucket, nil)
		if err != nil {
			t.Fatal(err)
		} else if len(versions.Versions) != 1 {
			t.Fatalf("expected 1 version, got %d", len(versions.Versions))
		}
		assertOwner(t, versions.Versions[0].Owner)
	})
}

// TestBucketPolicyCopySourceGrants checks that the copy paths authorize their
// source read per version, as a direct read does.
func TestBucketPolicyCopySourceGrants(t *testing.T) {
	const (
		public = "public-bucket"
		own    = "own-bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), public); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), public, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}
	oldVersion, err := s3Tester.PutObjectVersion(t.Context(), public, object, []byte("old"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3Tester.PutObjectVersion(t.Context(), public, object, []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := other.CreateBucket(t.Context(), own); err != nil {
		t.Fatal(err)
	}

	// s3:GetObject only: the current version may be copied, an older one may not
	if err := s3Tester.PutBucketPolicy(t.Context(), public, publicReadPolicy(public)); err != nil {
		t.Fatal(err)
	}
	if _, err := other.CopyObjectVersion(t.Context(), public, object, nil, own, "copy"); err != nil {
		t.Fatal(err)
	}
	_, err = other.CopyObjectVersion(t.Context(), public, object, aws.String(oldVersion), own, "copy-old")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// UploadPartCopy authorizes its source the same way
	upload, err := other.CreateMultipartUpload(t.Context(), own, "multipart", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = other.UploadPartCopy(t.Context(), public, object, own, "multipart", aws.ToString(upload.UploadId),
		testutil.UploadPartCopyOptions{PartNumber: 1, SourceVersionID: aws.String(oldVersion)})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// granting the version action unlocks both
	if err := s3Tester.PutBucketPolicy(t.Context(), public, readAndListPolicy(public)); err != nil {
		t.Fatal(err)
	}
	if _, err := other.CopyObjectVersion(t.Context(), public, object, aws.String(oldVersion), own, "copy-old"); err != nil {
		t.Fatal(err)
	}
}

// TestBucketPolicyMissingKeyVisibility checks that a missing key is reported as
// missing only to a caller allowed to list the bucket. Without s3:ListBucket,
// S3 returns AccessDenied so the caller cannot probe for keys.
func TestBucketPolicyMissingKeyVisibility(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// the owner may list, so it still sees a plain 404
	_, err := s3Tester.GetObjectVersion(t.Context(), bucket, "missing", nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchKey, err)

	// read but no list: existence is hidden
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, publicReadPolicy(bucket)); err != nil {
		t.Fatal(err)
	}
	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		_, err := c.client.GetObjectVersion(t.Context(), bucket, "missing", nil)
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	})

	// read and list: the key is reported missing
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, readAndListPolicy(bucket)); err != nil {
		t.Fatal(err)
	}
	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		_, err := c.client.GetObjectVersion(t.Context(), bucket, "missing", nil)
		testutil.AssertS3Error(t, s3errs.ErrNoSuchKey, err)
	})
}

// TestBucketPolicyDeleteMarkerHidden checks that a delete-marked key is
// indistinguishable from one that never existed for a caller that may not list
// the bucket. Otherwise the 404 and its delete-marker headers reveal that the
// key was once there.
func TestBucketPolicyDeleteMarkerHidden(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("value")); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.DeleteObject(t.Context(), bucket, object); err != nil {
		t.Fatal(err)
	}

	// read but no list: the delete marker looks exactly like an absent key
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, publicReadPolicy(bucket)); err != nil {
		t.Fatal(err)
	}
	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		_, err := c.client.GetObjectVersion(t.Context(), bucket, object, nil)
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

		_, err = c.client.GetObjectVersion(t.Context(), bucket, "never-existed", nil)
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

		// nor can a copy be used to tell them apart
		_, err = c.client.CopyObjectVersion(t.Context(), bucket, object, nil, bucket, "copy")
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	})

	// with s3:ListBucket the delete marker is reported as such
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, readAndListPolicy(bucket)); err != nil {
		t.Fatal(err)
	}
	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		_, err := c.client.GetObjectVersion(t.Context(), bucket, object, nil)
		testutil.AssertS3StatusCode(t, s3errs.ErrNoSuchKey, err)
	})
}

// TestBucketPolicyKeepsConfigurationPrivate checks that a public bucket's own
// configuration stays owner-only.
func TestBucketPolicyKeepsConfigurationPrivate(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketPolicy(t.Context(), bucket, readAndListPolicy(bucket)); err != nil {
		t.Fatal(err)
	}

	// the owner can still read it
	if _, err := s3Tester.BucketLocation(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	forEachPublicCaller(t, s3Tester, func(t *testing.T, c publicCaller) {
		// s3:ListBucket lets the caller head the bucket, but not read its
		// configuration
		if err := c.client.HeadBucket(t.Context(), bucket); err != nil {
			t.Fatal(err)
		}
		_, err := c.client.BucketLocation(t.Context(), bucket)
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

		_, err = c.client.GetBucketVersioning(t.Context(), bucket)
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	})
}

// TestBucketPolicyCopyHidesOnlySource checks that a copy from a bucket the
// caller may read but not list hides a missing source, but not a missing
// destination, which is the caller's own.
func TestBucketPolicyCopyHidesOnlySource(t *testing.T) {
	const (
		public = "public-bucket"
		own    = "own-bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), public); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.AddObject(public, object, []byte("value"), nil); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketPolicy(t.Context(), public, publicReadPolicy(public)); err != nil {
		t.Fatal(err)
	} else if err := other.CreateBucket(t.Context(), own); err != nil {
		t.Fatal(err)
	}

	// the source is missing, which the caller may not learn
	err := other.ConditionalCopyObject(t.Context(), public, "missing", own, object, testutil.Preconditions{}, testutil.Preconditions{})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the destination is missing, which the caller may learn
	err = other.ConditionalCopyObject(t.Context(), public, object, own, object, testutil.Preconditions{}, testutil.Preconditions{IfMatch: aws.String("*")})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchKey, err)
}

// TestBucketPolicyCopyAuthorizesSource checks that a copy into a bucket the
// caller owns still requires read access to the source.
func TestBucketPolicyCopyAuthorizesSource(t *testing.T) {
	const (
		private = "private-bucket"
		own     = "own-bucket"
		object  = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), private); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.AddObject(private, object, []byte("value"), nil); err != nil {
		t.Fatal(err)
	} else if err := other.CreateBucket(t.Context(), own); err != nil {
		t.Fatal(err)
	}

	_, err := other.CopyObjectVersion(t.Context(), private, object, nil, own, "copy")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	upload, err := other.CreateMultipartUpload(t.Context(), own, "multipart", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = other.UploadPartCopy(t.Context(), private, object, own, "multipart", aws.ToString(upload.UploadId),
		testutil.UploadPartCopyOptions{PartNumber: 1})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// TestBucketPolicyAnonymousWrites checks that a policy can let anonymous
// callers write under a prefix, and that the owner owns what they write.
func TestBucketPolicyAnonymousWrites(t *testing.T) {
	const bucket = "bucket"

	backend, _ := testutil.NewBackend(t)
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))
	anon := s3Tester.Anonymous()

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:ListBucket", "s3:ListMultipartUploadParts", "s3:AbortMultipartUpload"],
      "Resource": ["arn:aws:s3:::%s", "arn:aws:s3:::%s/public/*"]
    }
  ]
}`, bucket, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	// an ordinary upload
	if _, err := anon.PutObject(t.Context(), bucket, "public/ordinary", strings.NewReader("ordinary"), nil); err != nil {
		t.Fatal(err)
	}

	// a multipart upload
	upload, err := anon.CreateMultipartUpload(t.Context(), bucket, "public/multipart", nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID := aws.ToString(upload.UploadId)
	part, err := anon.UploadPart(t.Context(), bucket, "public/multipart", uploadID, 1, []byte("multipart"))
	if err != nil {
		t.Fatal(err)
	} else if _, err := anon.ListParts(t.Context(), bucket, "public/multipart", uploadID, nil, nil); err != nil {
		t.Fatal(err)
	} else if _, err := anon.CompleteMultipartUpload(t.Context(), bucket, "public/multipart", uploadID, []types.CompletedPart{{ETag: part.ETag, PartNumber: aws.Int32(1)}}); err != nil {
		t.Fatal(err)
	}

	// an aborted multipart upload
	upload, err = anon.CreateMultipartUpload(t.Context(), bucket, "public/aborted", nil)
	if err != nil {
		t.Fatal(err)
	} else if err := anon.AbortMultipartUpload(t.Context(), bucket, "public/aborted", aws.ToString(upload.UploadId)); err != nil {
		t.Fatal(err)
	}

	// nothing outside the prefix
	_, err = anon.PutObject(t.Context(), bucket, "private", strings.NewReader("private"), nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// uploads from a client that sends no payload hash
	server := httptest.NewServer(s3.New(backend, s3.WithLogger(zaptest.NewLogger(t))))
	t.Cleanup(server.Close)
	rawRequest(t, server, http.MethodPut, "/"+bucket+"/public/raw", "raw")

	path := "/" + bucket + "/public/raw-multipart"
	body, _ := rawRequest(t, server, http.MethodPost, path+"?uploads", "")
	var rawUpload s3.InitiateMultipartUploadResponse
	if err := xml.Unmarshal(body, &rawUpload); err != nil {
		t.Fatal(err)
	}
	_, headers := rawRequest(t, server, http.MethodPut, path+"?partNumber=1&uploadId="+rawUpload.UploadID, "raw multipart")
	complete, err := xml.Marshal(s3.CompleteMultipartUploadRequest{
		Parts: []s3.CompleteMultipartPart{{PartNumber: 1, ETag: headers.Get("ETag")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	rawRequest(t, server, http.MethodPost, path+"?uploadId="+rawUpload.UploadID, string(complete))

	// the owner owns every object, including those uploaded anonymously
	listing, err := s3Tester.ListObjects(t.Context(), bucket, nil, nil, s3.ListObjectsPage{})
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range listing.Contents {
		if object.Owner == nil || aws.ToString(object.Owner.ID) != testutil.Owner {
			t.Fatalf("expected owner %q, got %+v", testutil.Owner, object.Owner)
		}
	}
	for object, want := range map[string]string{"public/ordinary": "ordinary", "public/multipart": "multipart", "public/raw": "raw", "public/raw-multipart": "raw multipart"} {
		if got, err := s3Tester.GetObjectVersion(t.Context(), bucket, object, nil); err != nil {
			t.Fatal(err)
		} else if string(got) != want {
			t.Fatalf("%s: expected %q, got %q", object, want, got)
		}
	}
}

// TestBucketPolicyGetPart checks the actions a part read requires, which the
// state of the upload decides.
func TestBucketPolicyGetPart(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	allow := func(actions, resource string) string {
		return fmt.Sprintf(`{"Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::%s:root"}, "Action": [%s], "Resource": "arn:aws:s3:::%s/%s"}`, testutil.OtherOwner, actions, bucket, resource)
	}
	denySecret := fmt.Sprintf(`{"Effect": "Deny", "Principal": {"AWS": "arn:aws:iam::%s:root"}, "Action": "s3:GetObjectVersion", "Resource": "arn:aws:s3:::%s/*", "Condition": {"StringEquals": {"s3:ExistingObjectTag/secret": "yes"}}}`, testutil.OtherOwner, bucket)
	grant := func(statements ...string) {
		t.Helper()
		policy := fmt.Sprintf(`{"Version": "2012-10-17", "Statement": [%s]}`, strings.Join(statements, ", "))
		if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
			t.Fatal(err)
		}
	}

	startUpload := func() (string, []types.CompletedPart) {
		t.Helper()
		upload, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
		if err != nil {
			t.Fatal(err)
		}
		id := aws.ToString(upload.UploadId)
		part, err := s3Tester.UploadPart(t.Context(), bucket, object, id, 1, []byte(id))
		if err != nil {
			t.Fatal(err)
		}
		return id, []types.CompletedPart{{ETag: part.ETag, PartNumber: aws.Int32(1)}}
	}
	readPart := func(id, versionID string) {
		t.Helper()
		res, err := other.GetPart(t.Context(), bucket, object, id, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if body, err := io.ReadAll(res.Body); err != nil {
			t.Fatal(err)
		} else if string(body) != id {
			t.Fatal("unexpected", string(body))
		} else if aws.ToString(res.VersionId) != versionID {
			t.Fatal("unexpected", aws.ToString(res.VersionId))
		}
	}

	// an upload completed in an unversioned bucket needs the plain read
	nullID, parts := startUpload()
	if _, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, nullID, parts); err != nil {
		t.Fatal(err)
	}
	grant(allow(`"s3:GetObject"`, "*"))
	readPart(nullID, "")

	// an upload initiated in an unversioned bucket needs the plain read while
	// it is active, even after versioning is enabled
	enabledID, parts := startUpload()
	if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}
	grant(allow(`"s3:GetObject", "s3:GetIncompleteUpload"`, "*"))
	readPart(enabledID, "")
	version, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, enabledID, parts)
	if err != nil {
		t.Fatal(err)
	}

	upload, err := s3Tester.Client().CreateMultipartUpload(t.Context(), &service.CreateMultipartUploadInput{
		Bucket:  aws.String(bucket),
		Key:     aws.String(object),
		Tagging: aws.String("secret=yes"),
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := aws.ToString(upload.UploadId)
	part, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, []byte("part"))
	if err != nil {
		t.Fatal(err)
	}

	// an upload initiated in a versioned bucket needs the version read
	grant(allow(`"s3:GetObject", "s3:GetIncompleteUpload"`, "*"))
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// an active upload needs the incomplete upload read as well
	grant(allow(`"s3:GetObjectVersion"`, "*"))
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	grant(allow(`"s3:GetObjectVersion", "s3:GetIncompleteUpload"`, "*"))
	res, err := other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	if err != nil {
		t.Fatal(err)
	} else if res.MultipartUploadStatus != types.MultipartUploadStatusInProgress {
		t.Fatal("unexpected", res.MultipartUploadStatus)
	}
	res.Body.Close()

	// the upload's tags are the existing tags of an active read
	grant(allow(`"s3:GetObjectVersion", "s3:GetIncompleteUpload"`, "*"), denySecret)
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the upload's tags are the existing tags of the incomplete upload read
	denySecretIncomplete := fmt.Sprintf(`{"Effect": "Deny", "Principal": {"AWS": "arn:aws:iam::%s:root"}, "Action": "s3:GetIncompleteUpload", "Resource": "arn:aws:s3:::%s/*", "Condition": {"StringEquals": {"s3:ExistingObjectTag/secret": "yes"}}}`, testutil.OtherOwner, bucket)
	grant(allow(`"s3:GetObjectVersion", "s3:GetIncompleteUpload"`, "*"), denySecretIncomplete)
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a caller denied the read is denied before the range is resolved, and
	// before a part number that was never uploaded is reported
	grant(allow(`"s3:GetObjectVersion"`, "*"))
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, &s3.ObjectRangeRequest{Start: 100, End: 200})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 2, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a missing upload and an unsatisfiable range are reported to a caller
	// that may read the key and hidden from one that may not
	grant(allow(`"s3:GetObjectVersion", "s3:GetIncompleteUpload"`, "*"))
	_, err = other.GetPart(t.Context(), bucket, object, s3.NewUploadID().String(), 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, &s3.ObjectRangeRequest{Start: 100, End: 200})
	testutil.AssertS3Error(t, s3errs.ErrInvalidRange, err)
	grant(allow(`"s3:GetObjectVersion", "s3:GetIncompleteUpload"`, "elsewhere/*"))
	_, err = other.GetPart(t.Context(), bucket, object, s3.NewUploadID().String(), 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, &s3.ObjectRangeRequest{Start: 100, End: 200})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the completed version needs the version read alone
	completed, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []types.CompletedPart{{ETag: part.ETag, PartNumber: aws.Int32(1)}})
	if err != nil {
		t.Fatal(err)
	}
	versionPolicy := func(effect, versionID string) string {
		return fmt.Sprintf(`{"Effect": %q, "Principal": {"AWS": "arn:aws:iam::%s:root"}, "Action": "s3:GetObjectVersion", "Resource": "arn:aws:s3:::%s/*", "Condition": {"StringEquals": {"s3:VersionId": %q}}}`, effect, testutil.OtherOwner, bucket, versionID)
	}
	// a version that became noncurrent needs the version read, whatever the
	// bucket's versioning when its upload was initiated
	assertVersionRead := func(id, versionID string) {
		t.Helper()
		grant(allow(`"s3:GetObject"`, "*"))
		_, err := other.GetObjectVersion(t.Context(), bucket, object, aws.String(versionID))
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
		_, err = other.GetPart(t.Context(), bucket, object, id, 1, nil)
		testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

		grant(versionPolicy("Allow", versionID))
		readPart(id, versionID)
	}
	assertVersionRead(nullID, s3.Null)
	assertVersionRead(enabledID, aws.ToString(version.VersionId))

	grant(allow(`"s3:GetObjectVersion"`, "*"))
	res, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	if err != nil {
		t.Fatal(err)
	} else if res.MultipartUploadStatus != types.MultipartUploadStatusCompleted {
		t.Fatal("unexpected", res.MultipartUploadStatus)
	} else if aws.ToString(res.VersionId) != aws.ToString(completed.VersionId) {
		t.Fatal("unexpected", aws.ToString(res.VersionId))
	}
	res.Body.Close()
	grant(allow(`"s3:GetObject", "s3:GetIncompleteUpload"`, "*"))
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the version's tags are the existing tags of a completed read
	grant(allow(`"s3:GetObjectVersion"`, "*"), denySecret)
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the version the upload completed into is the one a condition on
	// s3:VersionId matches, since the request names no version
	grant(allow(`"s3:GetObjectVersion"`, "*"), versionPolicy("Deny", aws.ToString(completed.VersionId)))
	_, err = other.GetPart(t.Context(), bucket, object, uploadID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	grant(versionPolicy("Allow", aws.ToString(completed.VersionId)))
	input := &service.GetPartInput{
		Bucket:              aws.String(bucket),
		Key:                 aws.String(object),
		UploadId:            aws.String(uploadID),
		PartNumber:          aws.Int32(1),
		ExpectedBucketOwner: aws.String(testutil.OtherOwner),
	}
	_, err = other.Client().GetPart(t.Context(), input)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	input.ExpectedBucketOwner = aws.String(testutil.Owner)
	res, err = other.Client().GetPart(t.Context(), input)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	input.PartNumber = aws.Int32(2)
	_, err = other.Client().GetPart(t.Context(), input)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchPart, err)

	// a presigned URL carries the owner in its query
	presigner := service.NewPresignClient(other.Client())
	presign := func(owner string) int {
		t.Helper()
		input.PartNumber = aws.Int32(1)
		input.ExpectedBucketOwner = aws.String(owner)
		presigned, err := presigner.PresignGetPart(t.Context(), input)
		if err != nil {
			t.Fatal(err)
		} else if !strings.Contains(presigned.URL, "x-amz-expected-bucket-owner=") {
			t.Fatalf("expected the owner in %s", presigned.URL)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, presigned.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if status := presign(testutil.OtherOwner); status != http.StatusForbidden {
		t.Fatal("unexpected", status)
	} else if status := presign(testutil.Owner); status != http.StatusOK {
		t.Fatal("unexpected", status)
	}

	// the null version completed in a suspended bucket needs the version read
	suspended, parts := startUpload()
	if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusSuspended); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, suspended, parts); err != nil {
		t.Fatal(err)
	}
	assertVersionRead(suspended, s3.Null)
}

// TestBucketPolicyCrossUser checks a grant to another user scoped by a policy
// variable.
func TestBucketPolicyCrossUser(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObject(t.Context(), bucket, "private/key", strings.NewReader("private"), nil); err != nil {
		t.Fatal(err)
	}
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"AWS": "arn:aws:iam::%s:root"},
      "Action": ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::%s/${aws:userid}/*"
    }
  ]
}`, testutil.OtherOwner, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	// the other user may use their own prefix
	if _, err := other.PutObject(t.Context(), bucket, "other/key", strings.NewReader("value"), nil); err != nil {
		t.Fatal(err)
	} else if _, err := other.GetObjectVersion(t.Context(), bucket, "other/key", nil); err != nil {
		t.Fatal(err)
	}

	// but an anonymous caller may not
	_, err := s3Tester.Anonymous().GetObjectVersion(t.Context(), bucket, "other/key", nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a multi-delete request authorizes each key
	res, err := other.DeleteObjects(t.Context(), bucket, []types.ObjectIdentifier{{Key: aws.String("other/key")}, {Key: aws.String("private/key")}}, nil)
	if err != nil {
		t.Fatal(err)
	} else if len(res.Deleted) != 1 || len(res.Errors) != 1 || aws.ToString(res.Errors[0].Code) != s3errs.ErrAccessDenied.Code {
		t.Fatalf("expected one deletion and one AccessDenied, got %+v", res)
	}
}

// TestBucketPolicyDeny checks that a Deny overrides even the owner, who can
// still replace, read and delete the policy.
func TestBucketPolicyDeny(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObject(t.Context(), bucket, "secret/key", strings.NewReader("secret"), nil); err != nil {
		t.Fatal(err)
	}
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::%s/secret/*"
    }
  ]
}`, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	_, err := s3Tester.GetObjectVersion(t.Context(), bucket, "secret/key", nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// even a policy denying everything
	deny := `{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:*",
      "Resource": "*"
    }
  ]
}`
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, deny); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.GetBucketPolicy(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.DeleteBucketPolicy(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
}

// TestBucketPolicyConditions checks that conditions see the request's listing
// parameters, and that a key s3d cannot populate is missing.
func TestBucketPolicyConditions(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t)
	anon := s3Tester.Anonymous()

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObject(t.Context(), bucket, "public/key", strings.NewReader("value"), nil); err != nil {
		t.Fatal(err)
	}
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::%s",
      "Condition": {
        "StringLike": {"s3:prefix": "public/*"},
        "NumericLessThanEquals": {"s3:max-keys": 10}
      }
    },
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::%s/public/*",
      "Condition": {"StringEqualsIfExists": {"aws:SourceVpc": "vpc-1"}}
    }
  ]
}`, bucket, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	if _, err := anon.ListObjectsV2(t.Context(), bucket, aws.String("public/"), nil, s3.ListObjectsPage{MaxKeys: 10}); err != nil {
		t.Fatal(err)
	}

	// the prefix and the limit must both satisfy the conditions
	_, err := anon.ListObjectsV2(t.Context(), bucket, aws.String("private/"), nil, s3.ListObjectsPage{MaxKeys: 10})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = anon.ListObjectsV2(t.Context(), bucket, aws.String("public/"), nil, s3.ListObjectsPage{MaxKeys: 11})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a request has no VPC, so the IfExists condition holds
	if _, err := anon.GetObjectVersion(t.Context(), bucket, "public/key", nil); err != nil {
		t.Fatal(err)
	}
}

// TestBucketPolicyVersionConditions checks that s3:VersionId conditions apply
// to reads, tagging, copies and multi-delete requests of a version.
func TestBucketPolicyVersionConditions(t *testing.T) {
	const (
		bucket = "bucket"
		dest   = "dest"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.CreateBucket(t.Context(), dest); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}
	v1, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	v2, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	v3, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("three"))
	if err != nil {
		t.Fatal(err)
	}

	// deny access to the first version only, and let the other user tag the
	// second version only
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": ["s3:GetObjectVersion", "s3:DeleteObjectVersion", "s3:GetObjectVersionTagging", "s3:PutObjectVersionTagging", "s3:DeleteObjectVersionTagging"],
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"StringEquals": {"s3:VersionId": %q}}
    },
    {
      "Effect": "Allow",
      "Principal": %q,
      "Action": ["s3:GetObjectVersionTagging", "s3:PutObjectVersionTagging", "s3:DeleteObjectVersionTagging"],
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"StringEquals": {"s3:VersionId": %q}}
    }
  ]
}`, bucket, v1, testutil.OtherOwner, bucket, v2)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	_, err = s3Tester.GetObjectVersion(t.Context(), bucket, object, aws.String(v1))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	if _, err := s3Tester.GetObjectVersion(t.Context(), bucket, object, aws.String(v2)); err != nil {
		t.Fatal(err)
	}

	tags := []types.Tag{{Key: aws.String("project"), Value: aws.String("one")}}
	_, err = s3Tester.PutObjectTagging(t.Context(), bucket, object, aws.String(v1), tags)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = s3Tester.GetObjectTagging(t.Context(), bucket, object, aws.String(v1))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = s3Tester.DeleteObjectTagging(t.Context(), bucket, object, aws.String(v1))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	if _, err := s3Tester.PutObjectTagging(t.Context(), bucket, object, aws.String(v2), tags); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.GetObjectTagging(t.Context(), bucket, object, aws.String(v2)); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.DeleteObjectTagging(t.Context(), bucket, object, aws.String(v2)); err != nil {
		t.Fatal(err)
	}
	if _, err := other.PutObjectTagging(t.Context(), bucket, object, aws.String(v2), tags); err != nil {
		t.Fatal(err)
	} else if _, err := other.GetObjectTagging(t.Context(), bucket, object, aws.String(v2)); err != nil {
		t.Fatal(err)
	} else if err := other.DeleteObjectTagging(t.Context(), bucket, object, aws.String(v2)); err != nil {
		t.Fatal(err)
	}
	_, err = other.PutObjectTagging(t.Context(), bucket, object, aws.String(v3), tags)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = other.GetObjectTagging(t.Context(), bucket, object, aws.String(v3))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	_, err = s3Tester.CopyObjectVersion(t.Context(), bucket, object, aws.String(v1), dest, "copy")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	if _, err := s3Tester.CopyObjectVersion(t.Context(), bucket, object, aws.String(v2), dest, "copy"); err != nil {
		t.Fatal(err)
	}

	res, err := s3Tester.DeleteObjects(t.Context(), bucket, []types.ObjectIdentifier{{Key: aws.String(object), VersionId: aws.String(v1)}, {Key: aws.String(object), VersionId: aws.String(v2)}}, nil)
	if err != nil {
		t.Fatal(err)
	} else if len(res.Errors) != 1 || len(res.Deleted) != 1 || aws.ToString(res.Errors[0].VersionId) != v1 {
		t.Fatalf("expected only version %s to be denied, got %+v", v1, res)
	}
}

// TestBucketPolicyOwnerOnlyAPIs checks that, as in S3, a policy cannot grant
// the bucket policy APIs to another user.
func TestBucketPolicyOwnerOnlyAPIs(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	grant := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": %q,
      "Action": ["s3:GetBucketPolicy", "s3:PutBucketPolicy"],
      "Resource": "arn:aws:s3:::%s"
    }
  ]
}`, testutil.OtherOwner, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, grant); err != nil {
		t.Fatal(err)
	}

	// S3 answers a granted user other than the owner with 405
	_, err := other.GetBucketPolicy(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrMethodNotAllowed, err)
	err = other.PutBucketPolicy(t.Context(), bucket, publicReadPolicy(bucket))
	testutil.AssertS3Error(t, s3errs.ErrMethodNotAllowed, err)

	// and one without a grant with 403
	err = other.DeleteBucketPolicy(t.Context(), bucket)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	if got, err := s3Tester.GetBucketPolicy(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if got != grant {
		t.Fatalf("expected policy %q, got %q", grant, got)
	}
}

// TestBucketPolicyObjectLockConditions checks that retention conditions see
// the retention a PutObjectRetention body applies.
func TestBucketPolicyObjectLockConditions(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucketWithObjectLock(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if _, err := s3Tester.PutObject(t.Context(), bucket, "key", strings.NewReader("value"), nil); err != nil {
		t.Fatal(err)
	}
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": %q,
      "Action": "s3:PutObjectRetention",
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"NumericLessThanEquals": {"s3:object-lock-remaining-retention-days": 10}}
    },
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:PutObjectRetention",
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"NumericGreaterThan": {"s3:object-lock-remaining-retention-days": 30}}
    }
  ]
}`, testutil.OtherOwner, bucket, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	retention := func(days int) *types.ObjectLockRetention {
		return &types.ObjectLockRetention{Mode: types.ObjectLockRetentionModeCompliance, RetainUntilDate: aws.Time(time.Now().AddDate(0, 0, days))}
	}
	if err := other.PutObjectRetention(t.Context(), bucket, "key", nil, retention(5), false); err != nil {
		t.Fatal(err)
	}
	err := other.PutObjectRetention(t.Context(), bucket, "key", nil, retention(20), false)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = s3Tester.PutObjectRetention(t.Context(), bucket, "key", nil, retention(40), false)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// putTaggedObject stores data under object with the X-Amz-Tagging value tags.
func putTaggedObject(t *testing.T, s3Tester *testutil.S3Tester, bucket, object, tags string) *service.PutObjectOutput {
	t.Helper()
	resp, err := s3Tester.Client().PutObject(t.Context(), &service.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(object), Body: strings.NewReader("data"), Tagging: aws.String(tags)})
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// TestBucketPolicyObjectTagConditions checks that existing and request tags
// are supplied as condition keys to the tagging actions and GetObject.
func TestBucketPolicyObjectTagConditions(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	putTaggedObject(t, s3Tester, bucket, "key", "project=one")

	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": ["s3:GetObject", "s3:GetObjectTagging"],
      "Resource": "arn:aws:s3:::%[1]s/*",
      "Condition": {"StringEquals": {"s3:ExistingObjectTag/project": "one"}}
    },
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:PutObjectTagging",
      "Resource": "arn:aws:s3:::%[1]s/*",
      "Condition": {"StringEquals": {"s3:RequestObjectTag/project": "two"}, "ForAllValues:StringEquals": {"s3:RequestObjectTagKeys": ["project"]}}
    }
  ]
}`, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	// the existing tag allows the read, and the tag count
	resp, err := other.Client().GetObject(t.Context(), &service.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("key")})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if aws.ToInt32(resp.TagCount) != 1 {
		t.Fatalf("expected a tag count of 1, got %d", aws.ToInt32(resp.TagCount))
	}

	// only the requested tags the policy names may be stored
	_, err = other.PutObjectTagging(t.Context(), bucket, "key", nil, []types.Tag{{Key: aws.String("project"), Value: aws.String("bad")}})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	if _, err := other.PutObjectTagging(t.Context(), bucket, "key", nil, []types.Tag{{Key: aws.String("project"), Value: aws.String("two")}}); err != nil {
		t.Fatal(err)
	}

	// the new tags no longer satisfy the read
	_, err = other.Client().GetObject(t.Context(), &service.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("key")})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = other.DeleteObjectTagging(t.Context(), bucket, "key", nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = other.GetObjectTagging(t.Context(), bucket, "key", aws.String("null"))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a PutObject grant does not grant stamping tags on the new object
	policy = statementPolicy(bucket+"/*", "s3:PutObject")
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}
	_, err = other.Client().PutObject(t.Context(), &service.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("key"), Body: strings.NewReader("replacement"), Tagging: aws.String("project=two")})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// TestBucketPolicyTaggingActions checks that each tagging API is granted by
// its own action.
func TestBucketPolicyTaggingActions(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}
	version := putTaggedObject(t, s3Tester, bucket, "key", "project=one")
	setPolicy := func(resource string, actions ...string) {
		t.Helper()
		if err := s3Tester.PutBucketPolicy(t.Context(), bucket, statementPolicy(resource, actions...)); err != nil {
			t.Fatal(err)
		}
	}

	// GetObject alone does not disclose the tag count
	setPolicy(bucket+"/*", "s3:GetObject")
	resp, err := other.Client().GetObject(t.Context(), &service.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("key")})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.TagCount != nil {
		t.Fatalf("expected no tag count, got %d", *resp.TagCount)
	}

	// the version action grants reading an explicit version only
	setPolicy(bucket+"/*", "s3:GetObjectVersionTagging")
	tagging, err := other.GetObjectTagging(t.Context(), bucket, "key", version.VersionId)
	if err != nil {
		t.Fatal(err)
	} else if len(tagging.TagSet) != 1 {
		t.Fatalf("expected 1 tag, got %d", len(tagging.TagSet))
	}
	_, err = other.GetObjectTagging(t.Context(), bucket, "key", nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a copy that keeps the source's tag set needs s3:GetObjectTagging on the
	// source and s3:PutObjectTagging on the copy, but one that replaces it with
	// an empty tag set needs neither
	copyObject := func(directive types.TaggingDirective) error {
		_, err := other.Client().CopyObject(t.Context(), &service.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: aws.String(bucket + "/key"), TaggingDirective: directive})
		return err
	}
	setPolicy(bucket+"/*", "s3:GetObject", "s3:PutObject", "s3:GetObjectTagging")
	err = copyObject(types.TaggingDirectiveCopy)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	setPolicy(bucket+"/*", "s3:GetObject", "s3:PutObject", "s3:PutObjectTagging")
	err = copyObject(types.TaggingDirectiveCopy)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	if err := copyObject(types.TaggingDirectiveReplace); err != nil {
		t.Fatal(err)
	}
	setPolicy(bucket+"/*", "s3:GetObject", "s3:PutObject", "s3:GetObjectTagging", "s3:PutObjectTagging")
	if err := copyObject(types.TaggingDirectiveCopy); err != nil {
		t.Fatal(err)
	}

	// s3:PutBucketTagging grants deleting the tags as well
	setPolicy(bucket, "s3:GetBucketTagging", "s3:PutBucketTagging")
	if err := other.PutBucketTagging(t.Context(), bucket, []types.Tag{{Key: aws.String("owner"), Value: aws.String("other")}}); err != nil {
		t.Fatal(err)
	} else if _, err := other.GetBucketTagging(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := other.DeleteBucketTagging(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
}

// TestBucketPolicyExistingTagScope checks which requests S3 supplies existing
// tags to: not a missing object, not an object being overwritten, and not an
// action outside the reads and tagging actions.
func TestBucketPolicyExistingTagScope(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucketWithObjectLock(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	putTaggedObject(t, s3Tester, bucket, "key", "project=one")

	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Principal": "*", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::%[1]s"},
    {"Effect": "Allow", "Principal": "*", "Action": "s3:PutObject", "Resource": "arn:aws:s3:::%[1]s/*"},
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": ["s3:GetObject", "s3:GetObjectLegalHold", "s3:GetObjectTagging", "s3:PutObjectTagging"],
      "Resource": "arn:aws:s3:::%[1]s/*",
      "Condition": {"StringEquals": {"s3:ExistingObjectTag/project": "one"}}
    }
  ]
}`, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	if _, err := other.GetObjectTagging(t.Context(), bucket, "key", nil); err != nil {
		t.Fatal(err)
	} else if _, err := other.GetObjectVersion(t.Context(), bucket, "key", nil); err != nil {
		t.Fatal(err)
	}

	// a legal hold read sees the existing tags as missing
	_, err := other.GetObjectLegalHold(t.Context(), bucket, "key", nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a missing object has no tags to satisfy the condition, so the caller
	// is denied rather than told that it is missing
	_, err = other.GetObjectTagging(t.Context(), bucket, "missing", nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// the existing tags of an object being overwritten do not grant
	// permission to tag the new one
	_, err = other.Client().PutObject(t.Context(), &service.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("key"), Body: strings.NewReader("replacement"), Tagging: aws.String("project=one")})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	if _, err := other.PutObject(t.Context(), bucket, "key", strings.NewReader("replacement"), nil); err != nil {
		t.Fatal(err)
	}
}

// TestBucketPolicyExistingTagVariables checks that existing tags read through
// policy variables are supplied as condition keys are, in condition values and
// resources alike.
func TestBucketPolicyExistingTagVariables(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	for object, tags := range map[string]string{
		"public/match":    "folder=public",
		"private/nomatch": "folder=public",
		"principal":       "principal=Account",
		"anonymous":       "principal=Anonymous",
	} {
		putTaggedObject(t, s3Tester, bucket, object, tags)
	}

	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::%[1]s/${s3:ExistingObjectTag/folder}/*"},
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::%[1]s/*",
      "Condition": {"StringEquals": {"aws:PrincipalType": "${s3:ExistingObjectTag/principal}"}}
    }
  ]
}`, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	for object, allowed := range map[string]bool{"public/match": true, "private/nomatch": false, "principal": true, "anonymous": false} {
		_, err := other.GetObjectVersion(t.Context(), bucket, object, nil)
		if allowed && err != nil {
			t.Fatalf("expected %s to be readable, got %v", object, err)
		} else if !allowed {
			testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
		}
	}
}

// TestBucketPolicyUploadPartCopyExistingTags checks that UploadPartCopy checks
// the source read against the tags of the version it copies, as CopyObject
// does.
func TestBucketPolicyUploadPartCopyExistingTags(t *testing.T) {
	const bucket = "bucket"

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	putTaggedObject(t, s3Tester, bucket, "allowed", "project=one")
	putTaggedObject(t, s3Tester, bucket, "denied", "project=two")

	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": "*",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::%[1]s/*",
      "Condition": {"StringEquals": {"s3:ExistingObjectTag/project": "one"}}
    },
    {"Effect": "Allow", "Principal": "*", "Action": "s3:PutObject", "Resource": "arn:aws:s3:::%[1]s/*"}
  ]
}`, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	upload, err := other.CreateMultipartUpload(t.Context(), bucket, "destination", nil)
	if err != nil {
		t.Fatal(err)
	}
	opts := testutil.UploadPartCopyOptions{PartNumber: 1}
	if _, err := other.UploadPartCopy(t.Context(), bucket, "allowed", bucket, "destination", *upload.UploadId, opts); err != nil {
		t.Fatal(err)
	}
	_, err = other.UploadPartCopy(t.Context(), bucket, "denied", bucket, "destination", *upload.UploadId, opts)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// TestBucketPolicyGetObjectAttributesExistingTags checks that both actions a
// GetObjectAttributes request requires are checked against the existing tags
// of the version it reports, whichever of them a statement conditions on them.
func TestBucketPolicyGetObjectAttributesExistingTags(t *testing.T) {
	const (
		bucket     = "bucket"
		reads      = `["s3:GetObject", "s3:GetObjectVersion"]`
		attributes = `["s3:GetObjectAttributes", "s3:GetObjectVersionAttributes"]`
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}
	allowed := putTaggedObject(t, s3Tester, bucket, "allowed", "project=one").VersionId
	denied := putTaggedObject(t, s3Tester, bucket, "denied", "project=two").VersionId

	// statement applies effect to actions on every object, or only on those
	// tagged project=value when value is set
	statement := func(effect, actions, value string) string {
		var condition string
		if value != "" {
			condition = fmt.Sprintf(`, "Condition": {"StringEquals": {"s3:ExistingObjectTag/project": %q}}`, value)
		}
		return fmt.Sprintf(`{"Effect": %q, "Principal": "*", "Action": %s, "Resource": "arn:aws:s3:::%s/*"%s}`, effect, actions, bucket, condition)
	}

	// assertAttributes reads the attributes of object, both as the current
	// version and addressed by ID
	assertAttributes := func(object string, version *string, allow bool) {
		t.Helper()
		for _, addressed := range []*string{nil, version} {
			_, err := other.Client().GetObjectAttributes(t.Context(), &service.GetObjectAttributesInput{
				Bucket:           aws.String(bucket),
				Key:              aws.String(object),
				VersionId:        addressed,
				ObjectAttributes: []types.ObjectAttributes{types.ObjectAttributesEtag},
			})
			if allow && err != nil {
				t.Fatal(err)
			} else if !allow {
				testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
			}
		}
	}

	// every policy allows the attributes of the object tagged project=one and
	// not those of the object tagged project=two, whichever of the two actions
	// the condition sits on and whether it grants or refuses
	policies := []string{
		fmt.Sprintf(`[%s, %s]`, statement("Allow", reads, "one"), statement("Allow", attributes, "")),
		fmt.Sprintf(`[%s, %s]`, statement("Allow", reads, ""), statement("Allow", attributes, "one")),
		fmt.Sprintf(`[%s, %s, %s]`, statement("Allow", reads, ""), statement("Allow", attributes, ""), statement("Deny", reads, "two")),
		fmt.Sprintf(`[%s, %s, %s]`, statement("Allow", reads, ""), statement("Allow", attributes, ""), statement("Deny", attributes, "two")),
	}
	for _, statements := range policies {
		policy := fmt.Sprintf(`{"Version": "2012-10-17", "Statement": %s}`, statements)
		if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
			t.Fatal(err)
		}
		assertAttributes("allowed", allowed, true)
		assertAttributes("denied", denied, false)
	}
}

// TestBucketPolicyWriteTagConditions checks that s3:PutObject sees the tags a
// write applies, both to grant and to deny it.
func TestBucketPolicyWriteTagConditions(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	putTaggedObject(t, s3Tester, bucket, "public", "classification=public")
	putTaggedObject(t, s3Tester, bucket, "secret", "classification=secret")
	// s3:GetObjectTagging lets the COPY directive copy the source's tag set
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": %q,
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"StringEquals": {"s3:RequestObjectTag/classification": "public"}}
    },
    {
      "Effect": "Allow",
      "Principal": %q,
      "Action": ["s3:GetObject", "s3:GetObjectTagging", "s3:PutObjectTagging"],
      "Resource": "arn:aws:s3:::%s/*"
    },
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"StringEquals": {"s3:RequestObjectTag/classification": "secret"}}
    }
  ]
}`, testutil.OtherOwner, bucket, testutil.OtherOwner, bucket, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	put := func(tester *testutil.S3Tester, tags string) error {
		_, err := tester.Client().PutObject(t.Context(), &service.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(object), Body: strings.NewReader("data"), Tagging: aws.String(tags)})
		return err
	}
	if err := put(other, "classification=public"); err != nil {
		t.Fatal(err)
	}
	err := put(other, "project=one")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = put(other, "classification=secret")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = put(s3Tester, "classification=secret")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	createUpload := func(tester *testutil.S3Tester, tags string) error {
		_, err := tester.Client().CreateMultipartUpload(t.Context(), &service.CreateMultipartUploadInput{Bucket: aws.String(bucket), Key: aws.String(object), Tagging: aws.String(tags)})
		return err
	}
	if err := createUpload(other, "classification=public"); err != nil {
		t.Fatal(err)
	}
	err = createUpload(s3Tester, "classification=secret")
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)

	// a copy is checked with the tags it applies, its source's unless it
	// replaces them
	copyObject := func(tester *testutil.S3Tester, source string, directive types.TaggingDirective, tags *string) error {
		_, err := tester.Client().CopyObject(t.Context(), &service.CopyObjectInput{Bucket: aws.String(bucket), Key: aws.String("copy"), CopySource: aws.String(bucket + "/" + source), TaggingDirective: directive, Tagging: tags})
		return err
	}
	if err := copyObject(other, "public", types.TaggingDirectiveCopy, nil); err != nil {
		t.Fatal(err)
	} else if err := copyObject(other, "secret", types.TaggingDirectiveReplace, aws.String("classification=public")); err != nil {
		t.Fatal(err)
	}
	err = copyObject(other, "secret", types.TaggingDirectiveCopy, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = copyObject(s3Tester, "secret", types.TaggingDirectiveCopy, nil)
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	err = copyObject(s3Tester, "public", types.TaggingDirectiveReplace, aws.String("classification=secret"))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}

// TestBucketPolicyTaggingConditions checks that tag conditions see the tags a
// PutObjectTagging body applies.
func TestBucketPolicyTaggingConditions(t *testing.T) {
	const (
		bucket = "bucket"
		object = "key"
	)

	s3Tester := testutil.NewTester(t, testutil.WithKeyPair(testutil.OtherOwner, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey))
	other := s3Tester.ChangeAccessKey(t, testutil.OtherAccessKeyID, testutil.OtherSecretAccessKey)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	} else if err := s3Tester.PutBucketVersioning(t.Context(), bucket, types.BucketVersioningStatusEnabled); err != nil {
		t.Fatal(err)
	}
	version, err := s3Tester.PutObjectVersion(t.Context(), bucket, object, []byte("value"))
	if err != nil {
		t.Fatal(err)
	}
	policy := fmt.Sprintf(`{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": %q,
      "Action": "s3:PutObjectTagging",
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"ForAllValues:StringEquals": {"s3:RequestObjectTagKeys": ["classification"]}}
    },
    {
      "Effect": "Deny",
      "Principal": "*",
      "Action": ["s3:PutObjectTagging", "s3:PutObjectVersionTagging"],
      "Resource": "arn:aws:s3:::%s/*",
      "Condition": {"StringEquals": {"s3:RequestObjectTag/classification": "secret"}}
    }
  ]
}`, testutil.OtherOwner, bucket, bucket)
	if err := s3Tester.PutBucketPolicy(t.Context(), bucket, policy); err != nil {
		t.Fatal(err)
	}

	classification := func(value string) []types.Tag {
		return []types.Tag{{Key: aws.String("classification"), Value: aws.String(value)}}
	}
	if _, err := other.PutObjectTagging(t.Context(), bucket, object, nil, classification("public")); err != nil {
		t.Fatal(err)
	}
	_, err = other.PutObjectTagging(t.Context(), bucket, object, nil, []types.Tag{{Key: aws.String("project"), Value: aws.String("one")}})
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = other.PutObjectTagging(t.Context(), bucket, object, nil, classification("secret"))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = s3Tester.PutObjectTagging(t.Context(), bucket, object, nil, classification("secret"))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
	_, err = s3Tester.PutObjectTagging(t.Context(), bucket, object, aws.String(version), classification("secret"))
	testutil.AssertS3Error(t, s3errs.ErrAccessDenied, err)
}
