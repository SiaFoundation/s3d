package testutil

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia"
	"github.com/SiaFoundation/s3d/sia/persist/sqlite"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	service "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
)

const (
	// AccessKeyID is the access key configured for S3Tester
	AccessKeyID = "AKIA7GQ3XN52WQLYDHZP"

	// SecretAccessKey is the secret key configured for S3Tester
	SecretAccessKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"

	// Owner is the default owner name for objects created by S3Tester
	Owner = "s3tester"

	// OtherOwner is the name of a second user, for use with WithKeyPair.
	OtherOwner = "other"

	// OtherAccessKeyID is the access key of OtherOwner.
	OtherAccessKeyID = "foo"

	// OtherSecretAccessKey is the secret key of OtherOwner.
	OtherSecretAccessKey = "bar"
)

// S3Tester wraps an AWS S3 client configured to talk to an S3 backend.
type S3Tester struct {
	cfg     aws.Config
	backend s3.Backend
	client  *service.Client
}

// Preconditions are the conditional headers a request can carry; a nil field is
// an absent header. Writes only carry the ETag conditions.
type Preconditions struct {
	IfMatch           *string
	IfNoneMatch       *string
	IfModifiedSince   *time.Time
	IfUnmodifiedSince *time.Time
}

// DeleteConditions are the conditional headers a delete can carry; a nil field
// is an absent header.
type DeleteConditions struct {
	IfMatch                 *string
	IfMatchSize             *int64
	IfMatchLastModifiedTime *time.Time
}

// ChangeAccessKey creates a copy of the tester that uses the provided keypair
// to access the S3 API.
func (t *S3Tester) ChangeAccessKey(tb testing.TB, accessKeyID, secretKey string) *S3Tester {
	return t.withCredentials(aws.NewCredentialsCache(&credentials.StaticCredentialsProvider{
		Value: aws.Credentials{
			AccessKeyID:     accessKeyID,
			SecretAccessKey: secretKey,
		},
	}))
}

// withCredentials returns a copy of the tester whose client signs with creds.
func (t *S3Tester) withCredentials(creds aws.CredentialsProvider) *S3Tester {
	c := *t
	c.client = service.NewFromConfig(t.cfg, func(o *service.Options) {
		*o = t.client.Options()
		o.Credentials = creds
	})
	return &c
}

// Client returns the tester's S3 client.
func (t *S3Tester) Client() *service.Client {
	return t.client
}

// Anonymous returns a copy of the tester whose client sends unsigned requests,
// so the server handles every call through it as anonymous.
func (t *S3Tester) Anonymous() *S3Tester {
	return t.withCredentials(aws.AnonymousCredentials{})
}

// PutBucketPolicy sets the policy of a bucket.
func (t *S3Tester) PutBucketPolicy(ctx context.Context, bucket, policy string) error {
	_, err := t.client.PutBucketPolicy(ctx, &service.PutBucketPolicyInput{
		Bucket: aws.String(bucket),
		Policy: aws.String(policy),
	})
	return err
}

// GetBucketPolicy returns the policy document of a bucket.
func (t *S3Tester) GetBucketPolicy(ctx context.Context, bucket string) (string, error) {
	resp, err := t.client.GetBucketPolicy(ctx, &service.GetBucketPolicyInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(resp.Policy), nil
}

// DeleteBucketPolicy removes the policy of a bucket.
func (t *S3Tester) DeleteBucketPolicy(ctx context.Context, bucket string) error {
	_, err := t.client.DeleteBucketPolicy(ctx, &service.DeleteBucketPolicyInput{
		Bucket: aws.String(bucket),
	})
	return err
}

// GetBucketPolicyStatus reports whether a bucket's policy makes it public.
func (t *S3Tester) GetBucketPolicyStatus(ctx context.Context, bucket string) (bool, error) {
	resp, err := t.client.GetBucketPolicyStatus(ctx, &service.GetBucketPolicyStatusInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		return false, err
	}
	return aws.ToBool(resp.PolicyStatus.IsPublic), nil
}

// AddObject adds an object to the S3 backend.
func (t *S3Tester) AddObject(bucket, object string, data []byte, metadata map[string]string) error {
	info, err := t.backend.BucketAccessInfo(context.Background(), bucket)
	if err != nil {
		return err
	}
	_, err = t.backend.PutObject(context.Background(), info.ID, object, bytes.NewReader(data), s3.PutObjectOptions{
		ContentLength: int64(len(data)),
		Meta:          metadata,
	})
	return err
}

// BucketLocation gets the location of an S3 bucket.
func (t *S3Tester) BucketLocation(ctx context.Context, bucket string) (string, error) {
	resp, err := t.client.GetBucketLocation(ctx, &service.GetBucketLocationInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		return "", err
	}
	return string(resp.LocationConstraint), nil
}

// copySource builds the x-amz-copy-source value, optionally pinned to a version.
func copySource(bucket, object string, versionID *string) *string {
	source := fmt.Sprintf("%s/%s", bucket, url.PathEscape(object))
	if versionID != nil {
		source += "?versionId=" + url.QueryEscape(*versionID)
	}
	return aws.String(source)
}

// CopyObject is a convenience wrapper around the AWS SDK's CopyObject API.
func (t *S3Tester) CopyObject(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, dir types.MetadataDirective, meta map[string]string) ([]byte, error) {
	resp, err := t.client.CopyObject(ctx, &service.CopyObjectInput{
		CopySource:        copySource(srcBucket, srcObject, nil),
		Bucket:            aws.String(dstBucket),
		Key:               aws.String(dstObject),
		MetadataDirective: dir,
		Metadata:          meta,
	})
	if err != nil {
		return nil, err
	}
	hash := s3.ParseETag(*resp.CopyObjectResult.ETag)
	return hash[:], nil
}

// ConditionalCopyObject copies an object, applying src to the source and dst to
// the object the copy replaces.
func (t *S3Tester) ConditionalCopyObject(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string, src, dst Preconditions) error {
	_, err := t.client.CopyObject(ctx, &service.CopyObjectInput{
		CopySource:                  copySource(srcBucket, srcObject, nil),
		Bucket:                      aws.String(dstBucket),
		Key:                         aws.String(dstObject),
		CopySourceIfMatch:           src.IfMatch,
		CopySourceIfNoneMatch:       src.IfNoneMatch,
		CopySourceIfModifiedSince:   src.IfModifiedSince,
		CopySourceIfUnmodifiedSince: src.IfUnmodifiedSince,
		IfMatch:                     dst.IfMatch,
		IfNoneMatch:                 dst.IfNoneMatch,
	})
	return err
}

// CreateBucket creates a new S3 bucket.
func (t *S3Tester) CreateBucket(ctx context.Context, bucket string) error {
	_, err := t.client.CreateBucket(ctx, &service.CreateBucketInput{
		Bucket:                    aws.String(bucket),
		CreateBucketConfiguration: &types.CreateBucketConfiguration{},
	})
	return err
}

// CreateBucketWithObjectLock creates a new S3 bucket with object lock enabled.
func (t *S3Tester) CreateBucketWithObjectLock(ctx context.Context, bucket string) error {
	_, err := t.client.CreateBucket(ctx, &service.CreateBucketInput{
		Bucket:                     aws.String(bucket),
		CreateBucketConfiguration:  &types.CreateBucketConfiguration{},
		ObjectLockEnabledForBucket: aws.Bool(true),
	})
	return err
}

// DeleteBucket deletes an S3 bucket.
func (t *S3Tester) DeleteBucket(ctx context.Context, bucket string) error {
	_, err := t.client.DeleteBucket(ctx, &service.DeleteBucketInput{
		Bucket: aws.String(bucket),
	})
	return err
}

// DeleteObject deletes an S3 object.
func (t *S3Tester) DeleteObject(ctx context.Context, bucket, object string) error {
	_, err := t.client.DeleteObject(ctx, &service.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
	})
	return err
}

// ConditionalDeleteObject deletes the version addressed by versionID (the
// current version when nil), applying c to it.
func (t *S3Tester) ConditionalDeleteObject(ctx context.Context, bucket, object string, versionID *string, c DeleteConditions) (*service.DeleteObjectOutput, error) {
	return t.client.DeleteObject(ctx, &service.DeleteObjectInput{
		Bucket:                  aws.String(bucket),
		Key:                     aws.String(object),
		VersionId:               versionID,
		IfMatch:                 c.IfMatch,
		IfMatchSize:             c.IfMatchSize,
		IfMatchLastModifiedTime: c.IfMatchLastModifiedTime,
	})
}

// DeleteObjects deletes multiple S3 objects at once. If quiet is set to true,
// the response will only contain errors.
func (t *S3Tester) DeleteObjects(ctx context.Context, bucket string, objects []types.ObjectIdentifier, quiet *bool) (*service.DeleteObjectsOutput, error) {
	resp, err := t.client.DeleteObjects(ctx, &service.DeleteObjectsInput{
		Bucket: aws.String(bucket),
		Delete: &types.Delete{
			Objects: objects,
			Quiet:   quiet,
		},
	})
	return resp, err
}

// GetObject is a convenience wrapper around the AWS SDK's GetObject API.
func (t *S3Tester) GetObject(ctx context.Context, bucket, object string, rnge *s3.ObjectRangeRequest) (*s3.Object, error) {
	resp, err := t.client.GetObject(ctx, &service.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
		Range:  rangeHeader(rnge),
	})
	if err != nil {
		return nil, err
	}
	contentMD5 := s3.ParseETag(*resp.ETag)
	var objRange *s3.ObjectRange
	var size int64
	if resp.ContentRange != nil {
		objRange, size, err = parseRange(*resp.ContentRange)
		if err != nil {
			return nil, err
		}
	} else {
		size = *resp.ContentLength
	}
	return &s3.Object{
		Body:         resp.Body,
		ContentMD5:   contentMD5,
		LastModified: *resp.LastModified,
		Metadata:     resp.Metadata,
		Range:        objRange,
		Size:         size,
		PartsCount:   resp.PartsCount,
	}, nil
}

// GetObjectPart is a convenience wrapper around the AWS SDK's GetObject API that
// allows specifying a part to download.
func (t *S3Tester) GetObjectPart(ctx context.Context, bucket, object string, partNumber int32) (*s3.Object, error) {
	resp, err := t.client.GetObject(ctx, &service.GetObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String(object),
		PartNumber: aws.Int32(partNumber),
	})
	if err != nil {
		return nil, err
	}
	contentMD5 := s3.ParseETag(*resp.ETag)
	var objRange *s3.ObjectRange
	var size int64
	if resp.ContentRange != nil {
		objRange, size, err = parseRange(*resp.ContentRange)
		if err != nil {
			return nil, err
		}
	} else {
		size = *resp.ContentLength
	}
	return &s3.Object{
		Body:         resp.Body,
		ContentMD5:   contentMD5,
		LastModified: *resp.LastModified,
		Metadata:     resp.Metadata,
		Range:        objRange,
		Size:         size,
		PartsCount:   resp.PartsCount,
	}, nil
}

// HeadBucket is a convenience wrapper around the AWS SDK's HeadBucket API.
func (t *S3Tester) HeadBucket(ctx context.Context, bucket string) error {
	_, err := t.client.HeadBucket(ctx, &service.HeadBucketInput{
		Bucket: aws.String(bucket),
	})
	return err
}

// HeadObject is a convenience wrapper around the AWS SDK's HeadObject API.
func (t *S3Tester) HeadObject(ctx context.Context, bucket, object string, rnge *s3.ObjectRangeRequest) (*s3.Object, error) {
	resp, err := t.client.HeadObject(ctx, &service.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
		Range:  rangeHeader(rnge),
	})
	if err != nil {
		return nil, err
	}
	contentMD5 := s3.ParseETag(*resp.ETag)
	var objRange *s3.ObjectRange
	var size int64
	if resp.ContentRange != nil {
		objRange, size, err = parseRange(*resp.ContentRange)
		if err != nil {
			return nil, err
		}
	} else {
		size = *resp.ContentLength
	}
	return &s3.Object{
		ContentMD5:   contentMD5,
		LastModified: *resp.LastModified,
		Metadata:     resp.Metadata,
		Range:        objRange,
		Size:         size,
		PartsCount:   resp.PartsCount,
	}, nil
}

// HeadObjectPart is a convenience wrapper around the AWS SDK's HeadObject API
// that allows specifying a part.
func (t *S3Tester) HeadObjectPart(ctx context.Context, bucket, object string, partNumber int32) (*s3.Object, error) {
	resp, err := t.client.HeadObject(ctx, &service.HeadObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String(object),
		PartNumber: aws.Int32(partNumber),
	})
	if err != nil {
		return nil, err
	}
	contentMD5 := s3.ParseETag(*resp.ETag)
	var objRange *s3.ObjectRange
	var size int64
	if resp.ContentRange != nil {
		objRange, size, err = parseRange(*resp.ContentRange)
		if err != nil {
			return nil, err
		}
	} else {
		size = *resp.ContentLength
	}
	return &s3.Object{
		ContentMD5:   contentMD5,
		LastModified: *resp.LastModified,
		Metadata:     resp.Metadata,
		Range:        objRange,
		Size:         size,
		PartsCount:   resp.PartsCount,
	}, nil
}

// ListBuckets lists all S3 buckets of the authenticated user.
func (t *S3Tester) ListBuckets(ctx context.Context) ([]types.Bucket, error) {
	resp, err := t.client.ListBuckets(ctx, &service.ListBucketsInput{})
	if err != nil {
		return nil, err
	}
	return resp.Buckets, err
}

// ListObjects is a convenience wrapper around the AWS SDK's ListObjects (v1) API.
func (t *S3Tester) ListObjects(ctx context.Context, bucket string, prefix, delimiter *string, page s3.ListObjectsPage) (*service.ListObjectsOutput, error) {
	var maxKeys *int32
	if page.MaxKeys > 0 {
		maxKeys = aws.Int32(int32(page.MaxKeys))
	}
	resp, err := t.client.ListObjects(ctx, &service.ListObjectsInput{
		Bucket:    aws.String(bucket),
		Delimiter: delimiter,
		Marker:    page.Marker,
		MaxKeys:   maxKeys,
		Prefix:    prefix,
	})
	if err != nil {
		return nil, err
	}
	for i := range resp.Contents {
		*resp.Contents[i].ETag = strings.Trim(*resp.Contents[i].ETag, `"`)
	}
	return resp, nil
}

// ListObjectsV2 is a convenience wrapper around the AWS SDK's ListObjectsV2 API.
func (t *S3Tester) ListObjectsV2(ctx context.Context, bucket string, prefix, delimiter *string, page s3.ListObjectsPage) (*service.ListObjectsV2Output, error) {
	var maxKeys *int32
	if page.MaxKeys > 0 {
		maxKeys = aws.Int32(int32(page.MaxKeys))
	}
	resp, err := t.client.ListObjectsV2(ctx, &service.ListObjectsV2Input{
		Bucket:            aws.String(bucket),
		FetchOwner:        page.FetchOwner,
		ContinuationToken: page.Marker,
		Delimiter:         delimiter,
		MaxKeys:           maxKeys,
		Prefix:            prefix,
	})
	if err != nil {
		return nil, err
	}
	for i := range resp.Contents {
		*resp.Contents[i].ETag = strings.Trim(*resp.Contents[i].ETag, `"`)
	}
	return resp, nil
}

// PutObject is a convenience wrapper around the AWS SDK's PutObject API.
func (t *S3Tester) PutObject(ctx context.Context, bucket, object string, r io.Reader, meta map[string]string) ([]byte, error) {
	resp, err := t.client.PutObject(ctx, &service.PutObjectInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(object),
		Body:     r,
		Metadata: meta,
	})
	if err != nil {
		return nil, err
	}
	hash := s3.ParseETag(*resp.ETag)
	return hash[:], nil
}

// ConditionalPutObject puts an object, applying p to the object it replaces.
func (t *S3Tester) ConditionalPutObject(ctx context.Context, bucket, object string, r io.Reader, p Preconditions) (*service.PutObjectOutput, error) {
	return t.client.PutObject(ctx, &service.PutObjectInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(object),
		Body:        r,
		IfMatch:     p.IfMatch,
		IfNoneMatch: p.IfNoneMatch,
	})
}

// CreateMultipartUpload is a convenience wrapper around the AWS SDK's
// CreateMultipartUpload API.
func (t *S3Tester) CreateMultipartUpload(ctx context.Context, bucket, object string, meta map[string]string) (*service.CreateMultipartUploadOutput, error) {
	return t.client.CreateMultipartUpload(ctx, &service.CreateMultipartUploadInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(object),
		Metadata: meta,
	})
}

// ListMultipartUploads is a convenience wrapper around the AWS SDK's
// ListMultipartUploads API.
func (t *S3Tester) ListMultipartUploads(ctx context.Context, bucket string, input *service.ListMultipartUploadsInput) (*service.ListMultipartUploadsOutput, error) {
	if input == nil {
		input = &service.ListMultipartUploadsInput{}
	}
	input.Bucket = aws.String(bucket)
	return t.client.ListMultipartUploads(ctx, input)
}

// AbortMultipartUpload is a convenience wrapper around the AWS SDK's
// AbortMultipartUpload API.
func (t *S3Tester) AbortMultipartUpload(ctx context.Context, bucket, object, uploadID string) error {
	_, err := t.client.AbortMultipartUpload(ctx, &service.AbortMultipartUploadInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(object),
		UploadId: aws.String(uploadID),
	})
	return err
}

// UploadPart uploads a single part for an existing multipart upload.
func (t *S3Tester) UploadPart(ctx context.Context, bucket, object, uploadID string, partNumber int32, body []byte) (*service.UploadPartOutput, error) {
	input := &service.UploadPartInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(object),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(partNumber),
		Body:          bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
	}
	return t.client.UploadPart(ctx, input)
}

// UploadPartCopyOptions are the options for an UploadPartCopy request.
type UploadPartCopyOptions struct {
	PartNumber int32
	Range      *s3.ObjectRange
	// SourceVersionID selects a specific version of the copy source.
	SourceVersionID     *string
	SourcePreconditions Preconditions
}

// UploadPartCopy copies a single part from an existing object as part of a
// multipart upload.
func (t *S3Tester) UploadPartCopy(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject, uploadID string, opts UploadPartCopyOptions) (*service.UploadPartCopyOutput, error) {
	var copySourceRange *string
	if rnge := opts.Range; rnge != nil {
		copySourceRange = aws.String(fmt.Sprintf("bytes=%d-%d", rnge.Start, rnge.Start+rnge.Length-1))
	}
	input := &service.UploadPartCopyInput{
		CopySource:                  copySource(srcBucket, srcObject, opts.SourceVersionID),
		Bucket:                      aws.String(dstBucket),
		Key:                         aws.String(dstObject),
		UploadId:                    aws.String(uploadID),
		PartNumber:                  aws.Int32(opts.PartNumber),
		CopySourceRange:             copySourceRange,
		CopySourceIfMatch:           opts.SourcePreconditions.IfMatch,
		CopySourceIfNoneMatch:       opts.SourcePreconditions.IfNoneMatch,
		CopySourceIfModifiedSince:   opts.SourcePreconditions.IfModifiedSince,
		CopySourceIfUnmodifiedSince: opts.SourcePreconditions.IfUnmodifiedSince,
	}
	return t.client.UploadPartCopy(ctx, input)
}

// ListParts lists uploaded parts for an in-progress multipart upload.
func (t *S3Tester) ListParts(ctx context.Context, bucket, object, uploadID string, marker *string, maxParts *int32) (*service.ListPartsOutput, error) {
	input := &service.ListPartsInput{
		Bucket:           aws.String(bucket),
		Key:              aws.String(object),
		UploadId:         aws.String(uploadID),
		PartNumberMarker: marker,
		MaxParts:         maxParts,
	}
	return t.client.ListParts(ctx, input)
}

// GetPart reads a part of a multipart upload, asking for its checksum.
func (t *S3Tester) GetPart(ctx context.Context, bucket, object, uploadID string, partNumber int32, rnge *s3.ObjectRangeRequest) (*service.GetPartOutput, error) {
	input := &service.GetPartInput{
		Bucket:       aws.String(bucket),
		Key:          aws.String(object),
		UploadId:     aws.String(uploadID),
		PartNumber:   aws.Int32(partNumber),
		Range:        rangeHeader(rnge),
		ChecksumMode: types.ChecksumModeEnabled,
	}
	return t.client.GetPart(ctx, input)
}

// CompleteMultipartUpload is a convenience wrapper around the AWS SDK's
// CompleteMultipartUpload API.
func (t *S3Tester) CompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []types.CompletedPart) (*service.CompleteMultipartUploadOutput, error) {
	input := &service.CompleteMultipartUploadInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(object),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: parts,
		},
	}
	return t.client.CompleteMultipartUpload(ctx, input)
}

// ConditionalCompleteMultipartUpload completes a multipart upload, applying p
// to the object it replaces.
func (t *S3Tester) ConditionalCompleteMultipartUpload(ctx context.Context, bucket, object, uploadID string, parts []types.CompletedPart, p Preconditions) (*service.CompleteMultipartUploadOutput, error) {
	return t.client.CompleteMultipartUpload(ctx, &service.CompleteMultipartUploadInput{
		Bucket:      aws.String(bucket),
		Key:         aws.String(object),
		UploadId:    aws.String(uploadID),
		IfMatch:     p.IfMatch,
		IfNoneMatch: p.IfNoneMatch,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: parts,
		},
	})
}

// PutBucketLifecycleConfiguration is a convenience wrapper around the AWS SDK's
// PutBucketLifecycleConfiguration API.
func (t *S3Tester) PutBucketLifecycleConfiguration(ctx context.Context, bucket string, rules []types.LifecycleRule) error {
	_, err := t.client.PutBucketLifecycleConfiguration(ctx, &service.PutBucketLifecycleConfigurationInput{
		Bucket: aws.String(bucket),
		LifecycleConfiguration: &types.BucketLifecycleConfiguration{
			Rules: rules,
		},
	})
	return err
}

// GetBucketLifecycleConfiguration is a convenience wrapper around the AWS SDK's
// GetBucketLifecycleConfiguration API.
func (t *S3Tester) GetBucketLifecycleConfiguration(ctx context.Context, bucket string) (*service.GetBucketLifecycleConfigurationOutput, error) {
	return t.client.GetBucketLifecycleConfiguration(ctx, &service.GetBucketLifecycleConfigurationInput{
		Bucket: aws.String(bucket),
	})
}

// DeleteBucketLifecycle is a convenience wrapper around the AWS SDK's
// DeleteBucketLifecycle API.
func (t *S3Tester) DeleteBucketLifecycle(ctx context.Context, bucket string) error {
	_, err := t.client.DeleteBucketLifecycle(ctx, &service.DeleteBucketLifecycleInput{
		Bucket: aws.String(bucket),
	})
	return err
}

// PutObjectLockConfiguration is a convenience wrapper around the AWS SDK's
// PutObjectLockConfiguration API.
func (t *S3Tester) PutObjectLockConfiguration(ctx context.Context, bucket string, config *types.ObjectLockConfiguration) error {
	_, err := t.client.PutObjectLockConfiguration(ctx, &service.PutObjectLockConfigurationInput{
		Bucket:                  aws.String(bucket),
		ObjectLockConfiguration: config,
	})
	return err
}

// GetObjectLockConfiguration is a convenience wrapper around the AWS SDK's
// GetObjectLockConfiguration API.
func (t *S3Tester) GetObjectLockConfiguration(ctx context.Context, bucket string) (*types.ObjectLockConfiguration, error) {
	resp, err := t.client.GetObjectLockConfiguration(ctx, &service.GetObjectLockConfigurationInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		return nil, err
	}
	return resp.ObjectLockConfiguration, nil
}

// PutObjectRetention is a convenience wrapper around the AWS SDK's
// PutObjectRetention API.
func (t *S3Tester) PutObjectRetention(ctx context.Context, bucket, object string, versionID *string, retention *types.ObjectLockRetention, bypass bool) error {
	_, err := t.client.PutObjectRetention(ctx, &service.PutObjectRetentionInput{
		Bucket:                    aws.String(bucket),
		Key:                       aws.String(object),
		VersionId:                 versionID,
		Retention:                 retention,
		BypassGovernanceRetention: aws.Bool(bypass),
	})
	return err
}

// GetObjectRetention is a convenience wrapper around the AWS SDK's
// GetObjectRetention API.
func (t *S3Tester) GetObjectRetention(ctx context.Context, bucket, object string, versionID *string) (*types.ObjectLockRetention, error) {
	resp, err := t.client.GetObjectRetention(ctx, &service.GetObjectRetentionInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
	})
	if err != nil {
		return nil, err
	}
	return resp.Retention, nil
}

// PutObjectLegalHold is a convenience wrapper around the AWS SDK's
// PutObjectLegalHold API.
func (t *S3Tester) PutObjectLegalHold(ctx context.Context, bucket, object string, versionID *string, status types.ObjectLockLegalHoldStatus) error {
	_, err := t.client.PutObjectLegalHold(ctx, &service.PutObjectLegalHoldInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
		LegalHold: &types.ObjectLockLegalHold{Status: status},
	})
	return err
}

// GetObjectLegalHold is a convenience wrapper around the AWS SDK's
// GetObjectLegalHold API.
func (t *S3Tester) GetObjectLegalHold(ctx context.Context, bucket, object string, versionID *string) (types.ObjectLockLegalHoldStatus, error) {
	resp, err := t.client.GetObjectLegalHold(ctx, &service.GetObjectLegalHoldInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
	})
	if err != nil {
		return "", err
	}
	return resp.LegalHold.Status, nil
}

// PutBucketTagging is a convenience wrapper around the AWS SDK's
// PutBucketTagging API.
func (t *S3Tester) PutBucketTagging(ctx context.Context, bucket string, tags []types.Tag) error {
	_, err := t.client.PutBucketTagging(ctx, &service.PutBucketTaggingInput{
		Bucket:  aws.String(bucket),
		Tagging: &types.Tagging{TagSet: tags},
	})
	return err
}

// GetBucketTagging is a convenience wrapper around the AWS SDK's
// GetBucketTagging API.
func (t *S3Tester) GetBucketTagging(ctx context.Context, bucket string) ([]types.Tag, error) {
	resp, err := t.client.GetBucketTagging(ctx, &service.GetBucketTaggingInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		return nil, err
	}
	return resp.TagSet, nil
}

// DeleteBucketTagging is a convenience wrapper around the AWS SDK's
// DeleteBucketTagging API.
func (t *S3Tester) DeleteBucketTagging(ctx context.Context, bucket string) error {
	_, err := t.client.DeleteBucketTagging(ctx, &service.DeleteBucketTaggingInput{
		Bucket: aws.String(bucket),
	})
	return err
}

// PutObjectTagging is a convenience wrapper around the AWS SDK's
// PutObjectTagging API. It returns the version ID the response reports.
func (t *S3Tester) PutObjectTagging(ctx context.Context, bucket, object string, versionID *string, tags []types.Tag) (*string, error) {
	resp, err := t.client.PutObjectTagging(ctx, &service.PutObjectTaggingInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
		Tagging:   &types.Tagging{TagSet: tags},
	})
	if err != nil {
		return nil, err
	}
	return resp.VersionId, nil
}

// GetObjectTagging is a convenience wrapper around the AWS SDK's
// GetObjectTagging API.
func (t *S3Tester) GetObjectTagging(ctx context.Context, bucket, object string, versionID *string) (*service.GetObjectTaggingOutput, error) {
	return t.client.GetObjectTagging(ctx, &service.GetObjectTaggingInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
	})
}

// DeleteObjectTagging is a convenience wrapper around the AWS SDK's
// DeleteObjectTagging API.
func (t *S3Tester) DeleteObjectTagging(ctx context.Context, bucket, object string, versionID *string) error {
	_, err := t.client.DeleteObjectTagging(ctx, &service.DeleteObjectTaggingInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
	})
	return err
}

// PutBucketVersioning sets the versioning status of a bucket.
func (t *S3Tester) PutBucketVersioning(ctx context.Context, bucket string, status types.BucketVersioningStatus) error {
	_, err := t.client.PutBucketVersioning(ctx, &service.PutBucketVersioningInput{
		Bucket:                  aws.String(bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: status},
	})
	return err
}

// GetBucketVersioning returns the versioning status of a bucket.
func (t *S3Tester) GetBucketVersioning(ctx context.Context, bucket string) (types.BucketVersioningStatus, error) {
	resp, err := t.client.GetBucketVersioning(ctx, &service.GetBucketVersioningInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		return "", err
	}
	return resp.Status, nil
}

// PutObjectVersion puts an object and returns the version ID assigned by the
// backend ("" when the bucket is unversioned).
func (t *S3Tester) PutObjectVersion(ctx context.Context, bucket, object string, data []byte) (string, error) {
	resp, err := t.client.PutObject(ctx, &service.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(object),
		Body:   bytes.NewReader(data),
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(resp.VersionId), nil
}

// GetObjectVersion fetches a specific version of an object (the current version
// when versionID is nil) and returns its body.
func (t *S3Tester) GetObjectVersion(ctx context.Context, bucket, object string, versionID *string) ([]byte, error) {
	resp, err := t.client.GetObject(ctx, &service.GetObjectInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

// DeleteObjectVersion deletes a specific version of an object (the current
// version when versionID is nil).
func (t *S3Tester) DeleteObjectVersion(ctx context.Context, bucket, object string, versionID *string) (*service.DeleteObjectOutput, error) {
	return t.client.DeleteObject(ctx, &service.DeleteObjectInput{
		Bucket:    aws.String(bucket),
		Key:       aws.String(object),
		VersionId: versionID,
	})
}

// CopyObjectVersion copies a source object onto the destination key, optionally
// addressing a specific source version when srcVersionID is non-nil.
func (t *S3Tester) CopyObjectVersion(ctx context.Context, srcBucket, srcObject string, srcVersionID *string, dstBucket, dstObject string) (*service.CopyObjectOutput, error) {
	return t.client.CopyObject(ctx, &service.CopyObjectInput{
		CopySource: copySource(srcBucket, srcObject, srcVersionID),
		Bucket:     aws.String(dstBucket),
		Key:        aws.String(dstObject),
	})
}

// ListObjectVersionsPage issues a single ListObjectVersions request from the
// given input (its Bucket is set automatically). Unlike ListObjectVersions it
// exposes the full input, including the key and version-id markers needed to
// paginate. The caller's input is not modified.
func (t *S3Tester) ListObjectVersionsPage(ctx context.Context, bucket string, in *service.ListObjectVersionsInput) (*service.ListObjectVersionsOutput, error) {
	var req service.ListObjectVersionsInput
	if in != nil {
		req = *in
	}
	req.Bucket = aws.String(bucket)
	resp, err := t.client.ListObjectVersions(ctx, &req)
	if err != nil {
		return nil, err
	}
	for i := range resp.Versions {
		if resp.Versions[i].ETag != nil {
			*resp.Versions[i].ETag = strings.Trim(*resp.Versions[i].ETag, `"`)
		}
	}
	return resp, nil
}

type testerCfg struct {
	backend     s3.Backend
	sdk         sia.SDK
	logger      *zap.Logger
	keyPairs    []keyPair
	serviceOpts []func(*service.Options)
	tls         bool
}

type keyPair struct {
	owner       string
	accessKeyID string
	secretKey   string
}

// TesterOption is an option for configuring the S3Tester.
type TesterOption func(*testerCfg)

// WithKeyPair registers an additional user and key pair with the backend. It
// has no effect when an explicit backend is passed to NewTester via
// WithBackend.
func WithKeyPair(owner, accessKeyID, secretKey string) TesterOption {
	return func(cfg *testerCfg) {
		cfg.keyPairs = append(cfg.keyPairs, keyPair{
			owner:       owner,
			accessKeyID: accessKeyID,
			secretKey:   secretKey,
		})
	}
}

// WithServiceOptions adds options to configure the AWS S3 client.
func WithServiceOptions(opts ...func(*service.Options)) TesterOption {
	return func(cfg *testerCfg) {
		cfg.serviceOpts = opts
	}
}

// WithBackend sets the S3 backend to use for the tester.
func WithBackend(backend s3.Backend) TesterOption {
	return func(cfg *testerCfg) {
		cfg.backend = backend
	}
}

// WithSDK sets the Sia SDK used by NewBackend. It has no effect when an
// explicit backend is passed via WithBackend.
func WithSDK(sdk sia.SDK) TesterOption {
	return func(cfg *testerCfg) {
		cfg.sdk = sdk
	}
}

// WithLogger sets the logger used by NewBackend. It has no effect when an
// explicit backend is passed via WithBackend.
func WithLogger(log *zap.Logger) TesterOption {
	return func(cfg *testerCfg) {
		cfg.logger = log
	}
}

// WithTLS configures the tester to use TLS.
func WithTLS() TesterOption {
	return func(cfg *testerCfg) {
		cfg.tls = true
	}
}

// Sia wraps a *sia.Sia backend created by NewBackend, additionally exposing the
// temporary data directory so tests can assert on the backend's on-disk state.
type Sia struct {
	*sia.Sia
	Dir string
}

// UploadDir returns the on-disk directory for the given multipart upload.
func (s *Sia) UploadDir(uploadID s3.UploadID) string {
	return filepath.Join(s.Dir, sia.UploadsDirectory, uploadID.String())
}

// NewBackend creates a Sia backend backed by an in-memory SDK and a SQLite
// store in a temporary directory. The default test key pair as well as any
// key pairs provided via WithKeyPair are registered with the backend.
func NewBackend(t testing.TB, opts ...TesterOption) (*Sia, *sqlite.Store) {
	t.Helper()

	cfg := &testerCfg{}
	for _, opt := range opts {
		opt(cfg)
	}
	if cfg.backend != nil {
		t.Fatal("WithBackend cannot be combined with NewBackend")
	}

	log := cfg.logger
	if log == nil {
		log = zaptest.NewLogger(t)
	}
	dir := t.TempDir()

	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	sdk := cfg.sdk
	if sdk == nil {
		sdk = NewMemorySDK()
	}
	return &Sia{
		Sia: newSiaBackend(t, dir, store, sdk, log, cfg.keyPairs),
		Dir: dir,
	}, store
}

// NewCustomTester creates a new S3Tester using a Sia backend built from the
// provided store and SDK.
func NewCustomTester(t testing.TB, dir string, store sia.Store, sdk sia.SDK, log *zap.Logger, opts ...TesterOption) *S3Tester {
	t.Helper()

	cfg := &testerCfg{}
	for _, opt := range opts {
		opt(cfg)
	}
	if cfg.backend != nil {
		t.Fatal("WithBackend cannot be combined with NewCustomTester")
	}

	backend := newSiaBackend(t, dir, store, sdk, log, cfg.keyPairs)
	return NewTester(t, append([]TesterOption{WithBackend(backend)}, opts...)...)
}

// newSiaBackend creates a Sia backend with the default test key pair and any
// additional key pairs registered in the store.
func newSiaBackend(t testing.TB, dir string, store sia.Store, sdk sia.SDK, log *zap.Logger, keyPairs []keyPair) *sia.Sia {
	t.Helper()

	// ensure the test users and access keys exist in the store
	defaultKeyPair := keyPair{owner: Owner, accessKeyID: AccessKeyID, secretKey: SecretAccessKey}
	for _, kp := range append([]keyPair{defaultKeyPair}, keyPairs...) {
		if err := store.CreateUser(kp.owner); err != nil && !errors.Is(err, s3.ErrUserAlreadyExists) {
			t.Fatal(err)
		}
		if err := store.CreateAccessKey(kp.owner, kp.accessKeyID, kp.secretKey); err != nil && !errors.Is(err, s3.ErrAccessKeyAlreadyExists) {
			t.Fatal(err)
		}
	}

	backend, err := sia.New(t.Context(), sdk, store, dir,
		sia.WithUploadDisabled(),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	return backend
}

// NewTester creates a new S3Tester and a AWS client configured to talk to it.
func NewTester(t testing.TB, opts ...TesterOption) *S3Tester {
	t.Helper()

	cfg := &testerCfg{
		backend:     nil,
		serviceOpts: nil,
		tls:         false,
	}
	for _, opt := range opts {
		opt(cfg)
	}

	if cfg.backend == nil {
		cfg.backend, _ = NewBackend(t, opts...)
	}

	handler := s3.New(cfg.backend,
		s3.WithLogger(zaptest.NewLogger(t)))

	server := httptest.NewUnstartedServer(handler)
	if cfg.tls {
		server.StartTLS()
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)

	awsCfg, err := config.LoadDefaultConfig(t.Context())
	if err != nil {
		t.Fatalf("unable to load SDK config, %v", err)
	}

	s3Opts := []func(*service.Options){
		func(o *service.Options) {
			o.Region = "us-east-1"
			o.HTTPClient = server.Client()
			o.BaseEndpoint = &server.URL
			o.UsePathStyle = true
			o.Credentials = aws.NewCredentialsCache(&credentials.StaticCredentialsProvider{
				Value: aws.Credentials{
					AccessKeyID:     AccessKeyID,
					SecretAccessKey: SecretAccessKey,
				},
			})
		},
	}
	s3Opts = append(s3Opts, cfg.serviceOpts...)

	return &S3Tester{
		cfg:     awsCfg,
		backend: cfg.backend,
		client:  service.NewFromConfig(awsCfg, s3Opts...),
	}
}

// AssertS3Error is a helper to check an error returned from the AWS SDK against
// an expected s3.S3Error. Unfortunately the SDK doesn't expose its internal
// error type so reflection is not an option and we need to extract the status
// code from the string.
func AssertS3Error(t testing.TB, expected s3errs.Error, got error) {
	t.Helper()
	if got == nil {
		t.Fatal("expected error, got nil")
	}

	// check status code
	AssertS3StatusCode(t, expected, got)

	// check error
	if !strings.Contains(got.Error(), expected.Code) {
		t.Fatalf("expected error code %q, got %q", expected.Code, got.Error())
	}
}

// AssertS3StatusCode is similar to AssertS3Error but meant to be used for
// responses from HEAD endpoints which can't return the full error.
func AssertS3StatusCode(t testing.TB, expected s3errs.Error, got error) {
	t.Helper()
	if got == nil {
		t.Fatal("expected error, got nil")
	}

	// check status code
	re := regexp.MustCompile(`StatusCode: (\d{3})`)
	matches := re.FindStringSubmatch(got.Error())
	if len(matches) != 2 {
		t.Fatalf("expected error to contain status code, got: %v", got)
	}
	var code int
	fmt.Sscanf(matches[1], "%d", &code)
	if code != expected.HTTPStatus {
		t.Fatalf("expected status code %d, got %d", expected.HTTPStatus, code)
	}
}

// ObjectIdentifiers is a convenience function to create a slice of
// ObjectIdentifiers from object keys.
func ObjectIdentifiers(keys ...string) []types.ObjectIdentifier {
	var objs []types.ObjectIdentifier
	for _, o := range keys {
		objs = append(objs, types.ObjectIdentifier{
			Key: aws.String(o),
		})
	}
	return objs
}

// parseRange parses a Content-Range header value from a http response.
func parseRange(s string) (_ *s3.ObjectRange, size int64, _ error) {
	var start, end int64
	if _, err := fmt.Sscanf(s, "bytes %d-%d/%d", &start, &end, &size); err != nil {
		return nil, 0, fmt.Errorf("failed to parse range %q: %w", s, err)
	}
	return &s3.ObjectRange{
		Start:  start,
		Length: end - start + 1,
	}, size, nil
}

// rangeHeader converts an s3.ObjectRangeRequest to a HTTP Range header value to
// use in AWS SDK calls.
func rangeHeader(rnge *s3.ObjectRangeRequest) *string {
	if rnge == nil {
		return nil
	}
	var s string
	if rnge.FromEnd {
		s = fmt.Sprintf("bytes=-%d", rnge.Start)
	} else if rnge.End == -1 {
		s = fmt.Sprintf("bytes=%d-", rnge.Start)
	} else {
		s = fmt.Sprintf("bytes=%d-%d", rnge.Start, rnge.End)
	}
	return &s
}
