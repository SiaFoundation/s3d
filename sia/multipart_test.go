package sia_test

import (
	"bytes"
	"crypto/md5"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/SiaFoundation/s3d/internal/testutil"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia"
	"github.com/SiaFoundation/s3d/sia/objects"
	"github.com/SiaFoundation/s3d/sia/persist/sqlite"
	"github.com/aws/aws-sdk-go-v2/aws"
	service "github.com/aws/aws-sdk-go-v2/service/s3"
	s3Types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.uber.org/zap"
)

func TestCreateMultipartUpload(t *testing.T) {
	s3Tester := testutil.NewTester(t)

	const (
		bucket = "multipart-bucket"
		object = "object"
	)

	// create target bucket
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// initiating multipart upload on a missing bucket should fail
	resp, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, map[string]string{"k": "v"})
	if err != nil {
		t.Fatal(err)
	} else if resp.Bucket == nil || *resp.Bucket != bucket {
		t.Fatalf("expected bucket %q, got %v", bucket, resp.Bucket)
	}
	if resp.Key == nil || *resp.Key != object {
		t.Fatalf("expected key %q, got %v", object, resp.Key)
	}
	if resp.UploadId == nil || *resp.UploadId == "" {
		t.Fatal("expected upload id in response")
	}

	// assert [s3errs.ErrNoSuchBucket] is returned for missing bucket
	_, err = s3Tester.CreateMultipartUpload(t.Context(), "nonexistent-bucket", object, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// assert [s3errs.MetadataTooLarge] is returned for too large metadata
	tooLargeMeta := map[string]string{
		"too-much": strings.Repeat("a", s3.MetadataSizeLimit),
	}
	_, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, tooLargeMeta)
	testutil.AssertS3Error(t, s3errs.ErrMetadataTooLarge, err)
}

func TestAbortMultipartUpload(t *testing.T) {
	s3Tester := testutil.NewTester(t)

	const (
		unknownID = "001f6350ae92ef759626ac909dbc027e"
		bucket    = "abort-multipart-bucket"
		object    = "object"
	)

	// create target bucket
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// initiate multipart upload
	resp, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	} else if resp.UploadId == nil || *resp.UploadId == "" {
		t.Fatal("expected upload id in response")
	}
	uploadID := *resp.UploadId

	// assert [s3errs.ErrNoSuchBucket] is returned for missing bucket
	_, err = s3Tester.CreateMultipartUpload(t.Context(), "nonexistent-bucket", object, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// assert abort returns [ErrNoSuchUpload] for wrong object
	err = s3Tester.AbortMultipartUpload(t.Context(), bucket, "wrong-object", uploadID)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// assert abort returns [ErrNoSuchUpload] for wrong uploadID
	err = s3Tester.AbortMultipartUpload(t.Context(), bucket, object, unknownID)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// abort the multipart upload
	if err := s3Tester.AbortMultipartUpload(t.Context(), bucket, object, uploadID); err != nil {
		t.Fatal(err)
	}

	// assert abort returns [ErrNoSuchUpload] for already aborted upload
	err = s3Tester.AbortMultipartUpload(t.Context(), bucket, object, uploadID)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)
}

func TestMultipartAddPart(t *testing.T) {
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s3Tester := testutil.NewCustomTester(t, dir, store, testutil.NewMemorySDK(), zap.NewNop())

	const (
		unknownID      = "001f6350ae92ef759626ac909dbc027e"
		bucket         = "bucket"
		object         = "object"
		checksumObject = "checksum-object"
	)

	// create target bucket
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// create multipart upload
	res, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	} else if res.UploadId == nil || *res.UploadId == "" {
		t.Fatal("expected upload id in response")
	}
	uploadID := *res.UploadId

	// prepare a part
	part := bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize))
	md5Sum := md5.Sum(part)
	res2, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part)
	if err != nil {
		t.Fatal(err)
	} else if res2 == nil || res2.ETag == nil || *res2.ETag != s3.FormatETag(md5Sum[:], 0) {
		t.Fatalf("unexpected upload part result: %+v", res2)
	}
	// assert [s3errs.ErrNoSuchBucket] for missing bucket
	_, err = s3Tester.UploadPart(t.Context(), "nonexistent-bucket", object, uploadID, 1, part)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// assert [s3errs.ErrNoSuchUpload] for unknown upload ID
	_, err = s3Tester.UploadPart(t.Context(), bucket, object, unknownID, 1, part)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// assert [s3errs.ErrInvalidArgument] for invalid part number
	_, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 0, part)
	testutil.AssertS3Error(t, s3errs.ErrInvalidArgument, err)
	_, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, s3.MaxUploadPartNumber+1, part)
	testutil.AssertS3Error(t, s3errs.ErrInvalidArgument, err)

	// verify part is on disk
	entries, err := os.ReadDir(filepath.Join(dir, sia.UploadsDirectory, uploadID, "1"))
	if err != nil {
		t.Fatalf("failed to read part directory: %v", err)
	} else if len(entries) != 1 {
		t.Fatalf("expected 1 part file in directory, got %d", len(entries))
	} else if !strings.HasSuffix(entries[0].Name(), ".part") {
		t.Fatalf("expected part file to have .part suffix, got %q", entries[0].Name())
	}

	// re-upload the part to test part overwrite
	res3, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part)
	if err != nil {
		t.Fatal(err)
	} else if res3 == nil || res3.ETag == nil || *res3.ETag != s3.FormatETag(md5Sum[:], 0) {
		t.Fatalf("unexpected upload part result: %+v", res3)
	}

	// verify only one part file exists
	entries, err = os.ReadDir(filepath.Join(dir, sia.UploadsDirectory, uploadID, "1"))
	if err != nil {
		t.Fatalf("failed to read part directory: %v", err)
	} else if len(entries) != 1 {
		t.Fatalf("expected 1 part file in directory after overwrite, got %d", len(entries))
	}

	// verify part metadata in the database
	uid, err := s3.ParseUploadID(uploadID)
	if err != nil {
		t.Fatal(err)
	}
	_, parts, err := store.MultipartParts(bucketID(t, store, bucket), object, uid)
	if err != nil {
		t.Fatal(err)
	} else if len(parts) != 1 {
		t.Fatalf("expected 1 part in database, got %d", len(parts))
	} else if parts[0].PartNumber != 1 {
		t.Fatalf("expected part number 1, got %d", parts[0].PartNumber)
	} else if parts[0].Size != int64(len(part)) {
		t.Fatalf("expected part size %d, got %d", len(part), parts[0].Size)
	} else if parts[0].ContentMD5 != md5Sum {
		t.Fatalf("expected content MD5 %x, got %x", md5Sum, parts[0].ContentMD5)
	}

	// an upload created with an algorithm stores a digest for every part
	checksummed, err := s3Tester.Client().CreateMultipartUpload(t.Context(), &service.CreateMultipartUploadInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String(checksumObject),
		ChecksumAlgorithm: s3Types.ChecksumAlgorithmCrc32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3Tester.UploadPart(t.Context(), bucket, checksumObject, *checksummed.UploadId, 1, part); err != nil {
		t.Fatal(err)
	}
	checksumUID, err := s3.ParseUploadID(*checksummed.UploadId)
	if err != nil {
		t.Fatal(err)
	}
	_, checksumParts, err := store.MultipartParts(bucketID(t, store, bucket), checksumObject, checksumUID)
	if err != nil {
		t.Fatal(err)
	}
	var crc32Sum [4]byte
	binary.BigEndian.PutUint32(crc32Sum[:], crc32.ChecksumIEEE(part))
	if len(checksumParts) != 1 {
		t.Fatalf("expected 1 part in database, got %d", len(checksumParts))
	} else if !bytes.Equal(checksumParts[0].Checksum, crc32Sum[:]) {
		t.Fatalf("expected part checksum %x, got %x", crc32Sum, checksumParts[0].Checksum)
	}

	// assert multipart upload is aborted and part files are removed
	if err := s3Tester.AbortMultipartUpload(t.Context(), bucket, object, uploadID); err != nil {
		t.Fatal(err)
	}

	// verify multipart upload directory is removed
	_, err = os.Stat(filepath.Join(dir, sia.UploadsDirectory, uploadID))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected multipart upload directory to be removed, but it exists")
	}

	// assert [s3errs.ErrNoSuchUpload] is returned for wrong upload ID
	_, err = s3Tester.UploadPart(t.Context(), bucket, object, unknownID, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)
}

func TestMultipartListParts(t *testing.T) {
	s3Tester := testutil.NewTester(t)

	const (
		bucket = "list-parts-bucket"
		object = "object"
	)

	var (
		uid = s3.NewUploadID().String()
	)

	// assert [s3errs.ErrNoSuchBucket] for missing bucket
	_, err := s3Tester.ListParts(t.Context(), "nonexistent-bucket", object, uid, nil, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// create target bucket
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// assert [s3errs.ErrNoSuchUpload] for unknown upload ID
	_, err = s3Tester.ListParts(t.Context(), bucket, object, uid, nil, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// create multipart upload
	resp, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	} else if resp.UploadId == nil || *resp.UploadId == "" {
		t.Fatal("expected upload id in response")
	}
	uploadID := *resp.UploadId

	// add parts
	partData := [][]byte{
		bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize)),
		bytes.Repeat([]byte("b"), int(s3.MinUploadPartSize)),
		bytes.Repeat([]byte("c"), int(s3.MinUploadPartSize)),
	}
	etags := make([]string, len(partData))
	for i, data := range partData {
		md5Sum := md5.Sum(data)
		res, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, int32(i+1), data)
		if err != nil {
			t.Fatal(err)
		} else if res == nil || res.ETag == nil || *res.ETag != s3.FormatETag(md5Sum[:], 0) {
			t.Fatalf("unexpected upload part result: %+v", res)
		}
		etags[i] = *res.ETag
	}

	// list parts without pagination
	res, err := s3Tester.ListParts(t.Context(), bucket, object, uploadID, nil, nil)
	if err != nil {
		t.Fatal(err)
	} else if *res.IsTruncated {
		t.Fatal("expected non-truncated result")
	} else if len(res.Parts) != len(partData) {
		t.Fatalf("expected %d parts, got %d", len(partData), len(res.Parts))
	}
	for i, p := range res.Parts {
		expectedPartNumber := int32(i + 1)
		if *p.PartNumber != expectedPartNumber {
			t.Fatalf("part %d: expected part number %d, got %d", i, expectedPartNumber, *p.PartNumber)
		}
		if *p.ETag != etags[i] {
			t.Fatalf("part %d: expected ETag %q, got %q", i, etags[i], *p.ETag)
		}
	}

	// list parts with pagination
	var partNumberMarker int32
	for partNumberMarker < int32(len(partData)) {
		res, err := s3Tester.ListParts(t.Context(), bucket, object, uploadID, aws.String(strconv.Itoa(int(partNumberMarker))), aws.Int32(1))
		if err != nil {
			t.Fatal(err)
		} else if !*res.IsTruncated && partNumberMarker < int32(len(partData))-1 {
			t.Fatal("expected truncated result")
		} else if *res.IsTruncated && partNumberMarker == int32(len(partData))-1 {
			t.Fatal("expected non-truncated result")
		} else if len(res.Parts) != 1 {
			t.Fatalf("expected 1 part, got %d", len(res.Parts))
		} else if *res.Parts[0].PartNumber != partNumberMarker+1 {
			t.Fatalf("expected part number %d, got %d", partNumberMarker+1, *res.Parts[0].PartNumber)
		}
		partNumberMarker = *res.Parts[0].PartNumber
	}
}

func TestCompleteMultipartUpload(t *testing.T) {
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s3Tester := testutil.NewCustomTester(t, dir, store, testutil.NewMemorySDK(), zap.NewNop())

	const (
		bucket = "complete-multipart-bucket"
		object = "object"
	)

	// create target bucket
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	part1 := bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize))
	part2 := bytes.Repeat([]byte("b"), int(s3.MinUploadPartSize))

	res, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID := *res.UploadId

	up1, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	up2, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, part2)
	if err != nil {
		t.Fatal(err)
	}

	completedParts := []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: up2.ETag},
	}

	result, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, completedParts)
	if err != nil {
		t.Fatal(err)
	}
	if result == nil || result.ETag == nil || *result.ETag == "" {
		t.Fatalf("unexpected completion result: %#v", result)
	}

	// ensure upload directory still exists (parts remain on disk until uploaded to Sia)
	if _, err := os.Stat(filepath.Join(dir, sia.UploadsDirectory, uploadID)); err != nil {
		t.Fatalf("expected multipart upload directory to still exist, got err=%v", err)
	}

	// verify object contents
	objRes, err := s3Tester.GetObject(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(objRes.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, append(part1, part2...)) {
		t.Fatalf("unexpected object data length=%d", len(data))
	}

	// assert [s3errs.ErrInvalidPartOrder] is returned for unordered parts
	res, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID = *res.UploadId
	up1, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	up2, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, part2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(2), ETag: up2.ETag},
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
	})
	testutil.AssertS3Error(t, s3errs.ErrInvalidPartOrder, err)

	// assert [s3errs.ErrInvalidPart] is returned for invalid ETag
	res, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID = *res.UploadId
	up1, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, part2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: aws.String("\"invalidetag\"")},
	})
	testutil.AssertS3Error(t, s3errs.ErrInvalidPart, err)

	// assert [s3errs.ErrInvalidPart] is returned when a part is missing
	res, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID = *res.UploadId
	up1, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: aws.String("\"someetag\"")},
	})
	testutil.AssertS3Error(t, s3errs.ErrInvalidPart, err)

	// assert [s3errs.ErrEntityTooSmall] is returned if a part is too small
	res, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID = *res.UploadId
	smallPart := bytes.Repeat([]byte("a"), 100)
	up1, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, smallPart)
	if err != nil {
		t.Fatal(err)
	}
	up2, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, part2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: up2.ETag},
	})
	testutil.AssertS3Error(t, s3errs.ErrEntityTooSmall, err)

	// assert small part is allowed if it is the last part
	res, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID = *res.UploadId
	up1, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	up2, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, smallPart)
	if err != nil {
		t.Fatal(err)
	}
	result, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: up2.ETag},
	})
	if err != nil {
		t.Fatalf("small last part should be allowed: %v", err)
	} else if result == nil || result.ETag == nil {
		t.Fatal("expected valid result")
	}

	// verify object contents, asserting the object is correctly overwritten
	objRes, err = s3Tester.GetObject(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err = io.ReadAll(objRes.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, append(part1, smallPart...)) {
		t.Fatalf("unexpected object data length=%d", len(data))
	}

	// a composite upload stores the digest over its part digests
	const (
		composite       = "composite"
		compositePart   = "arcu6553sHVAiX4MjW0j7I7vD4w6R+Gz9Ok0Q9lTa+0="
		compositeObject = "Ok6Cs5b96ux6+MWQkJO7UBT5sKPBeXBLwvj/hK89smg=-1"
	)
	created, err := s3Tester.Client().CreateMultipartUpload(t.Context(), &service.CreateMultipartUploadInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String(composite),
		ChecksumAlgorithm: s3Types.ChecksumAlgorithmSha256,
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadID = *created.UploadId

	compositeData := bytes.Repeat([]byte("A"), 1024)
	uploaded, err := s3Tester.Client().UploadPart(t.Context(), &service.UploadPartInput{
		Bucket:         aws.String(bucket),
		Key:            aws.String(composite),
		UploadId:       aws.String(uploadID),
		PartNumber:     aws.Int32(1),
		Body:           bytes.NewReader(compositeData),
		ContentLength:  aws.Int64(int64(len(compositeData))),
		ChecksumSHA256: aws.String(compositePart),
	})
	if err != nil {
		t.Fatal(err)
	}

	completed, err := s3Tester.Client().CompleteMultipartUpload(t.Context(), &service.CompleteMultipartUploadInput{
		Bucket:         aws.String(bucket),
		Key:            aws.String(composite),
		UploadId:       aws.String(uploadID),
		ChecksumSHA256: aws.String(compositeObject),
		ChecksumType:   s3Types.ChecksumTypeComposite,
		MpuObjectSize:  aws.Int64(int64(len(compositeData))),
		MultipartUpload: &s3Types.CompletedMultipartUpload{
			Parts: []s3Types.CompletedPart{
				{PartNumber: aws.Int32(1), ETag: uploaded.ETag, ChecksumSHA256: aws.String(compositePart)},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	} else if got := aws.ToString(completed.ChecksumSHA256); got != compositeObject {
		t.Fatalf("expected checksum %s, got %s", compositeObject, got)
	}

	stored, err := store.GetObject(bucketID(t, store, bucket), composite, s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	}
	checksum := s3.ObjectChecksumFromMeta(stored.Meta)
	if checksum == nil {
		t.Fatal("expected a stored checksum")
	} else if *checksum != (s3.ObjectChecksum{Algorithm: s3.ChecksumSHA256, Type: s3.ChecksumTypeComposite, Value: compositeObject}) {
		t.Fatalf("unexpected stored checksum %+v", *checksum)
	}
}

func TestCompleteMultipartUploadSubset(t *testing.T) {
	log := zap.NewNop()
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

	backend, err := sia.New(t.Context(), testutil.NewMemorySDK(), store, dir,
		sia.WithUploadDisabled(),
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const (
		bucket = "subset-bucket"
		object = "object"
	)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}

	// the attributes listing below needs the object to carry a checksum
	res, err := s3Tester.Client().CreateMultipartUpload(t.Context(), &service.CreateMultipartUploadInput{
		Bucket:            aws.String(bucket),
		Key:               aws.String(object),
		ChecksumAlgorithm: s3Types.ChecksumAlgorithmCrc32,
	})
	if err != nil {
		t.Fatal(err)
	}
	uploadID := *res.UploadId

	// upload three parts and name only the first and the last on completion
	bodies := [][]byte{
		bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize)),
		bytes.Repeat([]byte("b"), int(s3.MinUploadPartSize)),
		bytes.Repeat([]byte("c"), int(s3.MinUploadPartSize)),
	}
	var completedParts []s3Types.CompletedPart
	for i, body := range bodies {
		number := int32(i + 1)
		up, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, number, body)
		if err != nil {
			t.Fatal(err)
		}
		if number != 2 {
			completedParts = append(completedParts, s3Types.CompletedPart{PartNumber: aws.Int32(number), ETag: up.ETag})
		}
	}

	stats, err := backend.UploadStats(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if stats.BufferUsed != 3*s3.MinUploadPartSize {
		t.Fatal("unexpected", stats.BufferUsed)
	}

	if _, err := s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, completedParts); err != nil {
		t.Fatal(err)
	}

	// the dropped part leaves the disk and the reservation with it
	if _, err := os.Stat(filepath.Join(dir, sia.UploadsDirectory, uploadID, "2")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("unexpected", err)
	}

	stats, err = backend.UploadStats(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if stats.BufferUsed != 2*s3.MinUploadPartSize {
		t.Fatal("unexpected", stats.BufferUsed)
	}

	objRes, err := s3Tester.GetObject(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(objRes.Body)
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(data, slices.Concat(bodies[0], bodies[2])) {
		t.Fatal("unexpected object body")
	}

	// the object's parts are read by their position, so its second part is the
	// third one uploaded
	partRes, err := s3Tester.Client().GetObject(t.Context(), &service.GetObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String(object),
		PartNumber: aws.Int32(2),
	})
	if err != nil {
		t.Fatal(err)
	}
	part, err := io.ReadAll(partRes.Body)
	partRes.Body.Close()
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(part, bodies[2]) {
		t.Fatal("unexpected part body")
	} else if aws.ToInt32(partRes.PartsCount) != 2 {
		t.Fatal("unexpected", aws.ToInt32(partRes.PartsCount))
	}

	_, err = s3Tester.Client().GetObject(t.Context(), &service.GetObjectInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String(object),
		PartNumber: aws.Int32(3),
	})
	testutil.AssertS3Error(t, s3errs.ErrInvalidPart, err)

	// the attributes listing counts positions too, so every number it hands out
	// is one a part read accepts
	attrs, err := s3Tester.Client().GetObjectAttributes(t.Context(), &service.GetObjectAttributesInput{
		Bucket:           aws.String(bucket),
		Key:              aws.String(object),
		ObjectAttributes: []s3Types.ObjectAttributes{s3Types.ObjectAttributesObjectParts},
	})
	if err != nil {
		t.Fatal(err)
	} else if attrs.ObjectParts == nil {
		t.Fatal("expected object parts")
	} else if len(attrs.ObjectParts.Parts) != 2 {
		t.Fatal("unexpected", len(attrs.ObjectParts.Parts))
	}
	for i, part := range attrs.ObjectParts.Parts {
		if aws.ToInt32(part.PartNumber) != int32(i+1) {
			t.Fatal("unexpected", aws.ToInt32(part.PartNumber))
		}
	}

	if err := s3Tester.DeleteObject(t.Context(), bucket, object); err != nil {
		t.Fatal(err)
	}

	stats, err = backend.UploadStats(t.Context())
	if err != nil {
		t.Fatal(err)
	} else if stats.BufferUsed != 0 {
		t.Fatal("unexpected", stats.BufferUsed)
	}
}

func TestMultipartUpload(t *testing.T) {
	log := zap.NewNop()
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
	memSDK.SetSlabSize(1 << 20) // small slab so the test object spans several slabs
	backend, err := sia.New(t.Context(), memSDK, store, dir,
		sia.WithLogger(log))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { backend.Close() })
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const (
		bucket = "upload-multipart-bucket"
		object = "uploaded"
	)

	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, bucket)

	createUpload := func() string {
		t.Helper()
		res, err := s3Tester.Client().CreateMultipartUpload(t.Context(), &service.CreateMultipartUploadInput{
			Bucket:            aws.String(bucket),
			Key:               aws.String(object),
			ChecksumAlgorithm: s3Types.ChecksumAlgorithmCrc32,
		})
		if err != nil {
			t.Fatal(err)
		}
		return *res.UploadId
	}
	readPart := func(uploadID string, partNumber int32, rnge *s3.ObjectRangeRequest) (*service.GetPartOutput, []byte) {
		t.Helper()
		part, err := s3Tester.GetPart(t.Context(), bucket, object, uploadID, partNumber, rnge)
		if err != nil {
			t.Fatal(err)
		}
		defer part.Body.Close()
		body, err := io.ReadAll(part.Body)
		if err != nil {
			t.Fatal(err)
		}
		return part, body
	}

	// create a multipart upload with a full size first part and a small
	// second one
	part1 := bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize))
	part2 := []byte("hello multipart upload")
	uploadID := createUpload()
	up1, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	up2, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, part2)
	if err != nil {
		t.Fatal(err)
	}

	// read a range of the second part while the upload is active
	rnge := &s3.ObjectRangeRequest{Start: 6, End: 14}
	part, body := readPart(uploadID, 2, rnge)
	if string(body) != "multipart" {
		t.Fatal("unexpected", string(body))
	} else if aws.ToString(part.ETag) != aws.ToString(up2.ETag) {
		t.Fatal("unexpected", aws.ToString(part.ETag))
	} else if part.MultipartUploadStatus != s3Types.MultipartUploadStatusInProgress {
		t.Fatal("unexpected", part.MultipartUploadStatus)
	} else if aws.ToString(part.ContentRange) != "bytes 6-14/22" {
		t.Fatal("unexpected", aws.ToString(part.ContentRange))
	} else if part.ChecksumCRC32 != nil {
		t.Fatal("unexpected checksum on a ranged read")
	}

	if part.StorageClass != s3Types.StorageClassStandard {
		t.Fatal("unexpected", part.StorageClass)
	}

	// a part that was not uploaded
	_, err = s3Tester.GetPart(t.Context(), bucket, object, uploadID, 3, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchPart, err)

	// replacing the part serves the new bytes under the new ETag
	part2 = []byte("hello multipart replaced")
	up2, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, part2)
	if err != nil {
		t.Fatal(err)
	}
	part, body = readPart(uploadID, 2, nil)
	if !bytes.Equal(body, part2) {
		t.Fatal("unexpected", string(body))
	} else if aws.ToString(part.ETag) != aws.ToString(up2.ETag) {
		t.Fatal("unexpected", aws.ToString(part.ETag))
	} else if aws.ToString(part.ChecksumCRC32) != aws.ToString(up2.ChecksumCRC32) {
		t.Fatal("unexpected", aws.ToString(part.ChecksumCRC32))
	} else if aws.ToInt64(part.ContentLength) != int64(len(part2)) {
		t.Fatal("unexpected", aws.ToInt64(part.ContentLength))
	}

	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: up2.ETag},
	})
	if err != nil {
		t.Fatal(err)
	}

	// the completed part is served by its number from the upload directory
	part, body = readPart(uploadID, 2, rnge)
	if string(body) != "multipart" {
		t.Fatal("unexpected", string(body))
	} else if aws.ToString(part.ETag) != aws.ToString(up2.ETag) {
		t.Fatal("unexpected", aws.ToString(part.ETag))
	} else if part.MultipartUploadStatus != s3Types.MultipartUploadStatusCompleted {
		t.Fatal("unexpected", part.MultipartUploadStatus)
	}
	_, err = s3Tester.GetPart(t.Context(), bucket, object, uploadID, 3, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchPart, err)

	// a request without an upload ID is not served as a plain object read
	_, err = s3Tester.Client().GetPart(t.Context(), &service.GetPartInput{
		Bucket:     aws.String(bucket),
		Key:        aws.String(object),
		UploadId:   aws.String(""),
		PartNumber: aws.Int32(1),
	})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// verify the completed object references the upload directory
	obj, err := store.GetObject(bid, object, s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if obj.FileName == nil {
		t.Fatal("expected filename to be set for completed multipart object")
	}

	// verify the upload directory still exists on disk
	uploadDir := filepath.Join(dir, sia.UploadsDirectory, *obj.FileName)
	if _, err := os.Stat(uploadDir); err != nil {
		t.Fatal("expected upload directory to exist on disk:", err)
	}

	// verify GetObject serves the correct data from disk
	data := append(slices.Clone(part1), part2...)
	getObj, err := s3Tester.GetObject(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(getObj.Body)
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(body, data) {
		t.Fatal("data mismatch for completed multipart object")
	}

	// flush the object to Sia, which pins it and releases the on-disk file
	if err := backend.FlushObjects(t.Context()); err != nil {
		t.Fatal(err)
	}

	// verify the object is now on Sia
	obj, err = store.GetObject(bid, object, s3.NoVersion(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if obj.FileName != nil {
		t.Fatal("expected filename to be nil after upload and pin")
	}
	if obj.SiaObject == nil {
		t.Fatal("expected sia object to be set after upload")
	}

	// verify upload directory is removed from disk after upload and pin.
	// Removal can be deferred until the last reader of the upload releases
	// its lock, so poll for the directory to disappear.
	removed := false
	for range 100 {
		if _, err := os.Stat(uploadDir); errors.Is(err, fs.ErrNotExist) {
			removed = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !removed {
		t.Fatal("expected upload directory to be removed after upload and pin")
	}

	// verify GetObject still serves the correct data, now from Sia
	getObj, err = s3Tester.GetObject(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err = io.ReadAll(getObj.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(body, data) {
		t.Fatal("data mismatch after upload to Sia")
	}

	// the part is served from Sia by its offset in the object
	part, body = readPart(uploadID, 2, rnge)
	if string(body) != "multipart" {
		t.Fatal("unexpected", string(body))
	} else if part.MultipartUploadStatus != s3Types.MultipartUploadStatusCompleted {
		t.Fatal("unexpected", part.MultipartUploadStatus)
	}
	part, body = readPart(uploadID, 2, nil)
	if !bytes.Equal(body, part2) {
		t.Fatal("unexpected", string(body))
	} else if aws.ToString(part.ChecksumCRC32) != aws.ToString(up2.ChecksumCRC32) {
		t.Fatal("unexpected", aws.ToString(part.ChecksumCRC32))
	}

	// a second upload to the same key replaces the object and its upload ID
	uploadID2 := createUpload()
	up, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID2, 1, part2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID2, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up.ETag},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.GetPart(t.Context(), bucket, object, uploadID, 2, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)
	part, body = readPart(uploadID2, 1, nil)
	if !bytes.Equal(body, part2) {
		t.Fatal("unexpected", string(body))
	} else if part.MultipartUploadStatus != s3Types.MultipartUploadStatusCompleted {
		t.Fatal("unexpected", part.MultipartUploadStatus)
	}

	// an aborted upload
	uploadID3 := createUpload()
	if _, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID3, 1, part2); err != nil {
		t.Fatal(err)
	}
	part, _ = readPart(uploadID3, 1, nil)
	if part.MultipartUploadStatus != s3Types.MultipartUploadStatusInProgress {
		t.Fatal("unexpected", part.MultipartUploadStatus)
	} else if err := s3Tester.AbortMultipartUpload(t.Context(), bucket, object, uploadID3); err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.GetPart(t.Context(), bucket, object, uploadID3, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// a completion with a gap in its part numbers is readable while active
	// but not once completed
	uploadID4 := createUpload()
	up1, err = s3Tester.UploadPart(t.Context(), bucket, object, uploadID4, 1, part1)
	if err != nil {
		t.Fatal(err)
	}
	up3, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID4, 3, part2)
	if err != nil {
		t.Fatal(err)
	}
	part, body = readPart(uploadID4, 3, nil)
	if !bytes.Equal(body, part2) {
		t.Fatal("unexpected", string(body))
	}
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID4, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(3), ETag: up3.ETag},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s3Tester.GetPart(t.Context(), bucket, object, uploadID4, 3, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)
	_, err = s3Tester.GetPart(t.Context(), bucket, object, uploadID4, 1, nil)
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)
}

// TestGetPartCleanup checks that a part being read is removed, and its disk
// usage released, only once the reader releases it.
func TestGetPartCleanup(t *testing.T) {
	backend, store := testutil.NewBackend(t)
	dir := backend.Dir
	s3Tester := testutil.NewTester(t, testutil.WithBackend(backend))

	const (
		bucket = "cleanup-bucket"
		object = "uploaded"
	)
	if err := s3Tester.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	bid := bucketID(t, store, bucket)

	small := []byte("hello multipart upload")
	assertBuffered := func(want int64) {
		t.Helper()
		if stats, err := backend.UploadStats(t.Context()); err != nil {
			t.Fatal(err)
		} else if stats.BufferUsed != want {
			t.Fatal("unexpected", stats.BufferUsed)
		}
	}
	// the part is read through the backend, since the handler closes its
	// reader before the response reaches the client
	openPart := func(uploadID string, partNumber int32) *s3.GetPartResult {
		t.Helper()
		id, err := s3.ParseUploadID(uploadID)
		if err != nil {
			t.Fatal(err)
		}
		part, err := backend.GetPart(t.Context(), bid, object, id, partNumber, nil)
		if err != nil {
			t.Fatal(err)
		}
		return part
	}
	readAll := func(part *s3.GetPartResult, want []byte) {
		t.Helper()
		body, err := io.ReadAll(part.Body)
		if err != nil {
			t.Fatal(err)
		} else if !bytes.Equal(body, want) {
			t.Fatal("unexpected", string(body))
		} else if err := part.Body.Close(); err != nil {
			t.Fatal(err)
		}
	}
	awaitRemoved := func(path string) {
		t.Helper()
		for range 100 {
			if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("expected", path, "to be removed")
	}

	// an upload aborted while a part is being read keeps the bytes on disk,
	// and charged, until the reader closes
	upload, err := s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID := aws.ToString(upload.UploadId)
	if _, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, small); err != nil {
		t.Fatal(err)
	}
	assertBuffered(int64(len(small)))

	part := openPart(uploadID, 1)
	uploadDir := filepath.Join(dir, sia.UploadsDirectory, uploadID)
	if err := s3Tester.AbortMultipartUpload(t.Context(), bucket, object, uploadID); err != nil {
		t.Fatal(err)
	}
	assertBuffered(int64(len(small)))
	if _, err := os.Stat(uploadDir); err != nil {
		t.Fatal(err)
	}
	readAll(part, small)
	awaitRemoved(uploadDir)
	assertBuffered(0)

	// a completion that drops a part being read keeps that part on disk, and
	// charged, until the reader closes
	upload, err = s3Tester.CreateMultipartUpload(t.Context(), bucket, object, nil)
	if err != nil {
		t.Fatal(err)
	}
	uploadID = aws.ToString(upload.UploadId)
	first := bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize))
	up1, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 1, first)
	if err != nil {
		t.Fatal(err)
	}
	up2, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 2, small)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s3Tester.UploadPart(t.Context(), bucket, object, uploadID, 3, small); err != nil {
		t.Fatal(err)
	}

	part = openPart(uploadID, 3)
	dropped := filepath.Join(dir, sia.UploadsDirectory, uploadID, "3")
	_, err = s3Tester.CompleteMultipartUpload(t.Context(), bucket, object, uploadID, []s3Types.CompletedPart{
		{PartNumber: aws.Int32(1), ETag: up1.ETag},
		{PartNumber: aws.Int32(2), ETag: up2.ETag},
	})
	if err != nil {
		t.Fatal(err)
	}
	assertBuffered(s3.MinUploadPartSize + 2*int64(len(small)))
	if _, err := os.Stat(dropped); err != nil {
		t.Fatal(err)
	}
	readAll(part, small)
	awaitRemoved(dropped)
	assertBuffered(s3.MinUploadPartSize + int64(len(small)))
}

func TestMultipartUploadPartCopy(t *testing.T) {
	dir := t.TempDir()
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	s3Tester := testutil.NewCustomTester(t, dir, store, testutil.NewMemorySDK(), zap.NewNop())

	const (
		bucketSrc = "copy-src"
		bucketDst = "copy-dst"
		objectSrc = "object-src"
		objectDst = "object-dst"
	)

	// create buckets
	if err := s3Tester.CreateBucket(t.Context(), bucketSrc); err != nil {
		t.Fatal(err)
	}
	if err := s3Tester.CreateBucket(t.Context(), bucketDst); err != nil {
		t.Fatal(err)
	}

	// upload source object
	srcData := bytes.Repeat([]byte("a"), int(s3.MinUploadPartSize*2))
	if _, err := s3Tester.PutObject(t.Context(), bucketSrc, objectSrc, bytes.NewReader(srcData), nil); err != nil {
		t.Fatal(err)
	}

	// initiate multipart upload on destination bucket
	mu, err := s3Tester.CreateMultipartUpload(t.Context(), bucketDst, objectDst, nil)
	if err != nil {
		t.Fatal(err)
	} else if mu.UploadId == nil {
		t.Fatal("expected upload id in response")
	}
	uploadID := *mu.UploadId

	// copy a range from the source object into part 1
	rnge := &s3.ObjectRange{
		Start:  s3.MinUploadPartSize / 2,
		Length: s3.MinUploadPartSize,
	}
	res, err := s3Tester.UploadPartCopy(t.Context(), bucketSrc, objectSrc, bucketDst, objectDst, uploadID, testutil.UploadPartCopyOptions{PartNumber: 1, Range: rnge})
	if err != nil {
		t.Fatal(err)
	} else if res.CopyPartResult == nil || res.CopyPartResult.ETag == nil {
		t.Fatal("expected CopyPartResult in response")
	}

	// assert ETag matches the copied data
	expectedData := srcData[rnge.Start : rnge.Start+rnge.Length]
	expectedMD5 := md5.Sum(expectedData)
	if got := *res.CopyPartResult.ETag; got != s3.FormatETag(expectedMD5[:], 0) {
		t.Fatalf("expected ETag %q, got %q", s3.FormatETag(expectedMD5[:], 0), got)
	}

	// verify part is written to disk with the expected contents
	partDir := filepath.Join(dir, sia.UploadsDirectory, uploadID, "1")
	entries, err := os.ReadDir(partDir)
	if err != nil {
		t.Fatalf("failed to read part directory: %v", err)
	} else if len(entries) != 1 {
		t.Fatalf("expected 1 part file in directory, got %d", len(entries))
	} else if !strings.HasSuffix(entries[0].Name(), ".part") {
		t.Fatalf("expected part file to have .part suffix, got %q", entries[0].Name())
	}
	partData, err := os.ReadFile(filepath.Join(partDir, entries[0].Name()))
	if err != nil {
		t.Fatalf("failed to read part file: %v", err)
	}
	if !bytes.Equal(partData, expectedData) {
		t.Fatalf("unexpected part data")
	}

	// assert [s3errs.ErrNoSuchBucket] is returned for missing bucket
	_, err = s3Tester.UploadPartCopy(t.Context(), "missing-bucket", objectSrc, bucketDst, objectDst, uploadID, testutil.UploadPartCopyOptions{PartNumber: 1, Range: rnge})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchBucket, err)

	// assert [s3errs.ErrNoSuchKey] is returned for missing source object
	_, err = s3Tester.UploadPartCopy(t.Context(), bucketSrc, "missing-object", bucketDst, objectDst, uploadID, testutil.UploadPartCopyOptions{PartNumber: 1, Range: rnge})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchKey, err)

	// assert [s3errs.ErrNoSuchUpload] is returned for invalid upload id
	_, err = s3Tester.UploadPartCopy(t.Context(), bucketSrc, objectSrc, bucketDst, objectDst, "nonexistent-upload", testutil.UploadPartCopyOptions{PartNumber: 1, Range: rnge})
	testutil.AssertS3Error(t, s3errs.ErrNoSuchUpload, err)

	// assert [s3errs.ErrInvalidRange] is returned for out-of-bounds range
	_, err = s3Tester.UploadPartCopy(t.Context(), bucketSrc, objectSrc, bucketDst, objectDst, uploadID, testutil.UploadPartCopyOptions{
		PartNumber: 1,
		Range: &s3.ObjectRange{
			Start:  int64(len(srcData)) - 1,
			Length: 2,
		},
	})
	testutil.AssertS3Error(t, s3errs.ErrInvalidRange, err)

	// assert [s3errs.ErrEntityTooLarge] is returned for oversized range
	if _, _, err := store.PutObject(bucketID(t, store, bucketSrc), objectSrc, objects.PutOptions{Length: s3.MaxUploadPartSize + 1, FileName: new(string)}); err != nil {
		t.Fatal(err)
	}
	mu, err = s3Tester.CreateMultipartUpload(t.Context(), bucketDst, objectDst, nil)
	if err != nil {
		t.Fatal(err)
	} else if mu.UploadId == nil {
		t.Fatal("expected upload id in response")
	}
	_, err = s3Tester.UploadPartCopy(t.Context(), bucketSrc, objectSrc, bucketDst, objectDst, *mu.UploadId, testutil.UploadPartCopyOptions{
		PartNumber: 1,
		Range: &s3.ObjectRange{
			Start:  0,
			Length: s3.MaxUploadPartSize + 1,
		},
	})
	testutil.AssertS3Error(t, s3errs.ErrEntityTooLarge, err)
}
