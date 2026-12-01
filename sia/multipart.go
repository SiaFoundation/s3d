package sia

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia/objects"
	"lukechampine.com/frand"
)

func randPartName() string {
	var uuid [8]byte
	frand.Read(uuid[:])
	return fmt.Sprintf("%x.part", uuid[:])
}

func randObjectName() string {
	var uuid [8]byte
	frand.Read(uuid[:])
	return fmt.Sprintf("%x.obj", uuid[:])
}

func (s *Sia) multipartUploadPath(uploadID string) string {
	return filepath.Join(s.directory, UploadsDirectory, uploadID)
}

func (s *Sia) createMultipartUploadDir(uploadID string) (string, error) {
	uploadDir := s.multipartUploadPath(uploadID)
	if err := os.Mkdir(uploadDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create upload directory: %w", err)
	} else if err := syncDir(s.uploadDir()); err != nil {
		_ = os.RemoveAll(uploadDir)
		return "", fmt.Errorf("failed to sync upload directory: %w", err)
	}
	return uploadDir, nil
}

func (s *Sia) multipartPartPath(uploadID s3.UploadID, partNumber int) string {
	return filepath.Join(s.multipartUploadPath(uploadID.String()), fmt.Sprintf("%d", partNumber))
}

func (s *Sia) ensureMultipartPartDir(uploadID s3.UploadID, partNumber int) (string, error) {
	partDir := s.multipartPartPath(uploadID, partNumber)
	if err := os.Mkdir(partDir, 0700); err != nil && !os.IsExist(err) {
		return "", fmt.Errorf("failed to create part directory: %w", err)
	} else if err := syncDir(s.multipartUploadPath(uploadID.String())); err != nil {
		return "", fmt.Errorf("failed to sync upload directory: %w", err)
	}
	return partDir, nil
}

// CreateMultipartUpload creates a new multipart upload.
func (s *Sia) CreateMultipartUpload(ctx context.Context, bucket s3.BucketID, object string, opts s3.CreateMultipartUploadOptions) (*s3.CreateMultipartUploadResult, error) {
	// create multipart upload directory
	uploadID := s3.NewUploadID()
	uploadDir, err := s.createMultipartUploadDir(uploadID.String())
	if err != nil {
		return nil, err
	}

	// create multipart upload in the database
	checksum := objects.MultipartChecksum{Algorithm: opts.ChecksumAlgorithm, Type: opts.ChecksumType}
	if err := s.store.CreateMultipartUpload(bucket, object, uploadID, opts.Meta, opts.Tags, opts.ObjectLock, checksum); err != nil {
		s.cleanupOrphan(uploadDir, 0)
		return nil, fmt.Errorf("failed to create multipart upload: %w", err)
	}

	return &s3.CreateMultipartUploadResult{UploadID: uploadID}, nil
}

// ListMultipartUploads lists in-progress multipart uploads.
func (s *Sia) ListMultipartUploads(ctx context.Context, bucket s3.BucketID, opts s3.ListMultipartUploadsOptions, page s3.ListMultipartUploadsPage) (*s3.ListMultipartUploadsResult, error) {
	prefix := s3.Prefix{
		HasPrefix:    opts.Prefix != "",
		Prefix:       opts.Prefix,
		HasDelimiter: opts.Delimiter != "",
		Delimiter:    opts.Delimiter,
	}

	return s.store.ListMultipartUploads(bucket, prefix, page)
}

// AbortMultipartUpload aborts a multipart upload.
func (s *Sia) AbortMultipartUpload(ctx context.Context, bucket s3.BucketID, object string, uploadID s3.UploadID) error {
	// abort the multipart upload in the database
	size, err := s.store.AbortMultipartUpload(bucket, object, uploadID)
	if err != nil {
		return fmt.Errorf("failed to abort multipart upload: %w", err)
	}

	// remove multipart upload directory and release disk usage
	s.cleanupOrphan(s.multipartUploadPath(uploadID.String()), size)

	return nil
}

// UploadPart uploads a single multipart part.
func (s *Sia) UploadPart(ctx context.Context, bucket s3.BucketID, object string, uploadID s3.UploadID, r io.Reader, opts s3.UploadPartOptions) (_ *s3.UploadPartResult, err error) {
	// fail fast if the bucket or the upload is unknown before streaming the
	// body to disk
	upload, err := s.store.MultipartUploadChecksum(bucket, object, uploadID)
	if err != nil {
		return nil, err
	}

	// a part checksum has to use the upload's algorithm. A part without one
	// has it computed in the upload's algorithm, which S3 would refuse on a
	// composite upload but s3d allows
	if upload.Algorithm != "" && opts.Checksum != nil {
		algorithm, ok := s3.ChecksumAlgorithmFromSuffix(opts.Checksum.Algorithm)
		if !ok || algorithm != upload.Algorithm {
			return nil, s3errs.ErrInvalidRequest.WithDescription(fmt.Sprintf("Checksum Type mismatch occurred, expected checksum Type: %s, actual checksum Type: %s", strings.ToLower(string(upload.Algorithm)), strings.ToLower(opts.Checksum.Algorithm)))
		}
	}

	// track the request before reserving disk space so a request blocked
	// by the disk usage limit still counts as active
	r, ingressDone := s.transfer.trackIngress(r)
	defer ingressDone()

	// allow exceeding the limit once any part has been stored so
	// concurrent parts of the same upload can complete
	allowExcess := func() (bool, error) {
		return s.store.HasMultipartUpload(bucket, object, uploadID)
	}
	if err := s.addDiskUsage(ctx, opts.ContentLength, allowExcess); err != nil {
		return nil, err
	}

	var partPath string
	defer func() {
		if err != nil {
			s.cleanupOrphan(partPath, opts.ContentLength)
		}
	}()

	// create part directory
	partDir, err := s.ensureMultipartPartDir(uploadID, opts.PartNumber)
	if errors.Is(err, os.ErrNotExist) {
		return nil, s3errs.ErrNoSuchUpload
	} else if err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("failed to create part directory: %w", err)
	}

	// create part file
	partPath = filepath.Join(partDir, randPartName())
	partFile, err := os.Create(partPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create part file: %w", err)
	}
	defer partFile.Close()

	// prepare writers
	md5Hash := md5.New()
	writers := []io.Writer{partFile, md5Hash}

	var sha256Hash hash.Hash
	if opts.ContentSHA256 != nil {
		sha256Hash = sha256.New()
		writers = append(writers, sha256Hash)
	}

	// hash with the upload's algorithm, else the one the request names
	checksumHash, err := newUploadHash(upload)
	if err != nil {
		return nil, err
	}
	checksumAlgorithm := upload.Algorithm.HeaderSuffix()
	if checksumHash == nil && opts.Checksum != nil {
		checksumHash = opts.Checksum.NewHash()
		if checksumHash == nil {
			return nil, s3errs.ErrInvalidRequest
		}
		checksumAlgorithm = opts.Checksum.Algorithm
	}
	if checksumHash != nil {
		writers = append(writers, checksumHash)
	}

	// copy data and validate size
	contentLength, err := io.Copy(io.MultiWriter(writers...), io.LimitReader(r, s3.MaxUploadPartSize+1))
	if err != nil {
		return nil, err
	} else if contentLength != opts.ContentLength {
		return nil, s3errs.ErrIncompleteBody
	} else if contentLength > s3.MaxUploadPartSize {
		return nil, s3errs.ErrEntityTooLarge
	}

	// validate hash digests
	var contentMD5 [16]byte
	copy(contentMD5[:], md5Hash.Sum(nil))
	if opts.ContentMD5 != nil && *opts.ContentMD5 != contentMD5 {
		return nil, s3errs.ErrBadDigest
	}

	var contentSHA256 *[32]byte
	if opts.ContentSHA256 != nil {
		contentSHA256 = new([32]byte)
		copy(contentSHA256[:], sha256Hash.Sum(nil))
		if *opts.ContentSHA256 != *contentSHA256 {
			return nil, s3errs.ErrBadDigest
		}
	}

	// only an upload with an algorithm stores the part's digest
	var storedChecksum []byte
	var checksum *s3.RequestChecksum
	if checksumHash != nil {
		checksum = &s3.RequestChecksum{Algorithm: checksumAlgorithm, Sum: checksumHash.Sum(nil)}
		if opts.Checksum != nil && opts.Checksum.Sum != nil && !bytes.Equal(checksum.Sum, opts.Checksum.Sum) {
			return nil, s3errs.ErrBadDigest
		}
		if upload.Algorithm != "" {
			storedChecksum = checksum.Sum
		}
	}

	// sync part file
	if err := partFile.Sync(); err != nil {
		return nil, fmt.Errorf("failed to sync part file: %w", err)
	}

	// sync parent directory
	if err := syncDir(partDir); errors.Is(err, os.ErrNotExist) {
		return nil, s3errs.ErrNoSuchUpload
	} else if err != nil {
		return nil, fmt.Errorf("failed to sync part directory: %w", err)
	}

	// add multipart part to the database
	previous, prevSize, err := s.store.AddMultipartPart(bucket, object, uploadID, filepath.Base(partPath), opts.PartNumber, contentMD5, contentLength, storedChecksum)
	if err != nil {
		return nil, fmt.Errorf("failed to add part: %w", err)
	}
	if previous != "" {
		s.cleanupOrphan(filepath.Join(partDir, previous), prevSize)
	} else {
		s.releaseDiskUsage(0)
	}

	return &s3.UploadPartResult{ContentMD5: contentMD5, Checksum: checksum}, nil
}

// UploadPartCopy uploads a part by copying data from an existing object.
func (s *Sia) UploadPartCopy(ctx context.Context, srcBucket s3.BucketID, srcObject string, srcVersion s3.VersionRequest, dstBucket s3.BucketID, dstObject string, uploadID s3.UploadID, opts s3.UploadPartCopyOptions) (_ *s3.UploadPartCopyResult, err error) {
	// fetch source object metadata (the requested version, or the current
	// version when unspecified). The source is resolved first so a bad copy
	// source is reported as such rather than as a missing upload.
	obj, err := s.store.GetObject(srcBucket, srcObject, srcVersion, nil)
	if err != nil {
		return nil, s3.CopySourceError{Err: err}
	}
	if err := opts.SourcePreconditions.CheckCopySource(obj.Attrs(), srcVersion); err != nil {
		return nil, s3.CopySourceError{Err: err}
	}

	// the copied source version, reported only for a versioned source bucket
	var srcVersionWire string
	if obj.Versioned {
		srcVersionWire = s3.FormatVersion(obj.VersionID)
	}

	// resolve the requested range against the source object
	objRange, err := opts.Range.Range(obj.Length)
	if err != nil {
		return nil, err
	} else if objRange.Length > s3.MaxUploadPartSize {
		return nil, s3errs.ErrEntityTooLarge
	}

	// read the upload's checksum, which fails when the upload is unknown
	upload, err := s.store.MultipartUploadChecksum(dstBucket, dstObject, uploadID)
	if err != nil {
		return nil, err
	}

	// allow exceeding the limit once any part has been stored so concurrent
	// parts of the same upload can complete. addDiskUsage re-evaluates this
	// while it waits, so it must re-read rather than reuse the check above.
	allowExcess := func() (bool, error) {
		return s.store.HasMultipartUpload(dstBucket, dstObject, uploadID)
	}
	if err := s.addDiskUsage(ctx, objRange.Length, allowExcess); err != nil {
		return nil, err
	}
	var partPath string
	defer func() {
		if err != nil {
			s.cleanupOrphan(partPath, objRange.Length)
		}
	}()

	// open a reader for the requested range of the source object
	var src io.ReadCloser
	if obj.FileName != nil {
		src, err = s.openUpload(srcBucket, srcObject, obj.VersionID, obj.FileName, obj.IsMultipart(), &objRange)
		if err != nil {
			return nil, fmt.Errorf("failed to open source upload: %w", err)
		}
	} else {
		if obj.SiaObject == nil {
			return nil, fmt.Errorf("object missing metadata")
		}
		pinnedObj, err := s.sdk.UnsealObject(obj.SiaObject.Sealed)
		if err != nil {
			return nil, fmt.Errorf("failed to unseal object: %w", err)
		}
		src, err = s.sdk.Download(ctx, pinnedObj, &objRange)
		if err != nil {
			return nil, fmt.Errorf("failed to download source object: %w", err)
		}
	}
	defer src.Close()

	// create part directory
	partDir, err := s.ensureMultipartPartDir(uploadID, opts.PartNumber)
	if errors.Is(err, os.ErrNotExist) {
		return nil, s3errs.ErrNoSuchUpload
	} else if err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("failed to create part directory: %w", err)
	}

	// create part file
	partPath = filepath.Join(partDir, randPartName())
	partFile, err := os.Create(partPath)
	if err != nil {
		return nil, fmt.Errorf("failed to create part file: %w", err)
	}
	defer partFile.Close()

	// copy the requested range to the part file
	md5Hash := md5.New()
	writers := []io.Writer{partFile, md5Hash}

	uploadHash, err := newUploadHash(upload)
	if err != nil {
		return nil, err
	} else if uploadHash != nil {
		writers = append(writers, uploadHash)
	}

	contentLength, err := io.Copy(io.MultiWriter(writers...), io.LimitReader(src, objRange.Length))
	if err != nil {
		return nil, fmt.Errorf("failed to copy source data: %w", err)
	}
	if contentLength != objRange.Length {
		return nil, s3errs.ErrInvalidRange
	}

	var contentMD5 [16]byte
	copy(contentMD5[:], md5Hash.Sum(nil))

	var storedChecksum []byte
	var checksum *s3.RequestChecksum
	if uploadHash != nil {
		storedChecksum = uploadHash.Sum(nil)
		checksum = &s3.RequestChecksum{Algorithm: upload.Algorithm.HeaderSuffix(), Sum: storedChecksum}
	}

	// sync part file
	if err := partFile.Sync(); err != nil {
		return nil, fmt.Errorf("failed to sync part file: %w", err)
	}

	// sync parent directory
	if err := syncDir(partDir); errors.Is(err, os.ErrNotExist) {
		return nil, s3errs.ErrNoSuchUpload
	} else if err != nil {
		return nil, fmt.Errorf("failed to sync part directory: %w", err)
	}

	// add multipart part to the database
	previous, prevSize, err := s.store.AddMultipartPart(dstBucket, dstObject, uploadID, filepath.Base(partPath), opts.PartNumber, contentMD5, contentLength, storedChecksum)
	if err != nil {
		return nil, fmt.Errorf("failed to add part: %w", err)
	}
	if previous != "" {
		s.cleanupOrphan(filepath.Join(partDir, previous), prevSize)
	} else {
		s.releaseDiskUsage(0)
	}

	return &s3.UploadPartCopyResult{
		ContentMD5:      contentMD5,
		LastModified:    obj.LastModified,
		SourceVersionID: srcVersionWire,
		Checksum:        checksum,
	}, nil
}

// ListParts lists uploaded parts for a multipart upload.
func (s *Sia) ListParts(ctx context.Context, bucket s3.BucketID, object string, uploadID s3.UploadID, page s3.ListPartsPage) (*s3.ListPartsResult, error) {
	return s.store.ListParts(bucket, object, uploadID, page.PartNumberMarker, page.MaxParts)
}

// HeadUpload returns the state a part read of the upload is authorized
// against.
func (s *Sia) HeadUpload(ctx context.Context, bucket s3.BucketID, object string, uploadID s3.UploadID) (*s3.UploadState, error) {
	upload, err := s.store.MultipartUpload(bucket, object, uploadID)
	if err != nil {
		return nil, err
	}
	state := uploadState(upload)
	return &state, nil
}

// GetPart reads the part a multipart upload ID and part number address, from
// disk while the upload or the version it completed into is buffered there
// and from Sia once the version is pinned.
func (s *Sia) GetPart(ctx context.Context, bucket s3.BucketID, object string, uploadID s3.UploadID, partNumber int32, requested *s3.ObjectRangeRequest) (*s3.GetPartResult, error) {
	part, err := s.store.GetPart(bucket, object, uploadID, int(partNumber))
	if err != nil {
		return nil, err
	}
	rnge, err := requested.Range(part.Size)
	if err != nil {
		return nil, err
	}

	var body io.ReadCloser
	if part.Directory != nil {
		body, err = s.openPart(*part.Directory, part.Part, !part.Completed, rnge)
		if errors.Is(err, fs.ErrNotExist) {
			// the file was replaced or pinned between the lookup and the open,
			// so resolve the same upload again
			part, err = s.store.GetPart(bucket, object, uploadID, int(partNumber))
			if err != nil {
				return nil, err
			} else if rnge, err = requested.Range(part.Size); err != nil {
				return nil, err
			} else if part.Directory != nil {
				body, err = s.openPart(*part.Directory, part.Part, !part.Completed, rnge)
			}
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("failed to open part file: %w", err)
		}
	}
	if body == nil {
		if part.SiaObject == nil {
			return nil, fmt.Errorf("part cannot be found on disk or on Sia")
		}
		siaObj, err := s.sdk.UnsealObject(part.SiaObject.Sealed)
		if err != nil {
			return nil, fmt.Errorf("failed to unseal object: %w", err)
		}
		objRange := s3.ObjectRange{Start: part.Offset, Length: part.Size}
		if rnge != nil {
			objRange = s3.ObjectRange{Start: part.Offset + rnge.Start, Length: rnge.Length}
		}
		if objRange.Length == 0 {
			body = io.NopCloser(bytes.NewReader(nil))
		} else if body, err = s.sdk.Download(ctx, siaObj, &objRange); err != nil {
			return nil, fmt.Errorf("failed to download part: %w", err)
		}
	}

	return partResult(part, rnge, body), nil
}

// partResult is the stored part as the S3 API reports it.
func partResult(part *objects.MultipartPart, rnge *s3.ObjectRange, body io.ReadCloser) *s3.GetPartResult {
	res := &s3.GetPartResult{
		UploadState: uploadState(&part.MultipartUpload),
		Body:        body,
		ContentMD5:  part.ContentMD5,
		Range:       rnge,
		Size:        part.Size,
	}
	if part.ChecksumAlgorithm != "" && part.Checksum != nil {
		res.Checksum = &s3.RequestChecksum{Algorithm: part.ChecksumAlgorithm.HeaderSuffix(), Sum: part.Checksum}
	}
	return res
}

// uploadState is the stored upload as the S3 API authorizes against it.
func uploadState(upload *objects.MultipartUpload) s3.UploadState {
	return s3.UploadState{
		Completed:         upload.Completed,
		VersioningEnabled: upload.VersioningEnabled,
		Versioned:         upload.Versioned,
		VersionID:         upload.VersionID,
		Tags:              upload.Tags,
	}
}

// openPart opens the part file under the upload directory and holds the
// directory, and for an active upload the part's own directory and file,
// against removal until the reader is closed.
func (s *Sia) openPart(directory string, part objects.Part, active bool, r *s3.ObjectRange) (_ io.ReadCloser, err error) {
	uploadPath := filepath.Join(s.uploadDir(), directory)
	numberPath := filepath.Join(uploadPath, fmt.Sprintf("%d", part.PartNumber))
	partPath := filepath.Join(numberPath, part.Filename)
	unlock := s.lockUpload(uploadPath)
	if active {
		// a replacement removes the file and a completion that drops the part
		// removes its directory, so both are held for the reader
		unlocks := []func(){s.lockUpload(partPath), s.lockUpload(numberPath), unlock}
		unlock = func() {
			for _, u := range unlocks {
				u()
			}
		}
	}
	defer func() {
		if err != nil {
			unlock()
		}
	}()

	f, err := os.Open(partPath)
	if err != nil {
		return nil, err
	}
	var reader io.Reader = f
	if r != nil {
		if _, err := f.Seek(r.Start, io.SeekStart); err != nil {
			f.Close()
			return nil, err
		}
		reader = io.LimitReader(f, r.Length)
	}
	return &lockedUploadReader{Reader: reader, c: f, unlock: unlock}, nil
}

// CompleteMultipartUpload completes a multipart upload.
func (s *Sia) CompleteMultipartUpload(ctx context.Context, bucket s3.BucketID, object string, uploadID s3.UploadID, parts []s3.CompleteMultipartPart, opts s3.CompleteMultipartUploadOptions) (*s3.CompleteMultipartUploadResult, error) {
	// get multipart upload
	upload, uploaded, err := s.store.MultipartParts(bucket, object, uploadID)
	if err != nil {
		return nil, err
	}

	// build map of uploaded parts
	lookup := make(map[int]objects.Part)
	for _, part := range uploaded {
		lookup[part.PartNumber] = part
	}

	// validate parts
	completed := make([]objects.Part, len(parts))
	for i, p := range parts {
		part, ok := lookup[p.PartNumber]
		if !ok {
			return nil, s3errs.ErrInvalidPart
		}
		if s3.ParseETag(p.ETag) != part.ContentMD5 {
			return nil, s3errs.ErrInvalidPart
		}
		if err := checkPartChecksum(upload, p, part); err != nil {
			return nil, err
		}
		lastPart := i == len(parts)-1
		if !lastPart && part.Size < s3.MinUploadPartSize {
			return nil, s3errs.ErrEntityTooSmall
		}
		completed[i] = part
	}

	// validate part numbers are in ascending order
	for i := 1; i < len(parts); i++ {
		if parts[i].PartNumber <= parts[i-1].PartNumber {
			return nil, s3errs.ErrInvalidPartOrder
		}
	}

	// assert the upload directory exists
	uploadDir := s.multipartUploadPath(uploadID.String())
	if _, err := os.Stat(uploadDir); err != nil {
		return nil, fmt.Errorf("failed to stat upload directory: %w", err)
	}

	// compute final content MD5
	hash := md5.New()
	for _, part := range completed {
		hash.Write(part.ContentMD5[:])
	}
	var contentMD5 [16]byte
	copy(contentMD5[:], hash.Sum(nil))

	// compute final content length
	var contentLength int64
	for _, part := range completed {
		contentLength += int64(part.Size)
	}

	// compute the object's additional checksum and check it against the one
	// the client expects
	var checksum *s3.ObjectChecksum
	if upload.Algorithm != "" {
		value, err := objectChecksumValue(upload, completed)
		if err != nil {
			return nil, err
		}
		checksum = &s3.ObjectChecksum{Algorithm: upload.Algorithm, Type: upload.Type, Value: value}
		digest, _, _ := strings.Cut(value, "-")

		switch {
		case opts.ChecksumType != "" && opts.ChecksumType != upload.Type:
			return nil, s3errs.ErrBadDigest
		case opts.ChecksumValue != "" && opts.ChecksumAlgorithm != upload.Algorithm:
			return nil, s3errs.ErrBadDigest
		case opts.ChecksumValue != "" && opts.ChecksumValue != digest:
			return nil, s3errs.ErrBadDigest
		case opts.ChecksumPartCount != nil && (upload.Type != s3.ChecksumTypeComposite || *opts.ChecksumPartCount != uint(len(completed))):
			return nil, s3errs.ErrBadDigest
		}
	} else if opts.ChecksumValue != "" || opts.ChecksumType != "" {
		return nil, s3errs.ErrInvalidRequest
	}
	if opts.ObjectSize != nil && *opts.ObjectSize != contentLength {
		return nil, s3errs.ErrInvalidRequest
	}

	// complete the multipart upload in the database
	versionID, orphan, dropped, err := s.store.CompleteMultipartUpload(bucket, object, uploadID, completed, checksum, opts.Preconditions)
	if err != nil {
		return nil, fmt.Errorf("failed to complete multipart upload in store: %w", err)
	}
	s.cleanupOrphanFile(orphan)
	for _, part := range dropped {
		s.cleanupOrphan(s.multipartPartPath(uploadID, part.PartNumber), part.Size)
	}

	// calculate ETag
	etag := s3.FormatETag(contentMD5[:], len(completed))

	return &s3.CompleteMultipartUploadResult{
		ETag:       etag,
		ContentMD5: contentMD5,
		VersionID:  versionID,
		Checksum:   checksum,
	}, nil
}

// checkPartChecksum compares the checksum a completion request names for a part
// against the digest the part was stored with. A request that names none is
// accepted whatever the upload's type. One that names an algorithm other than
// the upload's wraps [s3errs.ErrInvalidRequest], which covers an upload created
// without an algorithm, since its parts carry no digest.
func checkPartChecksum(upload objects.MultipartChecksum, requested s3.CompleteMultipartPart, part objects.Part) error {
	algorithm, value, err := requested.Value()
	switch {
	case err != nil:
		return err
	case algorithm == "":
		return nil
	case algorithm != upload.Algorithm:
		return s3errs.ErrInvalidRequest
	}

	// S3 reports a part whose checksum differs as it reports one whose ETag
	// differs
	sum, err := base64.StdEncoding.DecodeString(value)
	if err != nil || !bytes.Equal(sum, part.Checksum) {
		return s3errs.ErrInvalidPart
	}
	return nil
}

// objectChecksumValue returns the value the upload's algorithm takes over the
// completed parts, a composite one carrying its part count suffix.
func objectChecksumValue(upload objects.MultipartChecksum, completed []objects.Part) (string, error) {
	partChecksums := make([]s3.PartChecksum, len(completed))
	for i, part := range completed {
		partChecksums[i] = s3.PartChecksum{Sum: part.Checksum, Length: part.Size}
	}

	switch upload.Type {
	case s3.ChecksumTypeComposite:
		return s3.CompositeChecksum(upload.Algorithm, partChecksums)
	case s3.ChecksumTypeFullObject:
		sum, err := s3.CombineChecksums(upload.Algorithm, partChecksums)
		if err != nil {
			return "", err
		}
		return base64.StdEncoding.EncodeToString(sum), nil
	default:
		return "", fmt.Errorf("cannot compute a %s %s checksum: %w", upload.Type, upload.Algorithm, s3errs.ErrInvalidRequest)
	}
}

// newUploadHash returns a hash of the upload's algorithm, nil when the upload
// has none.
func newUploadHash(upload objects.MultipartChecksum) (hash.Hash, error) {
	if upload.Algorithm == "" {
		return nil, nil
	}
	h := upload.Algorithm.NewHash()
	if h == nil {
		return nil, fmt.Errorf("cannot hash %q: %w", upload.Algorithm, s3errs.ErrInvalidRequest)
	}
	return h, nil
}

func syncDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	// windows does not support fsync on directories
	if runtime.GOOS == "windows" {
		return dir.Close()
	}
	return errors.Join(dir.Sync(), dir.Close())
}
