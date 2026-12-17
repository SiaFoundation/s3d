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
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia/objects"
	"github.com/aws/aws-sdk-go-v2/aws"
	"go.uber.org/zap"
)

var errUploadVanished = errors.New("pending upload file vanished")

func (s *Sia) nextDiskSpacePoll() *diskSpacePoll {
	s.diskUsageMu.Lock()
	defer s.diskUsageMu.Unlock()
	if s.spacePoll == nil {
		poll := &diskSpacePoll{ready: make(chan struct{})}
		s.spacePoll = poll
		time.AfterFunc(diskSpacePollInterval, func() {
			s.diskUsageMu.Lock()
			read := s.diskSpace
			s.diskUsageMu.Unlock()
			poll.free, poll.capacity, poll.err = read(s.uploadDir())
			s.diskUsageMu.Lock()
			defer s.diskUsageMu.Unlock()
			s.spacePoll = nil
			close(poll.ready)
		})
	}
	return s.spacePoll
}

func (s *Sia) addDiskUsage(ctx context.Context, size int64, declared bool, ownUsage func() (uint64, error)) error {
	if size <= 0 {
		return nil
	}
	required := uint64(size) + diskFreeMargin
	wait, cancel := context.WithTimeout(ctx, s.diskUsageTimeout)
	var waiting bool
	defer func() {
		cancel()
		if waiting {
			s.setDiskShortfall(wait, 0, false)
		}
	}()

	var poll *diskSpacePoll
	var pollWake chan struct{}
	var final bool
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.diskUsageMu.Lock()
		wake := s.diskUsageWake
		read := s.diskSpace
		s.diskUsageMu.Unlock()

		var free uint64
		var capacity uint64
		var err error
		if poll != nil && pollWake == wake && !final {
			free, capacity, err = poll.free, poll.capacity, poll.err
		} else {
			poll = nil
			free, capacity, err = read(s.uploadDir())
		}
		if err != nil {
			return fmt.Errorf("%w: failed to read disk space: %w", s3errs.ErrSlowDown, err)
		} else if declared && capacity != 0 && required > capacity {
			return s3errs.ErrEntityTooLarge
		}

		var missing uint64
		if capacity != 0 && free < required {
			missing = required - free
		}
		reserved, shortfall, err := s.tryReserveDiskUsage(wake, uint64(size), missing, ownUsage)
		if err != nil || reserved {
			return err
		} else if err := ctx.Err(); err != nil {
			return err
		} else if final {
			return s3errs.ErrSlowDown
		} else if wait.Err() != nil {
			final = true
			continue
		}

		if shortfall != 0 {
			waiting = true
			if capacity != 0 && required > capacity {
				shortfall = 0
			}
			s.setDiskShortfall(wait, shortfall, poll == nil)
		}

		var ready <-chan struct{}
		if missing > 0 {
			poll = s.nextDiskSpacePoll()
			pollWake = wake
			ready = poll.ready
		}
		select {
		case <-wait.Done():
			final = true
		case <-wake:
			poll = nil
		case <-ready:
		}
	}
}

func (s *Sia) setDiskShortfall(wait context.Context, shortfall uint64, wake bool) {
	s.diskUsageMu.Lock()
	defer s.diskUsageMu.Unlock()
	if shortfall == 0 {
		delete(s.diskShortfalls, wait)
		return
	}
	if s.diskShortfalls == nil {
		s.diskShortfalls = make(map[context.Context]uint64)
	}
	previous := s.diskShortfalls[wait]
	s.diskShortfalls[wait] = shortfall
	if shortfall <= s.diskUsage && (wake || shortfall != previous) {
		s.wakeUploadLoop()
	}
}

func (s *Sia) tryReserveDiskUsage(wake chan struct{}, size, shortfall uint64, ownUsage func() (uint64, error)) (bool, uint64, error) {
	limitShortfall := func() uint64 {
		if s.diskUsageLimit == 0 || s.diskUsage < s.diskUsageLimit {
			return 0
		}
		return s.diskUsage - s.diskUsageLimit + 1
	}

	s.diskUsageMu.Lock()
	over := limitShortfall()
	if ownUsage != nil && over > shortfall {
		s.diskUsageMu.Unlock()
		own, err := ownUsage()
		if err != nil {
			return false, 0, err
		}
		s.diskUsageMu.Lock()
		if wake != s.diskUsageWake {
			s.diskUsageMu.Unlock()
			return false, 0, nil
		}
		over = limitShortfall()
		over -= min(over, own)
	}
	defer s.diskUsageMu.Unlock()
	shortfall = max(shortfall, over)
	if shortfall != 0 {
		return false, shortfall, nil
	}
	s.diskUsage += size
	return true, 0, nil
}

// releaseDiskUsage releases size bytes previously recorded by addDiskUsage.
// Passing 0 wakes blocked waiters without releasing any space.
func (s *Sia) releaseDiskUsage(size int64) {
	s.diskUsageMu.Lock()
	defer s.diskUsageMu.Unlock()
	if size > 0 {
		if uint64(size) > s.diskUsage {
			s.logger.Warn("disk usage release exceeds tracked amount; resetting to 0",
				zap.Int64("size", size),
				zap.Uint64("diskUsage", s.diskUsage))
			s.diskUsage = 0
		} else {
			s.diskUsage -= uint64(size)
		}
	}
	close(s.diskUsageWake)
	s.diskUsageWake = make(chan struct{})
}

// bufferUsage returns the bytes currently held on disk in the uploads
// directory and the configured limit. A zero limit means unlimited.
func (s *Sia) bufferUsage() (used, limit int64) {
	s.diskUsageMu.Lock()
	defer s.diskUsageMu.Unlock()
	return int64(s.diskUsage), int64(s.diskUsageLimit)
}

type (
	diskSpacePoll struct {
		ready    chan struct{}
		free     uint64
		capacity uint64
		err      error
	}

	lockedUpload struct {
		deleted  bool
		refCount int
		// size is the disk usage released with the deferred removal.
		size int64
	}

	lockedUploadReader struct {
		io.Reader
		c      io.Closer
		unlock func()
	}
)

func (lr *lockedUploadReader) Close() error {
	err := lr.c.Close()
	lr.unlock()
	return err
}

func (lr *lockedUploadReader) WriteTo(w io.Writer) (int64, error) {
	return io.Copy(w, lr.Reader)
}

func (s *Sia) uploadDir() string {
	return filepath.Join(s.directory, UploadsDirectory)
}

func (s *Sia) lockUpload(path string) func() {
	s.lockedUploadsMu.Lock()
	defer s.lockedUploadsMu.Unlock()

	lu, ok := s.lockedUploads[path]
	if !ok {
		lu = &lockedUpload{}
		s.lockedUploads[path] = lu
	}
	lu.refCount++

	return func() {
		s.lockedUploadsMu.Lock()
		defer s.lockedUploadsMu.Unlock()

		lu.refCount--
		if lu.refCount <= 0 {
			_, locked := s.lockedUploads[path]
			if !locked {
				panic(fmt.Sprintf("unlock called for path %s that is not locked", path))
			}
			delete(s.lockedUploads, path)
			if lu.deleted {
				if err := os.RemoveAll(path); err != nil {
					s.logger.Error("failed to remove upload upon unlock",
						zap.String("path", path),
						zap.Error(err))
				}
				s.releaseDiskUsage(lu.size)
			}
		}
	}
}

// openUpload opens the pending upload file, or the part files of a pending
// multipart object, for reading. A multipart object without parts is reported
// as [os.ErrNotExist].
func (s *Sia) openUpload(filename *string, multipart bool, parts []objects.Part, r *s3.ObjectRange) (_ io.ReadCloser, err error) {
	if filename == nil || (multipart && len(parts) == 0) {
		return nil, os.ErrNotExist
	}
	uploadPath := filepath.Join(s.uploadDir(), *filename)
	unlock := s.lockUpload(uploadPath)
	defer func() {
		if err != nil {
			unlock()
		}
	}()

	var offset int64
	if r != nil {
		offset = r.Start
	}

	var reader io.Reader
	var closer io.Closer
	if multipart {
		r, err := objects.NewReader(uploadPath, parts, offset)
		if err != nil {
			return nil, fmt.Errorf("failed to create multipart reader: %w", err)
		}
		reader, closer = r, r
	} else {
		f, err := os.Open(uploadPath)
		if err != nil {
			return nil, err
		}
		if offset > 0 {
			if _, err := f.Seek(offset, io.SeekStart); err != nil {
				f.Close()
				return nil, err
			}
		}
		reader, closer = f, f
	}

	if r != nil {
		if mr, ok := reader.(*objects.MultipartReader); ok {
			reader = objects.LimitReader(mr, r.Length)
		} else {
			reader = io.LimitReader(reader, r.Length)
		}
	}
	return &lockedUploadReader{Reader: reader, c: closer, unlock: unlock}, nil
}

// removeUpload removes the upload at path, deferring the removal until the last
// reader releases it. It reports whether the removal was deferred, in which case
// size is released with it.
func (s *Sia) removeUpload(path string, size int64) (deferred bool, _ error) {
	s.lockedUploadsMu.Lock()
	if lu, ok := s.lockedUploads[path]; ok {
		lu.deleted = true
		lu.size += size
		s.lockedUploadsMu.Unlock()
		return true, nil
	}
	s.lockedUploadsMu.Unlock()

	return false, os.RemoveAll(path)
}

func (s *Sia) cleanupOrphan(path string, size int64) {
	deferred, err := s.removeUpload(path, size)
	if err != nil {
		s.logger.Warn("failed to remove orphaned upload file",
			zap.String("path", path),
			zap.Error(err))
	}
	if deferred {
		size = 0 // the removal releases the bytes when it runs
	}
	s.releaseDiskUsage(size)
}

// cleanupOrphanFile removes the orphaned upload file and releases its disk
// usage. A zero OrphanedFile is a no-op.
func (s *Sia) cleanupOrphanFile(o objects.OrphanedFile) {
	if o.Filename == "" {
		return
	}
	s.cleanupOrphan(filepath.Join(s.uploadDir(), o.Filename), o.Size)
}

// CopyObject copies an object from the source bucket and object key to the
// destination bucket and object key. opts.Meta contains any metadata that
// should be merged into the copied object except for the x-amz-acl header.
func (s *Sia) CopyObject(ctx context.Context, srcBucket s3.BucketID, srcObject string, srcVersion s3.VersionRequest, dstBucket s3.BucketID, dstObject string, opts s3.CopyObjectOptions) (*s3.CopyObjectResult, error) {
	result, orphan, err := s.store.CopyObject(srcBucket, srcObject, srcVersion, dstBucket, dstObject, opts)
	if err != nil {
		return nil, err
	}
	s.cleanupOrphanFile(orphan)
	return result, nil
}

// DeleteObject deletes the object with the given key from the specified
// bucket.
func (s *Sia) DeleteObject(ctx context.Context, bucket s3.BucketID, object s3.ObjectID, opts s3.DeleteObjectOptions) (*s3.DeleteObjectResult, error) {
	versionID, isDeleteMarker, orphan, err := s.store.DeleteObject(bucket, object, opts.BypassGovernanceRetention)
	if err != nil {
		return nil, err
	}
	s.cleanupOrphanFile(orphan)

	return &s3.DeleteObjectResult{
		IsDeleteMarker: isDeleteMarker,
		VersionID:      versionID,
	}, nil
}

// DeleteObjects deletes multiple objects from the specified bucket.
func (s *Sia) DeleteObjects(ctx context.Context, bucket s3.BucketID, objects []s3.ObjectID, opts s3.DeleteObjectOptions) (*s3.ObjectsDeleteResult, error) {
	var result s3.ObjectsDeleteResult

	results, err := s.store.DeleteObjects(bucket, objects, opts.BypassGovernanceRetention)
	if err != nil {
		return nil, err
	}
	for i, obj := range objects {
		res := results[i]
		if res.Err == nil {
			s.cleanupOrphanFile(res.Orphan)
		}

		if res.Err != nil && !errors.Is(res.Err, s3errs.ErrNoSuchKey) {
			var s3err s3errs.Error
			if !errors.As(res.Err, &s3err) {
				s3err = s3errs.ErrInternalError
			}
			failed := s3.ErrorResult{
				Key:     obj.Key,
				Code:    s3err.Code,
				Message: s3err.Description,
			}
			if obj.VersionID != nil {
				failed.VersionID = s3.FormatVersion(*obj.VersionID)
			}
			result.Error = append(result.Error, failed)
			continue
		}

		deleted := s3.DeletedObject{Key: obj.Key}
		if obj.VersionID != nil {
			deleted.VersionID = res.VersionID
		}
		if res.IsDeleteMarker {
			deleted.DeleteMarker = true
			deleted.DeleteMarkerVersionID = res.VersionID
		}
		result.Deleted = append(result.Deleted, deleted)
	}
	return &result, nil
}

// ValidVersionID implements [s3.VersionIDValidator].
func (s *Sia) ValidVersionID(id string) bool {
	return s.store.ValidVersionID(id)
}

// GetObject retrieves the object with the given key from the specified
// bucket. The provided range is either nil if no range was requested, or
// contains the requested byte range. version selects a specific version, or
// the current version when unspecified.
func (s *Sia) GetObject(ctx context.Context, bucket s3.BucketID, object string, version s3.VersionRequest, rnge *s3.ObjectRangeRequest, partNumber *int32) (*s3.Object, error) {
	return s.headOrGetObject(ctx, bucket, object, version, rnge, partNumber, false)
}

// GetObjectAttributes retrieves the attributes of the object with the given key
// from the specified bucket, along with a page of its parts when it was uploaded
// in parts. version selects a specific version, or the current version when
// unspecified.
func (s *Sia) GetObjectAttributes(ctx context.Context, bucket s3.BucketID, object string, version s3.VersionRequest, page *s3.ListPartsPage) (*s3.ObjectAttributes, error) {
	return s.store.ObjectAttributes(bucket, object, version, page)
}

// HeadObject is like GetObject but only retrieves the metadata of the
// object and returns an empty body.
func (s *Sia) HeadObject(ctx context.Context, bucket s3.BucketID, object string, version s3.VersionRequest, rnge *s3.ObjectRangeRequest, partNumber *int32) (*s3.Object, error) {
	return s.headOrGetObject(ctx, bucket, object, version, rnge, partNumber, true)
}

func (s *Sia) headOrGetObject(ctx context.Context, bucket s3.BucketID, object string, version s3.VersionRequest, requestedRange *s3.ObjectRangeRequest, partNumber *int32, head bool) (*s3.Object, error) {
	resp, err := s.readObject(ctx, bucket, object, version, requestedRange, partNumber, head)
	if errors.Is(err, errUploadVanished) {
		resp, err = s.readObject(ctx, bucket, object, version, requestedRange, partNumber, head)
	}
	return resp, err
}

// readObject resolves an object into a response. An upload file that left disk
// after the metadata read is reported as errUploadVanished.
func (s *Sia) readObject(ctx context.Context, bucket s3.BucketID, object string, version s3.VersionRequest, requestedRange *s3.ObjectRangeRequest, partNumber *int32, head bool) (*s3.Object, error) {
	obj, err := s.store.GetObjectWithTags(bucket, object, version, partNumber)
	if err != nil {
		return nil, err
	}

	resp := &s3.Object{
		ContentMD5:     obj.ContentMD5,
		LastModified:   obj.LastModified,
		Metadata:       obj.Meta,
		VersionID:      obj.VersionID,
		Versioned:      obj.Versioned,
		IsDeleteMarker: obj.IsDeleteMarker,
		ObjectLock:     obj.ObjectLock,
		Tags:           obj.Tags,
	}
	switch {
	case obj.IsDeleteMarker:
		// a delete marker carries no data; skip range/part validation
		resp.Size = obj.Length
		return resp, nil
	case partNumber != nil:
		resp.Range = &s3.ObjectRange{Start: obj.Offset, Length: obj.Length}
		resp.Size = obj.Size
		resp.PartChecksum = obj.PartChecksum
		// nil for a non-multipart object, so its ETag gets no part suffix
		if obj.PartsCount > 0 {
			resp.PartsCount = aws.Int32(obj.PartsCount)
		}
	default:
		rnge, err := requestedRange.Range(obj.Length)
		if err != nil {
			return nil, err
		}
		resp.Range = rnge
		resp.Size = obj.Length
		if obj.PartsCount > 0 {
			resp.PartsCount = aws.Int32(obj.PartsCount)
		}
	}

	// if this is a head request, we are done
	if head {
		return resp, nil
	}

	// handle empty objects without downloading from Sia
	if obj.Length == 0 {
		resp.Body = io.NopCloser(bytes.NewReader(nil))
		return resp, nil
	}

	// read from disk if the object hasn't been uploaded yet
	if obj.FileName != nil {
		rc, err := s.openUpload(obj.FileName, obj.IsMultipart(), obj.Parts, resp.Range)
		if errors.Is(err, fs.ErrNotExist) {
			return nil, errUploadVanished
		} else if err != nil {
			return nil, fmt.Errorf("failed to open pending upload file: %w", err)
		}
		resp.Body = rc
		return resp, nil
	}

	if obj.SiaObject == nil {
		return nil, fmt.Errorf("object cannot neither be found on disk or on Sia")
	}
	siaObj, err := s.sdk.UnsealObject(obj.SiaObject.Sealed)
	if err != nil {
		return nil, fmt.Errorf("failed to unseal object: %w", err)
	}

	// otherwise, we download the body
	body, err := s.sdk.Download(ctx, siaObj, resp.Range)
	if err != nil {
		return nil, fmt.Errorf("failed to download object: %w", err)
	}

	resp.Body = body
	return resp, nil
}

// ListObjects lists objects in the specified bucket, using the prefix to
// limit the contents of the bucket and sort the results into the Contents and
// CommonPrefixes fields of the returned ObjectsListResult.
func (s *Sia) ListObjects(ctx context.Context, bucket s3.BucketID, prefix s3.Prefix, page s3.ListObjectsPage) (*s3.ObjectsListResult, error) {
	result, err := s.store.ListObjects(bucket, prefix, page)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// ListObjectVersions lists all versions (including delete markers) of the
// objects in the specified bucket.
func (s *Sia) ListObjectVersions(ctx context.Context, bucket s3.BucketID, prefix s3.Prefix, page s3.ListObjectVersionsPage) (*s3.ObjectVersionsListResult, error) {
	result, err := s.store.ListObjectVersions(bucket, prefix, page)
	if err != nil {
		return nil, err
	}

	return result, nil
}

// checkWritePreconditions evaluates the preconditions against the current
// version of the object a write would replace. It runs outside the write's
// transaction, so it is a fail-fast check only; the store re-checks atomically.
func (s *Sia) checkWritePreconditions(bucket s3.BucketID, object string, p s3.ObjectPreconditions) error {
	if !p.HasWritePreconditions() {
		return nil
	}
	obj, err := s.store.GetObject(bucket, object, s3.NoVersion(), nil)
	if errors.Is(err, s3errs.ErrNoSuchKey) {
		return p.CheckWrite(nil)
	} else if err != nil {
		return err
	}
	attrs := obj.Attrs()
	return p.CheckWrite(&attrs)
}

// writeUpload streams r into a new file in the upload directory and returns the
// file's name and the number of bytes written. A negative length reads r to EOF
// and refuses more than limit bytes, otherwise exactly length bytes have to be
// read. An empty object writes no file and returns a nil name. On error the file
// is removed, but disk usage is left to the caller.
func (s *Sia) writeUpload(r io.Reader, length, limit int64) (_ *string, size int64, err error) {
	if length == 0 {
		if _, err := io.Copy(io.Discard, r); err != nil {
			return nil, 0, fmt.Errorf("failed to read object data: %w", err)
		}
		return nil, 0, nil
	}

	fileName := randObjectName()
	path := filepath.Join(s.uploadDir(), fileName)
	f, err := os.Create(path)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to create temporary file: %w", err)
	}

	// an undeclared length still reads one byte past the limit, so exceeding
	// it is caught here rather than trusted to the caller. the bound saturates
	// rather than wrapping to a limit that reads nothing
	bound := limit
	if length < 0 && bound < math.MaxInt64 {
		bound++
	}
	size, err = io.Copy(f, io.LimitReader(r, bound))

	// the size is settled before the file is synced, so a body that cannot be
	// stored is not fsynced on its way to being unlinked
	switch {
	case err != nil:
		err = fmt.Errorf("failed to store object: %w", err)
	case length >= 0 && size != length:
		err = s3errs.ErrIncompleteBody
	case size > limit:
		err = s3errs.ErrEntityTooLarge
	case size > 0:
		if err = f.Sync(); err != nil {
			err = fmt.Errorf("failed to sync object to disk: %w", err)
		}
	}
	if closeErr := f.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("failed to close object file: %w", closeErr)
	}
	if err == nil && size > 0 {
		if err = syncDir(s.uploadDir()); err != nil {
			err = fmt.Errorf("failed to sync upload directory: %w", err)
		}
	}

	// an undeclared length is only known to be empty after the read, so the
	// file it wrote is dropped to store the object the same way a declared
	// empty one is
	if err != nil || size == 0 {
		s.cleanupOrphan(path, 0)
		return nil, 0, err
	}
	return &fileName, size, nil
}

// PutObject puts an object with the given key into the specified bucket.
func (s *Sia) PutObject(ctx context.Context, bucket s3.BucketID, object string, r io.Reader, opts s3.PutObjectOptions) (_ *s3.PutObjectResult, err error) {
	// fail fast if a precondition already cannot hold, so a doomed write does
	// not stream its whole body first
	if err := s.checkWritePreconditions(bucket, object, opts.Preconditions); err != nil {
		return nil, err
	}

	// track the request before reserving disk space so a request blocked
	// by the disk usage limit still counts as active
	r, ingressDone := s.transfer.trackIngress(r)
	defer ingressDone()

	// an undeclared length reserves its bound instead, and gives back whatever
	// it did not use once the body has been read
	reserved := opts.ContentLength
	if opts.ContentLength < 0 {
		reserved = opts.MaxContentLength
	}
	if err := s.addDiskUsage(ctx, reserved, opts.ContentLength >= 0, nil); err != nil {
		return nil, err
	}

	// compute md5 checksum for the etag
	md5Hash := md5.New()
	r = io.TeeReader(r, md5Hash)

	// check if we need to compute any other checksums
	var sha256Hash hash.Hash
	if opts.ContentSHA256 != nil {
		sha256Hash = sha256.New()
		r = io.TeeReader(r, sha256Hash)
	}

	var checksumHash hash.Hash
	if opts.Checksum != nil {
		checksumHash = opts.Checksum.NewHash()
		if checksumHash == nil {
			s.releaseDiskUsage(reserved)
			return nil, s3errs.ErrInvalidRequest
		}
		r = io.TeeReader(r, checksumHash)
	}

	fileName, size, err := s.writeUpload(r, opts.ContentLength, reserved)
	if err != nil {
		s.releaseDiskUsage(reserved)
		return nil, err
	}
	// give back whatever an undeclared length reserved and did not use
	defer s.releaseDiskUsage(reserved - size)

	defer func() {
		if err != nil && fileName != nil {
			s.cleanupOrphan(filepath.Join(s.uploadDir(), *fileName), size)
		}
	}()

	// verify checksums
	var contentMD5 [16]byte
	sum := md5Hash.Sum(nil)
	copy(contentMD5[:], sum)
	if opts.ContentSHA256 != nil && !bytes.Equal(sha256Hash.Sum(nil), opts.ContentSHA256[:]) {
		return nil, s3errs.ErrBadDigest
	} else if opts.ContentMD5 != nil && contentMD5 != *opts.ContentMD5 {
		return nil, s3errs.ErrBadDigest
	}

	var checksum *s3.RequestChecksum
	if checksumHash != nil {
		checksum = &s3.RequestChecksum{Algorithm: opts.Checksum.Algorithm, Sum: checksumHash.Sum(nil)}
		if opts.Checksum.Sum != nil && !bytes.Equal(checksum.Sum, opts.Checksum.Sum) {
			return nil, s3errs.ErrBadDigest
		}
		if opts.Meta == nil {
			opts.Meta = make(map[string]string)
		}
		s3.ObjectChecksum{
			Algorithm: s3.ChecksumAlgorithm(strings.ToUpper(checksum.Algorithm)),
			Type:      s3.ChecksumTypeFullObject,
			Value:     base64.StdEncoding.EncodeToString(checksum.Sum),
		}.StoreInMeta(opts.Meta)
	}

	// store the object in the database
	versionID, orphan, err := s.store.PutObject(bucket, object, objects.PutOptions{
		ContentMD5:    contentMD5,
		Meta:          opts.Meta,
		Length:        size,
		FileName:      fileName,
		Preconditions: opts.Preconditions,
		ObjectLock:    opts.ObjectLock,
		Tags:          opts.Tags,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to store object metadata: %w", err)
	}
	s.cleanupOrphanFile(orphan)

	return &s3.PutObjectResult{
		ContentMD5: contentMD5,
		VersionID:  versionID,
		Checksum:   checksum,
	}, nil
}
