package s3

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/textproto"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/SiaFoundation/s3d/s3/auth"
	"lukechampine.com/frand"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"go.uber.org/zap"
)

// CreateMultipartUploadOptions contains options for initiating a multipart
// upload.
type CreateMultipartUploadOptions struct {
	Meta       map[string]string
	Tags       TagSet
	ObjectLock *ObjectLockState

	// ChecksumAlgorithm and ChecksumType are the additional checksum every
	// part of the upload is hashed with, both empty when the client asked for
	// none.
	ChecksumAlgorithm ChecksumAlgorithm
	ChecksumType      ChecksumType
}

// CreateMultipartUploadResult returns an upload ID for a newly created
// multipart upload. This ID is used to identify the multipart upload in
// subsequent requests.
type CreateMultipartUploadResult struct {
	UploadID UploadID
}

// UploadPartOptions contains options for uploading an individual part in a
// multipart upload.
type UploadPartOptions struct {
	PartNumber    int
	ContentLength int64
	ContentMD5    *[16]byte
	ContentSHA256 *[32]byte
	Checksum      *RequestChecksum
}

// UploadPartCopyOptions contains options for copying an individual part in a
// multipart upload.
type UploadPartCopyOptions struct {
	PartNumber          int
	Range               *CopySourceRange
	SourcePreconditions ObjectPreconditions
}

// UploadPartResult contains metadata about an uploaded part, such as the
// computed MD5 checksum.
type UploadPartResult struct {
	ContentMD5   [16]byte
	LastModified time.Time

	// Checksum is the digest the backend computed for the request's algorithm,
	// nil when none was asked for.
	Checksum *RequestChecksum
}

// UploadPartCopyResult contains metadata about a copied part, such as the
// computed MD5 checksum and the object's last modification time.
type UploadPartCopyResult struct {
	ContentMD5   [16]byte
	LastModified time.Time
	// SourceVersionID is the wire-encoded version that was copied ("" when the
	// source bucket is unversioned, so no header is emitted).
	SourceVersionID string

	// Checksum is the digest the backend computed for the upload's algorithm,
	// nil when the upload has none.
	Checksum *RequestChecksum
}

// ListPartsPage specifies pagination options when listing the parts of a
// multipart upload or a multipart object.
type ListPartsPage struct {
	PartNumberMarker int
	MaxParts         int64
}

// UploadState is what a part read is authorized against, from the multipart
// upload serving it or the object it completed into.
type UploadState struct {
	// Completed reports whether the upload completed into an object.
	Completed bool

	// VersioningEnabled reports whether bucket versioning was enabled when the
	// upload was initiated.
	VersioningEnabled bool

	// VersionID and Versioned are those of the completed object, as on
	// [Object].
	VersionID string
	Versioned bool

	// Tags are the completed object's tags, or the upload's while it is
	// active.
	Tags TagSet
}

// GetPartResult is a part read by its upload ID and number.
type GetPartResult struct {
	UploadState

	Body       io.ReadCloser
	ContentMD5 [16]byte
	Range      *ObjectRange
	Size       int64

	// Checksum is the part's additional digest, nil when the upload has no
	// algorithm.
	Checksum *RequestChecksum
}

// ListPartsResult contains metadata about uploaded parts.
type ListPartsResult struct {
	Parts                []UploadPart
	IsTruncated          bool
	NextPartNumberMarker string
	OwnerID              string
	OwnerDisplayName     string
	StorageClass         StorageClass
	InitiatorID          string
	InitiatorDisplayName string

	// ChecksumAlgorithm and ChecksumType are the upload's additional checksum,
	// empty when it was created without one.
	ChecksumAlgorithm ChecksumAlgorithm
	ChecksumType      ChecksumType
}

// UploadPart represents a single uploaded part that can be returned by
// ListParts.
type UploadPart struct {
	PartNumber   int
	LastModified time.Time
	Size         int64
	ContentMD5   [16]byte

	// Checksum is the part's additional digest, nil when the upload has no
	// algorithm.
	Checksum []byte
}

// CompletedPart represents a single part referenced during a multipart
// completion request.
type CompletedPart struct {
	PartNumber int
	ETag       [16]byte
}

// CompleteMultipartUploadOptions contains options for completing a multipart
// upload.
type CompleteMultipartUploadOptions struct {
	Preconditions ObjectPreconditions

	// ChecksumAlgorithm and ChecksumValue are the object level checksum the
	// client expects the completed object to have, both empty when it named
	// none. ChecksumPartCount is the part count a composite value named, nil
	// when it named none.
	ChecksumAlgorithm ChecksumAlgorithm
	ChecksumValue     string
	ChecksumPartCount *uint

	// ChecksumType is the type the client expects the object's checksum to
	// have, empty when it named none.
	ChecksumType ChecksumType

	// ObjectSize is the size the client expects the completed object to have,
	// nil when it named none.
	ObjectSize *int64
}

// CompleteMultipartUploadResult contains metadata about the completed object,
// such as the final ETag.
type CompleteMultipartUploadResult struct {
	ETag       string
	ContentMD5 [16]byte
	// VersionID is the wire-encoded version to report to the client, or "" on a
	// suspended or unversioned bucket (no header emitted).
	VersionID string

	// Checksum is the additional checksum stored with the object, nil when the
	// upload was created without an algorithm.
	Checksum *ObjectChecksum
}

// ListMultipartUploadsOptions contains options for listing in-progress
// multipart uploads for a bucket.
type ListMultipartUploadsOptions struct {
	Prefix    string
	Delimiter string
}

// ListMultipartUploadsPage contains pagination parameters for listing
// multipart uploads.
type ListMultipartUploadsPage struct {
	// KeyMarker specifies the key in the bucket that represents the last item
	// in the previous page. The first key in the returned page will be the next
	// lexicographically (UTF-8 binary) sorted key after KeyMarker.
	KeyMarker string

	// UploadIDMarker specifies the upload ID of the last upload in the previous
	// page when multiple uploads exist for the same key. Only used when KeyMarker
	// is also specified.
	UploadIDMarker string

	// MaxUploads sets the maximum number of uploads returned in the response.
	// The response might contain fewer uploads, but will never contain more.
	MaxUploads int64
}

// MultipartUploadInfo represents a single multipart upload in a listing.
type MultipartUploadInfo struct {
	Key       string
	UploadID  UploadID
	Initiated time.Time
}

// ListMultipartUploadsResult contains the uploads returned by the backend
// along with pagination metadata.
type ListMultipartUploadsResult struct {
	Uploads            []MultipartUploadInfo
	CommonPrefixes     []string
	IsTruncated        bool
	NextKeyMarker      string
	NextUploadIDMarker string
}

// UploadID is a unique identifier for a multipart upload.
type UploadID [16]byte

// NewUploadID generates a new random upload ID.
func NewUploadID() (uid UploadID) {
	frand.Read(uid[:])
	return
}

// ParseUploadID parses an upload ID from its hexadecimal string representation.
func ParseUploadID(s string) (UploadID, error) {
	var uid UploadID
	if len(s) != 32 {
		return UploadID{}, fmt.Errorf("invalid length: got %d, want 32", len(s))
	} else if _, err := hex.Decode(uid[:], []byte(s)); err != nil {
		return UploadID{}, fmt.Errorf("failed to parse upload ID %q: %w", s, err)
	}
	return uid, nil
}

// String returns the hexadecimal string representation of the upload ID.
func (uid UploadID) String() string {
	return hex.EncodeToString(uid[:])
}

// routeMultipartUpload routes requests that contain '?uploadId=<id>' in the
// query string. The upload ID is validated once the caller is authorized.
func (s *s3) routeMultipartUpload(r *http.Request, object, uploadID string) (operation, error) {
	var action string
	var handle func(http.ResponseWriter, *http.Request, *bucketAccess, string, UploadID) error
	switch r.Method {
	case http.MethodPut:
		action, handle = actionPutObject, s.addUploadPart
	case http.MethodPost:
		action, handle = actionPutObject, s.completeMultipartUpload
	case http.MethodGet:
		action, handle = actionListMultipartUploadParts, s.listUploadParts
	case http.MethodDelete:
		action, handle = actionAbortMultipartUpload, s.abortMultipartUpload
	default:
		return operation{}, s3errs.ErrMethodNotAllowed
	}
	return operation{action: action, serve: func(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
		validatedID, err := ParseUploadID(uploadID)
		if err != nil {
			return s3errs.ErrNoSuchUpload
		}
		return handle(w, r, access, object, validatedID)
	}}, nil
}

// routeGetPart routes requests that contain '?part' in the query string. The
// read they require depends on the upload, so its handler authorizes them.
func (s *s3) routeGetPart(object string) (operation, error) {
	return operation{partRead: true, serve: func(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
		uploadID, err := ParseUploadID(r.URL.Query().Get("uploadId"))
		if err != nil {
			return s3errs.ErrNoSuchUpload
		}
		return s.getPart(w, r, access, object, uploadID)
	}}, nil
}

// routeMultipartUploadBase routes requests that contain '?uploads' in the
// query string. These routes may or may not have a value for bucket or object;
// a listing without a bucket is rejected here, and the rest is validated in
// the target handler functions.
func (s *s3) routeMultipartUploadBase(r *http.Request, bucket, object string) (operation, error) {
	switch r.Method {
	case http.MethodPost:
		return operation{action: actionPutObject, headerTagConditions: true, serve: func(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
			return s.createMultipartUpload(w, r, access, object)
		}}, nil
	case http.MethodGet:
		if bucket == "" {
			return operation{}, s3errs.ErrInvalidRequest
		}
		return operation{action: actionListBucketMultipartUploads, serve: s.listMultipartUploads}, nil
	default:
		return operation{}, s3errs.ErrMethodNotAllowed
	}
}

func (s *s3) abortMultipartUpload(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, uploadID UploadID) error {
	bucket := access.bucket
	log := s.logger.With(
		zap.String("bucket", bucket),
		zap.String("object", object),
		zap.Stringer("uploadID", uploadID),
	)
	log.Debug("abort multipart upload")

	if err := s.backend.AbortMultipartUpload(r.Context(), access.bucketID, object, uploadID); err != nil {
		return err
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *s3) createMultipartUpload(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string) error {
	bucket := access.bucket
	log := s.logger.With(
		zap.String("bucket", bucket),
		zap.String("object", object),
	)
	log.Debug("create multipart upload")

	// check key length
	if len(object) > KeySizeLimit {
		return s3errs.ErrKeyTooLongError
	}

	// extract metadata headers
	meta, err := metadataHeaders(r.Header, MetadataSizeLimit)
	if err != nil {
		return err
	}

	lock, err := requestObjectLock(r.Header)
	if err != nil {
		return err
	} else if err := access.assertObjectLockAllowed(object, lock); err != nil {
		return err
	}

	tags, err := requestTags(r.Header)
	if err != nil {
		return err
	} else if err := access.assertRequestTagsAllowed(object, tags); err != nil {
		return err
	}

	algorithm, checksumType, err := requestMultipartChecksum(r.Header)
	if err != nil {
		return err
	}

	result, err := s.backend.CreateMultipartUpload(r.Context(), access.bucketID, object, CreateMultipartUploadOptions{
		Meta:              meta,
		Tags:              tags,
		ObjectLock:        lock,
		ChecksumAlgorithm: algorithm,
		ChecksumType:      checksumType,
	})
	if err != nil {
		return err
	}

	if algorithm != "" {
		w.Header().Set(HeaderXAMZChecksumAlgorithm, string(algorithm))
		w.Header().Set(HeaderXAMZChecksumType, string(checksumType))
	}
	return writeXMLResponse(w, http.StatusOK, InitiateMultipartUploadResponse{
		Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:   bucket,
		Key:      object,
		UploadID: result.UploadID.String(),
	})
}

func (s *s3) listMultipartUploads(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	bucket := access.bucket
	query := r.URL.Query()
	maxUploads, err := parseClampedInt(query.Get("max-uploads"), DefaultMaxMultipartUploads, 1, MaxMultipartUploads, s3errs.ErrInvalidArgumentMaxUploads)
	if err != nil {
		return err
	} else if utf8.RuneCountInString(query.Get("delimiter")) > 1 {
		return s3errs.ErrInvalidArgument
	}

	opts := ListMultipartUploadsOptions{
		Prefix:    query.Get("prefix"),
		Delimiter: query.Get("delimiter"),
	}
	page := ListMultipartUploadsPage{
		KeyMarker:      query.Get("key-marker"),
		UploadIDMarker: query.Get("upload-id-marker"),
		MaxUploads:     maxUploads,
	}

	result, err := s.backend.ListMultipartUploads(r.Context(), access.bucketID, opts, page)
	if err != nil {
		return err
	}

	resp := ListMultipartUploadsResponse{
		Xmlns:              "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:             bucket,
		Prefix:             opts.Prefix,
		Delimiter:          opts.Delimiter,
		KeyMarker:          page.KeyMarker,
		UploadIDMarker:     page.UploadIDMarker,
		MaxUploads:         maxUploads,
		IsTruncated:        result.IsTruncated,
		NextKeyMarker:      result.NextKeyMarker,
		NextUploadIDMarker: result.NextUploadIDMarker,
	}

	for _, cp := range result.CommonPrefixes {
		resp.CommonPrefixes = append(resp.CommonPrefixes, CommonPrefix{Prefix: cp})
	}

	// the bucket owner owns every upload in it, whoever initiated it
	owner := access.owner
	for _, upload := range result.Uploads {
		resp.Uploads = append(resp.Uploads, ListedMultipartUpload{
			Key:          upload.Key,
			UploadID:     upload.UploadID.String(),
			Initiator:    owner,
			Owner:        owner,
			StorageClass: StorageClass("STANDARD"),
			Initiated:    NewContentTime(upload.Initiated),
		})
	}

	return writeXMLResponse(w, http.StatusOK, resp)
}

func (s *s3) copyPart(w http.ResponseWriter, r *http.Request, dst *bucketAccess, dstObject string, uploadID UploadID, partNumber int) error {
	dstBucket := dst.bucket
	source := r.Header.Get("X-Amz-Copy-Source")
	rnge := r.Header.Get("X-Amz-Copy-Source-Range")
	log := s.logger.With(zap.String("dstBucket", dstBucket),
		zap.String("dstObject", dstObject),
		zap.Stringer("uploadID", uploadID),
		zap.String("source", source),
		zap.String("range", rnge),
		zap.Int("partNumber", partNumber),
	)
	log.Debug("copy part")

	// parse source
	srcBucket, srcObject, srcVersion, err := parseSource(source)
	if err != nil {
		return err
	}

	// the backend resolves the range and the source preconditions, having read
	// the source object itself
	srcRange, err := parseCopySourceRange(rnge)
	if err != nil {
		return err
	}

	src, err := s.authorizeCopySource(r, dst, srcBucket, srcObject, srcVersion, false)
	if err != nil {
		return err
	}

	result, err := s.backend.UploadPartCopy(r.Context(), src.access.bucketID, srcObject, src.version, dst.bucketID, dstObject, uploadID, UploadPartCopyOptions{
		PartNumber:          partNumber,
		Range:               srcRange,
		SourcePreconditions: copySourcePreconditions(r.Header),
	})
	if err != nil {
		return src.access.hideMissingSource(err, srcObject)
	}

	etag := FormatETag(result.ContentMD5[:], 0)
	w.Header().Set("ETag", etag)
	if result.SourceVersionID != "" {
		w.Header().Set("x-amz-copy-source-version-id", result.SourceVersionID)
	}
	resp := PartCopyResult{
		ETag:         etag,
		LastModified: NewContentTime(result.LastModified),
	}
	if result.Checksum != nil {
		algorithm, _ := ChecksumAlgorithmFromSuffix(result.Checksum.Algorithm)
		resp.ChecksumElements = NewChecksumElements(algorithm, base64.StdEncoding.EncodeToString(result.Checksum.Sum))
	}
	return writeXMLResponse(w, http.StatusOK, resp)
}

func (s *s3) addUploadPart(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, uploadID UploadID) error {
	bucket := access.bucket
	log := s.logger.With(
		zap.String("bucket", bucket),
		zap.String("object", object),
		zap.Stringer("uploadID", uploadID),
		zap.String("partNumber", r.URL.Query().Get("partNumber")),
	)
	log.Debug("upload multipart part")

	// parse part number
	partNumber, err := parsePartNumber(r.URL.Query().Get("partNumber"))
	if err != nil {
		return err
	} else if partNumber == nil {
		return s3errs.ErrInvalidRequest
	}

	// copy part
	if _, ok := r.Header["X-Amz-Copy-Source"]; ok {
		return s.copyPart(w, r, access, object, uploadID, int(*partNumber))
	}

	// content length is mandatory
	if r.ContentLength < 0 {
		return s3errs.ErrMissingContentLength
	} else if r.ContentLength > MaxUploadPartSize {
		return s3errs.ErrEntityTooLarge
	}

	// extract Content-MD5 header
	var contentMD5 *[16]byte
	if md5Header := r.Header.Get("Content-Md5"); md5Header != "" {
		digest, err := parseContentMD5(md5Header)
		if err != nil {
			return err
		}
		contentMD5 = digest
	}

	// extract SHA256 checksum from "X-Amz-Content-Sha256" header if present
	contentSHA256, err := auth.Sha256HashFromRequest(r)
	if err != nil {
		return err
	}

	// extract the checksum from an "X-Amz-Checksum-*" header or the trailer the
	// request declares, if either is present
	checksum, err := requestChecksum(r.Header)
	if err != nil {
		return err
	}
	if checksum == nil {
		checksum = trailingChecksum(r.Header)
	}

	res, err := s.backend.UploadPart(r.Context(), access.bucketID, object, uploadID, r.Body, UploadPartOptions{
		PartNumber:    int(*partNumber),
		ContentLength: r.ContentLength,
		ContentMD5:    contentMD5,
		ContentSHA256: contentSHA256,
		Checksum:      checksum,
	})
	if err != nil {
		return err
	}

	writeChecksumValueHeader(w, res.Checksum)
	w.Header().Set("ETag", FormatETag(res.ContentMD5[:], 0))
	return nil
}

// assertPartAllowed checks the read a part requires, which the state of its
// upload decides, against the existing tags of the upload or of the version
// serving it.
func (a *bucketAccess) assertPartAllowed(object string, upload *UploadState) error {
	action := actionGetObject
	version := NoVersion()
	if upload.VersioningEnabled {
		action = actionGetObjectVersion
		if upload.Completed && upload.Versioned {
			version = SpecificVersion(upload.VersionID)
		}
	}
	if err := a.assertVersionAllowed(action, object, version, upload.Tags, nil); err != nil {
		return err
	} else if upload.Completed {
		return nil
	}
	return a.assertVersionAllowed(actionGetIncompleteUpload, object, version, upload.Tags, nil)
}

// getPart handles GetPart requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPart.html
func (s *s3) getPart(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, uploadID UploadID) error {
	bucket := access.bucket
	log := s.logger.With(
		zap.String("bucket", bucket),
		zap.String("object", object),
		zap.Stringer("uploadID", uploadID),
	)
	log.Debug("get part")

	partNumber, err := parsePartNumber(r.URL.Query().Get("partNumber"))
	if err != nil {
		return err
	} else if partNumber == nil {
		return s3errs.ErrInvalidArgument
	}

	upload, err := s.backend.HeadUpload(r.Context(), access.bucketID, object, uploadID)
	if err != nil {
		return access.hideMissingPart(err, object)
	} else if err := access.assertPartAllowed(object, upload); err != nil {
		return err
	}

	part, err := s.backend.GetPart(r.Context(), access.bucketID, object, uploadID, *partNumber, parseRangeHeader(r.Header.Get("Range")))
	if err != nil {
		return access.hideMissingPart(err, object)
	}
	defer part.Body.Close()

	// the upload may have completed since it was authorized above
	if err := access.assertPartAllowed(object, &part.UploadState); err != nil {
		return err
	}

	status := "IN_PROGRESS"
	if part.Completed {
		status = "COMPLETED"
	}
	w.Header().Set("x-amz-multipart-upload-status", status)
	if part.Versioned {
		w.Header().Set("x-amz-version-id", FormatVersion(part.VersionID))
	}
	// a ranged read reports no digest, since one would let the client check a
	// slice against the whole part's checksum
	if part.Range == nil && checksumModeEnabled(r) {
		writeChecksumValueHeader(w, part.Checksum)
	}
	w.Header().Set("ETag", FormatETag(part.ContentMD5[:], 0))
	w.Header().Set("Content-Type", defaultObjectContentType)
	w.Header().Set("x-amz-storage-class", "STANDARD")
	w.Header().Set("Accept-Ranges", "bytes")
	if part.Range != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", part.Range.Start, part.Range.Start+part.Range.Length-1, part.Size))
		w.Header().Set("Content-Length", strconv.FormatInt(part.Range.Length, 10))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(part.Size, 10))
	}

	body := newErrTrackingReader(part.Body)
	if _, err := io.Copy(w, body); err != nil {
		if readErr := body.Err(); readErr != nil {
			log.Error("failed to read part body", zap.Error(readErr))
		} else {
			log.Debug("failed to write part body", zap.Error(err))
		}
	}
	return nil
}

func (s *s3) listUploadParts(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, uploadID UploadID) error {
	bucket := access.bucket
	log := s.logger.With(
		zap.String("bucket", bucket),
		zap.String("object", object),
		zap.Stringer("uploadID", uploadID),
	)
	log.Debug("list multipart parts")

	// parse pagination options
	query := r.URL.Query()
	page, err := parsePartsPage(query.Get("part-number-marker"), query.Get("max-parts"))
	if err != nil {
		return err
	}

	// list parts
	result, err := s.backend.ListParts(r.Context(), access.bucketID, object, uploadID, page)
	if err != nil {
		return err
	}

	// build response
	resp := ListPartsResponse{
		Xmlns:            "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:           bucket,
		Key:              object,
		UploadID:         uploadID.String(),
		PartNumberMarker: page.PartNumberMarker,
		MaxParts:         page.MaxParts,
		IsTruncated:      result.IsTruncated,
		StorageClass:     result.StorageClass,

		ChecksumAlgorithm: result.ChecksumAlgorithm,
		ChecksumType:      result.ChecksumType,
	}
	if result.IsTruncated && result.NextPartNumberMarker != "" {
		if next, err := strconv.Atoi(result.NextPartNumberMarker); err == nil {
			resp.NextPartNumberMarker = next
		}
	}

	resp.Owner = access.owner
	resp.Initiator = access.owner

	for _, part := range result.Parts {
		listed := ListedPartResponse{
			PartNumber:   part.PartNumber,
			LastModified: NewContentTime(part.LastModified),
			ETag:         FormatETag(part.ContentMD5[:], 0),
			Size:         part.Size,
		}
		if len(part.Checksum) > 0 {
			listed.ChecksumElements = NewChecksumElements(result.ChecksumAlgorithm, base64.StdEncoding.EncodeToString(part.Checksum))
		}
		resp.Parts = append(resp.Parts, listed)
	}

	return writeXMLResponse(w, http.StatusOK, resp)
}

func (s *s3) completeMultipartUpload(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, uploadID UploadID) error {
	bucket := access.bucket
	log := s.logger.With(
		zap.String("bucket", bucket),
		zap.String("object", object),
		zap.Stringer("uploadID", uploadID),
	)
	log.Debug("complete multipart upload")

	var req CompleteMultipartUploadRequest
	if err := decodeXMLBody(r.Body, &req); err != nil {
		return err
	} else if len(req.Parts) == 0 {
		return fmt.Errorf("%w: no parts provided", s3errs.ErrMalformedXML)
	} else if len(req.Parts) > MaxUploadPartNumber {
		return fmt.Errorf("%w: too many parts: %d (maximum is %d)", s3errs.ErrInvalidRequest, len(req.Parts), MaxUploadPartNumber)
	}

	// deduplicate parts, keeping the last occurrence
	parts := req.Parts
	for i := 1; i < len(parts); i++ {
		if parts[i].PartNumber == parts[i-1].PartNumber {
			parts = append(parts[:i-1], parts[i:]...)
			i--
		} else if parts[i].PartNumber < parts[i-1].PartNumber {
			return s3errs.ErrInvalidPartOrder
		}
	}

	opts, err := completeMultipartUploadOptions(r.Header)
	if err != nil {
		return err
	}

	res, err := s.backend.CompleteMultipartUpload(r.Context(), access.bucketID, object, uploadID, parts, opts)
	if err != nil {
		return err
	}

	w.Header().Set("ETag", res.ETag)
	if res.VersionID != "" {
		w.Header().Set("x-amz-version-id", res.VersionID)
	}
	resp := CompleteMultipartUploadResponse{
		Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
		Location: s.objectLocation(r, bucket, object),
		Bucket:   bucket,
		Key:      object,
		ETag:     res.ETag,
	}
	if res.Checksum != nil {
		resp.ChecksumType = res.Checksum.Type
		resp.ChecksumElements = NewChecksumElements(res.Checksum.Algorithm, res.Checksum.Value)
	}
	return writeXMLResponse(w, http.StatusOK, resp)
}

// completeMultipartUploadOptions reads the options a completion request
// carries. An object size that is not a number, and a checksum header naming
// an algorithm or a type the backend does not know, wrap
// [s3errs.ErrInvalidRequest].
func completeMultipartUploadOptions(headers http.Header) (CompleteMultipartUploadOptions, error) {
	opts := CompleteMultipartUploadOptions{Preconditions: requestPreconditions(headers)}

	checksumType, err := ParseChecksumType(headers.Get(HeaderXAMZChecksumType))
	if err != nil {
		return opts, err
	}
	opts.ChecksumType = checksumType

	if raw := headers.Get(HeaderXAMZMpObjectSize); raw != "" {
		size, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return opts, fmt.Errorf("%w: invalid object size %q", s3errs.ErrInvalidRequest, raw)
		}
		opts.ObjectSize = &size
	}

	opts.ChecksumAlgorithm, opts.ChecksumValue, opts.ChecksumPartCount, err = objectChecksumHeader(headers)
	if err != nil {
		return opts, err
	}
	return opts, nil
}

// objectChecksumHeader reads the object level checksum a request carries, the
// part count a composite value names split off, all return values empty when
// it carries none. More than one such header, and a header naming no
// algorithm, wrap [s3errs.ErrInvalidRequest]. An empty digest, and a part
// count that is not a number, return [s3errs.ErrBadDigest].
func objectChecksumHeader(headers http.Header) (ChecksumAlgorithm, string, *uint, error) {
	var algorithm ChecksumAlgorithm
	var value string
	var count int

	for name := range headers {
		name = textproto.CanonicalMIMEHeaderKey(name)
		suffix, ok := strings.CutPrefix(name, checksumPrefix)
		if !ok || slices.Contains(reservedChecksumHeaders, name) {
			continue
		}
		parsed, ok := ChecksumAlgorithmFromSuffix(suffix)
		if !ok {
			return "", "", nil, fmt.Errorf("%w: unknown checksum algorithm %q", s3errs.ErrInvalidRequest, suffix)
		}
		algorithm, value = parsed, headers.Get(name)
		count++
	}

	if count > 1 {
		return "", "", nil, fmt.Errorf("%w: found %d checksums, expected at most one", s3errs.ErrInvalidRequest, count)
	} else if count == 0 {
		return "", "", nil, nil
	}

	digest, suffix, hasSuffix := strings.Cut(value, "-")
	if digest == "" {
		return "", "", nil, s3errs.ErrBadDigest
	} else if !hasSuffix {
		return algorithm, digest, nil, nil
	}
	parts, err := strconv.ParseUint(suffix, 10, 0)
	if err != nil {
		return "", "", nil, s3errs.ErrBadDigest
	}
	partCount := uint(parts)
	return algorithm, digest, &partCount, nil
}

// requestMultipartChecksum reads the additional checksum a multipart upload is
// created with. An algorithm without a type takes the algorithm's default. A
// type without an algorithm, and a type the algorithm does not support, return
// [s3errs.ErrInvalidRequest].
func requestMultipartChecksum(headers http.Header) (ChecksumAlgorithm, ChecksumType, error) {
	algorithm, err := ParseChecksumAlgorithm(headers.Get(HeaderXAMZChecksumAlgorithm))
	if err != nil {
		return "", "", err
	}

	checksumType, err := ParseChecksumType(headers.Get(HeaderXAMZChecksumType))
	if err != nil {
		return "", "", err
	}

	switch {
	case algorithm == "" && checksumType != "":
		return "", "", fmt.Errorf("%w: a checksum type needs a checksum algorithm", s3errs.ErrInvalidRequest)
	case algorithm == "":
		return "", "", nil
	case checksumType == "":
		return algorithm, algorithm.DefaultType(), nil
	case !algorithm.SupportsType(checksumType):
		return "", "", fmt.Errorf("%w: %s does not support checksum type %s", s3errs.ErrInvalidRequest, algorithm, checksumType)
	}
	return algorithm, checksumType, nil
}

func parsePartNumber(s string) (*int32, error) {
	if s == "" {
		return nil, nil
	}

	partNumber, err := strconv.Atoi(s)
	if err != nil {
		return nil, s3errs.ErrInvalidArgument
	}
	if partNumber < 1 || partNumber > MaxUploadPartNumber {
		return nil, s3errs.ErrInvalidArgument
	}
	val := int32(partNumber)
	return &val, nil
}

// parsePartsPage reads a page of parts from its raw marker and limit. A marker
// outside [0, MaxUploadPartNumber) or a limit outside [1, MaxUploadListParts]
// returns [s3errs.ErrInvalidArgument].
func parsePartsPage(rawMarker, rawMax string) (ListPartsPage, error) {
	page := ListPartsPage{
		MaxParts: DefaultMaxUploadListParts,
	}

	if rawMarker != "" {
		val, err := strconv.Atoi(rawMarker)
		if err != nil {
			return page, s3errs.ErrInvalidArgument
		}
		if val < 0 || val >= MaxUploadPartNumber {
			return page, s3errs.ErrInvalidArgument
		}
		page.PartNumberMarker = val
	}

	if rawMax != "" {
		val, err := strconv.Atoi(rawMax)
		if err != nil {
			return page, s3errs.ErrInvalidArgument
		}
		if val < 1 || val > MaxUploadListParts {
			return page, s3errs.ErrInvalidArgument
		}
		page.MaxParts = int64(val)
	}

	return page, nil
}
