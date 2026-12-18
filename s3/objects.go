package s3

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/SiaFoundation/s3d/s3/auth"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/aws/aws-sdk-go-v2/aws"
	"go.uber.org/zap"
)

// Object represents an S3 object stored on the backend.
type Object struct {
	Body         io.ReadCloser
	ContentMD5   [16]byte
	LastModified time.Time
	Metadata     map[string]string
	Tags         TagSet
	Range        *ObjectRange
	Size         int64

	// VersionID is the version ID of the object, or "" for the null version.
	VersionID string

	// Versioned reports whether the object's bucket has versioning
	// configured (Enabled or Suspended). When false, no version header is
	// emitted.
	Versioned bool

	// IsDeleteMarker is true when the requested version is a delete marker.
	IsDeleteMarker bool

	// PartsCount will be set for objects that are multipart uploads, but only
	// if a multipart part number is specified.
	PartsCount *int32

	// PartChecksum is the digest of the part a part number selected, nil when
	// the read named no part or the part carries none.
	PartChecksum []byte

	// ObjectLock is the version's lock state, nil when it carries none.
	ObjectLock *ObjectLockState
}

// CopyObjectResult contains information about the result of a CopyObject
// operation.
type CopyObjectResult struct {
	ContentMD5   [16]byte
	LastModified time.Time
	// VersionID is the wire-encoded version of the new copy ("" on a suspended
	// or unversioned bucket, neither of which reports a version).
	VersionID string
	// SourceVersionID is the wire-encoded version copied, reported when the
	// source bucket is versioned (Enabled or Suspended), else "".
	SourceVersionID string
	PartsCount      int32
}

// DeleteObjectOptions are the request scoped settings a delete may carry.
type DeleteObjectOptions struct {
	// BypassGovernanceRetention lets the caller destroy a version held by a
	// GOVERNANCE retention. It has no effect on COMPLIANCE or a legal hold.
	BypassGovernanceRetention bool
}

// DeleteObjectResult contains information about the result of a DeleteObject
// operation.
type DeleteObjectResult struct {
	// Specifies whether the versioned object that was permanently deleted was
	// (true) or was not (false) a delete marker. In a simple DELETE, this
	// header indicates whether (true) or not (false) a delete marker was
	// created.
	IsDeleteMarker bool

	// VersionID is the wire-encoded version affected by the delete, or "" when
	// no version applies (unversioned bucket).
	VersionID string
}

// Prefix represents an optional prefix and delimiter for listing objects in a
// bucket.
type Prefix struct {
	HasPrefix bool
	Prefix    string

	HasDelimiter bool
	Delimiter    string
}

// CommonPrefix computes the common prefix for the given key based on this
// prefix's delimiter. Returns an empty string if the key doesn't match the
// prefix or if no delimiter is set.
func (p Prefix) CommonPrefix(key string) string {
	if !p.HasDelimiter {
		return ""
	}

	after, ok := strings.CutPrefix(key, p.Prefix)
	if !ok {
		return ""
	}

	idx := strings.Index(after, p.Delimiter)
	if idx == -1 {
		return ""
	}

	return p.Prefix + after[:idx+len(p.Delimiter)]
}

func prefixFromQuery(query url.Values) Prefix {
	prefix := Prefix{
		Prefix:    query.Get("prefix"),
		Delimiter: query.Get("delimiter"),
	}
	_, prefix.HasPrefix = query["prefix"]
	_, prefix.HasDelimiter = query["delimiter"]

	prefix.HasPrefix = prefix.HasPrefix && prefix.Prefix != ""
	prefix.HasDelimiter = prefix.HasDelimiter && prefix.Delimiter != ""
	return prefix
}

// PutObjectResult contains information about the result of a PutObject
// operation.
type PutObjectResult struct {
	// ContentMD5 is the MD5 checksum of the object data.
	ContentMD5 [16]byte

	// VersionID is the wire-encoded version to report, or "" on a suspended or
	// unversioned bucket.
	VersionID string

	// Checksum is the digest the backend computed for the request's algorithm,
	// nil when none was asked for.
	Checksum *RequestChecksum
}

// PutObjectOptions contains options for a PutObject operation.
//
// ContentMD5 and ContentSHA256 are optional checksums of the object data. If
// set, the backend needs to validate the data against the provided checksums
// and return an error if they don't match.
type PutObjectOptions struct {
	Meta map[string]string
	Tags TagSet

	// ContentLength is the exact number of bytes to read from the object data.
	// It is negative when the length is not declared ahead of the read, which
	// is the case for a POST form upload, and the data is then read to EOF.
	ContentLength int64

	// MaxContentLength is the largest object the caller will send when
	// ContentLength is negative, and is what the backend reserves before it
	// reads the data.
	MaxContentLength int64

	ContentMD5    *[16]byte
	ContentSHA256 *[32]byte
	Checksum      *RequestChecksum
	Preconditions ObjectPreconditions

	// ObjectLock is the lock to stamp on the new version, overriding the
	// bucket's default retention. Nil applies the default, if any.
	ObjectLock *ObjectLockState
}

// RequestChecksum is an additional checksum a client asked for, taken from an
// X-Amz-Checksum-* request header or from the trailer the request declares.
// The backend computes it over the object data, stores it with the object and
// returns it. A sum the request carried up front is validated the same way
// ContentMD5 is, and a mismatch returns ErrBadDigest.
type RequestChecksum struct {
	// Algorithm is the header suffix, canonically formatted, such as "Crc32".
	Algorithm string

	// Sum is the expected checksum, decoded from the header's base64. It is nil
	// when the checksum arrives as a trailer, which the auth layer validates
	// once the body has been read.
	Sum []byte
}

// NewHash returns a hash for the checksum's algorithm, or nil when the backend
// cannot compute it.
func (c RequestChecksum) NewHash() hash.Hash {
	return auth.NewChecksumHash(c.Algorithm)
}

// CopyObjectOptions contains options for a CopyObject operation.
//
// Meta is the metadata to apply to the copy, replacing the source's when
// Replace is set and merged into it otherwise. Tags are the copy's tags, taken
// from the request, or from the source when CopyTags is set.
type CopyObjectOptions struct {
	Meta                     map[string]string
	Replace                  bool
	Tags                     TagSet
	CopyTags                 bool
	SourcePreconditions      ObjectPreconditions
	DestinationPreconditions ObjectPreconditions

	// ObjectLock is the lock to stamp on the copy, overriding the destination
	// bucket's default retention. A copy never inherits the source's lock.
	ObjectLock *ObjectLockState
}

// CopySourceError wraps an error about the source of a copy, so the S3 API
// handler can tell a missing source from a missing destination.
type CopySourceError struct {
	Err error
}

// Error implements the error interface.
func (e CopySourceError) Error() string {
	return "copy source: " + e.Err.Error()
}

// Unwrap returns the wrapped error.
func (e CopySourceError) Unwrap() error {
	return e.Err
}

var unsupportedObjectSubresources = map[string]struct{}{
	"acl":          {},
	"renameObject": {},
	"restore":      {},
	"select":       {},
	"torrent":      {},
}

// routeObject routes URLs that contain both a bucket path segment and an object
// path segment.
func (s *s3) routeObject(r *http.Request, object string) (operation, error) {
	for param := range r.URL.Query() {
		if _, ok := unsupportedObjectSubresources[param]; ok {
			return operation{}, fmt.Errorf("unsupported query subresource %q: %w", param, s3errs.ErrNotImplemented)
		}
	}

	if r.Method == http.MethodPut {
		// a copy's tags may be its source's, which only its handler knows
		_, copies := r.Header["X-Amz-Copy-Source"]
		return operation{action: actionPutObject, bodyConditions: copies, headerTagConditions: !copies, serve: func(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
			return s.putObject(w, r, access, object)
		}}, nil
	}
	return s.routeObjectVersion(r, object, NoVersion())
}

func (s *s3) copyObject(w http.ResponseWriter, r *http.Request, dst *bucketAccess, dstObject string, meta map[string]string, lock *ObjectLockState) error {
	dstBucket := dst.bucket
	source := r.Header.Get("X-Amz-Copy-Source")
	log := s.logger.With(zap.String("dstBucket", dstBucket),
		zap.String("dstObject", dstObject),
		zap.String("source", source),
	)
	log.Debug("copy object")

	if len(source) > KeySizeLimit {
		return s3errs.ErrKeyTooLongError
	}

	// parse source
	srcBucket, srcObject, srcVersion, err := parseSource(source)
	if err != nil {
		return err
	}

	directive := r.Header.Get(HeaderTaggingDirective)
	if directive != "" && directive != TaggingDirectiveCopy && directive != TaggingDirectiveReplace {
		return fmt.Errorf("unknown tagging directive %q: %w", directive, s3errs.ErrInvalidArgument)
	}

	// S3 spells the directives in uppercase and refuses any other value
	var replace bool
	switch r.Header.Get("x-amz-metadata-directive") {
	case "", "COPY":
	case "REPLACE":
		replace = true
	default:
		return s3errs.ErrInvalidArgumentMetadataDirective
	}

	// copying to the same key without REPLACE is not allowed, unless a specific
	// source version is addressed (a version restore). Replacing only the tags
	// does not count.
	if srcBucket == dstBucket && srcObject == dstObject && !replace && !srcVersion.Specified {
		return s3errs.ErrInvalidRequest
	}

	copyTags := directive != TaggingDirectiveReplace
	src, err := s.authorizeCopySource(r, dst, srcBucket, srcObject, srcVersion, copyTags)
	if err != nil {
		return err
	}

	tags := src.tags
	if !copyTags {
		tags, err = requestTags(r.Header)
		if err != nil {
			return err
		}
	}
	if err := dst.assertWriteAllowed(dstObject, tags); err != nil {
		return err
	}

	result, err := s.backend.CopyObject(r.Context(), src.access.bucketID, srcObject, src.version, dst.bucketID, dstObject, CopyObjectOptions{
		Meta:                     meta,
		Replace:                  replace,
		Tags:                     tags,
		CopyTags:                 copyTags,
		SourcePreconditions:      copySourcePreconditions(r.Header),
		DestinationPreconditions: requestPreconditions(r.Header),
		ObjectLock:               lock,
	})
	if err != nil {
		return src.access.hideMissingSource(err, srcObject)
	}

	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", result.VersionID)
	}
	if result.SourceVersionID != "" {
		w.Header().Set("x-amz-copy-source-version-id", result.SourceVersionID)
	}

	etag := FormatETag(result.ContentMD5[:], int(result.PartsCount))
	w.Header().Set("ETag", etag)
	return writeXMLResponse(w, http.StatusOK, ObjectCopyResult{
		ETag:         etag,
		LastModified: NewContentTime(result.LastModified),
	})
}

func (s *s3) deleteObject(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, version VersionRequest) error {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket),
		zap.String("object", object),
		zap.String("version", version.LogValue()))
	log.Debug("delete object")

	oid, err := deleteObjectID(r.Header, object, version)
	if err != nil {
		return err
	}

	result, err := s.backend.DeleteObject(r.Context(), access.bucketID, oid, DeleteObjectOptions{
		BypassGovernanceRetention: access.bypassGovernanceRetention(r.Header, object),
	})
	if err != nil {
		return err
	}

	if result.IsDeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	}
	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", result.VersionID)
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}

// deleteObjects handles DeleteObjects requests. Each object is authorized
// here, and a denied one is reported in the result.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html
func (s *s3) deleteObjects(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket))
	log.Debug("delete objects")

	var req DeleteRequest
	if err := decodeDigestedXMLBody(r, true, &req); err != nil {
		return err
	}

	// S3 refuses a request naming no objects as it refuses one naming too many
	if len(req.Objects) == 0 || len(req.Objects) > MaxBucketKeys {
		return s3errs.ErrMalformedXML
	}

	var allowed []ObjectID
	var denied []ErrorResult
	for _, obj := range req.Objects {
		// the wire value "null" maps to the null version (empty internally); a
		// nil VersionID means no version was specified.
		if obj.VersionID != nil && *obj.VersionID == Null {
			obj.VersionID = new(string)
		}
		version := NoVersion()
		if obj.VersionID != nil {
			version = SpecificVersion(*obj.VersionID)
		}
		var extra policyContext
		if obj.ETag != nil && !version.Specified {
			// an object's ETag element is its If-Match, which S3 only
			// supplies to DeleteObject
			extra = policyContext{"s3:if-match": {*obj.ETag}}
		}
		if err := access.assertVersionAllowed(deleteAction(version), obj.Key, version, nil, extra); err != nil {
			errResult := ErrorResult{Key: obj.Key, Code: s3errs.ErrorCode(err), Message: err.Error()}
			if version.Specified {
				errResult.VersionID = FormatVersion(version.ID)
			}
			denied = append(denied, errResult)
		} else {
			allowed = append(allowed, obj)
		}
	}
	res := &ObjectsDeleteResult{}
	if len(allowed) > 0 {
		keys := make([]string, len(allowed))
		for i, obj := range allowed {
			keys[i] = obj.Key
		}
		var err error
		res, err = s.backend.DeleteObjects(r.Context(), access.bucketID, allowed, DeleteObjectOptions{
			BypassGovernanceRetention: access.bypassGovernanceRetention(r.Header, keys...),
		})
		if err != nil {
			return err
		}
	}
	res.Error = append(res.Error, denied...)

	if req.Quiet {
		res.Deleted = nil
	}
	return writeXMLResponse(w, http.StatusOK, res)
}

// serveObject implements the shared logic for GET and HEAD on a /bucket/object
// URL. The only meaningful difference is that HEAD never streams the body. When
// head is true, the backend's HeadObject is used and any returned body is
// closed; otherwise GetObject is used and the body is streamed to the response.
func (s *s3) serveObject(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, version VersionRequest, head bool) error {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket),
		zap.String("object", object),
		zap.String("version", version.LogValue()))
	if head {
		log.Debug("head object")
	} else {
		log.Debug("get object")
	}

	query := r.URL.Query()
	partNumber, err := parsePartNumber(query.Get("partNumber"))
	if err != nil {
		return err
	}

	rnge := parseRangeHeader(r.Header.Get("Range"))
	if rnge != nil && partNumber != nil {
		return s3errs.ErrInvalidRequest // can't combine range and partNumber
	}

	// authorize left a read conditioned on existing tags to be checked here,
	// before the object is retrieved
	action := readAction(version)
	if access.usesExistingTags(action) {
		// a missing version is reported by the retrieval below
		if _, err := s.authorizeVersion(r, access, action, object, version, nil); err != nil && !isMissingOrDeleteMarker(err) {
			return err
		}
	}

	// the response headers a request may override are only overridden for a
	// signed request
	if access.caller == nil && hasResponseHeaderOverrides(query) {
		return s3errs.ErrInvalidRequestAnonymousOverrides
	}

	// retrieve object (HEAD fetches metadata only)
	var obj *Object
	if head {
		obj, err = s.backend.HeadObject(r.Context(), access.bucketID, object, version, rnge, partNumber)
	} else {
		obj, err = s.backend.GetObject(r.Context(), access.bucketID, object, version, rnge, partNumber)
	}
	if err != nil {
		return access.hideMissing(err, object)
	}
	// the body is only consumed on the successful GET path below; close it on
	// every other path (HEAD, delete marker, error)
	defer func() {
		if obj.Body != nil {
			obj.Body.Close()
		}
	}()

	// check the read against the existing tags of the version served, which
	// may have changed since they were looked up above. A delete marker has
	// none.
	if err := access.assertObjectContextAllowed(action, object, existingTagPolicyContext(obj.Tags)); err != nil {
		return err
	}

	// a delete marker has no data and cannot be retrieved with GET or HEAD.
	if obj.IsDeleteMarker {
		// a current delete marker proves the key once existed, so it is
		// hidden like a missing key
		if !version.Specified {
			if err := access.assertListAllowed(object); err != nil {
				return err
			}
		}
		return deleteMarkerError(w, obj, version)
	}

	// write headers
	setVersionHeaders(w, obj)
	s.setLifecycleExpirationHeader(w, r, access, object, obj.Size, obj.LastModified, obj.Tags)
	if len(obj.Tags) > 0 && access.assertVersionAllowed(versionedAction(version, actionGetObjectTagging, actionGetObjectVersionTagging), object, version, obj.Tags, nil) == nil {
		w.Header().Set(HeaderTaggingCount, strconv.Itoa(len(obj.Tags)))
	}
	obj.ObjectLock = access.visibleObjectLock(object, obj.ObjectLock)
	if err := writeGetOrHeadObjectHeaders(obj, w, r); err != nil {
		return err
	}

	if !head {
		// write body
		body := newErrTrackingReader(obj.Body)
		if _, err := io.Copy(w, body); err != nil {
			if readErr := body.Err(); readErr != nil {
				log.Error("failed to read object body", zap.Error(readErr))
			} else {
				log.Debug("failed to write object body", zap.Error(err))
			}
		}
	}
	return nil
}

// setVersionHeaders sets x-amz-version-id (for versioned objects) and
// x-amz-delete-marker (for delete markers) on the response.
func setVersionHeaders(w http.ResponseWriter, obj *Object) {
	if obj.Versioned {
		w.Header().Set("x-amz-version-id", FormatVersion(obj.VersionID))
	}
	if obj.IsDeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	}
}

// deleteMarkerError returns the error for a GET/HEAD that resolved to a delete
// marker: 404 (NoSuchKey) for the current version, 405 (MethodNotAllowed) for a
// specific version.
func deleteMarkerError(w http.ResponseWriter, obj *Object, version VersionRequest) error {
	setVersionHeaders(w, obj)
	if !version.Specified {
		return s3errs.ErrNoSuchKey
	}
	w.Header().Set("Last-Modified", obj.LastModified.UTC().Format(http.TimeFormat))
	w.Header().Set("Allow", "DELETE")
	return s3errs.ErrMethodNotAllowed
}

// prefixSet tracks the common prefixes already rolled up into a listing result,
// so a prefix repeated across rows is only emitted once.
type prefixSet map[string]bool

// Add records prefix as seen, returning false if it had already been added.
func (s prefixSet) Add(prefix string) bool {
	if s[prefix] {
		return false
	}
	s[prefix] = true
	return true
}

// ObjectsListResult contains the result of a ListObjects operation.
type ObjectsListResult struct {
	CommonPrefixes []CommonPrefix
	Contents       []*Content
	IsTruncated    bool
	NextMarker     string

	// prefixes maintains an index of prefixes that have already been seen.
	// This is a convenience for backend implementers like s3bolt and s3mem,
	// which operate on a full, flat list of keys.
	prefixes prefixSet
	maxKeys  int64
}

// NewObjectsListResult creates a new, empty ObjectsListResult. Use Add and
// AddPrefix to populate it.
func NewObjectsListResult(maxKeys int64) *ObjectsListResult {
	return &ObjectsListResult{maxKeys: maxKeys}
}

// Add adds an object to the result.
func (b *ObjectsListResult) Add(item *Content) {
	if len(b.Contents)+len(b.CommonPrefixes) < int(b.maxKeys) {
		b.Contents = append(b.Contents, item)
	}
	if len(b.Contents)+len(b.CommonPrefixes) >= int(b.maxKeys) {
		if b.NextMarker == "" {
			b.NextMarker = item.Key
		} else {
			b.IsTruncated = true
		}
	}
}

// AddPrefix adds a common prefix to the result. If the prefix has already been
// added, this is a no-op.
func (b *ObjectsListResult) AddPrefix(prefix string) {
	if b.prefixes == nil {
		b.prefixes = prefixSet{}
	}
	if !b.prefixes.Add(prefix) {
		return
	}
	if len(b.Contents)+len(b.CommonPrefixes) < int(b.maxKeys) {
		b.CommonPrefixes = append(b.CommonPrefixes, CommonPrefix{Prefix: prefix})
	}
	if len(b.Contents)+len(b.CommonPrefixes) >= int(b.maxKeys) {
		if b.NextMarker == "" {
			b.NextMarker = prefix
		} else {
			b.IsTruncated = true
		}
	}
}

func (s *s3) listObjectsV1(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket))
	log.Debug("list objects v1")

	// parse arguments
	q := r.URL.Query()
	prefix := prefixFromQuery(q)
	maxKeys, err := parseClampedInt(q.Get("max-keys"), DefaultMaxBucketKeys, 0, MaxBucketKeys, s3errs.ErrInvalidArgumentMaxKeys)
	if err != nil {
		return err
	}

	encodeURL, err := urlEncodingFromQuery(q)
	if err != nil {
		return err
	}

	page := ListObjectsPage{MaxKeys: maxKeys}
	if _, hasMarker := q["marker"]; hasMarker {
		marker := q.Get("marker")
		page.Marker = &marker
	}

	// list objects
	objects, err := s.backend.ListObjects(r.Context(), access.bucketID, prefix, page)
	if err != nil {
		return err
	}
	// V1 always reports owners
	setOwner(objects, access.owner)

	// URL-escape object keys and common prefixes if requested
	if encodeURL {
		for i := range objects.Contents {
			objects.Contents[i].Key = urlEscape(objects.Contents[i].Key)
		}
		for i := range objects.CommonPrefixes {
			objects.CommonPrefixes[i].Prefix = urlEscape(objects.CommonPrefixes[i].Prefix)
		}
	}

	result := &ListObjectsV1Result{
		ListObjectsResultBase: ListObjectsResultBase{
			Xmlns:          "http://s3.amazonaws.com/doc/2006-03-01/",
			Name:           bucket,
			CommonPrefixes: objects.CommonPrefixes,
			Contents:       objects.Contents,
			IsTruncated:    objects.IsTruncated,
			Delimiter:      prefix.Delimiter,
			Prefix:         prefix.Prefix,
			MaxKeys:        page.MaxKeys,
			EncodingType:   q.Get("encoding-type"),
		},
		Marker: q.Get("marker"),
	}
	// S3 only reports where to resume a listing that rolls keys up by a
	// delimiter, and otherwise leaves the client to resume after the last key
	if prefix.Delimiter != "" {
		result.NextMarker = objects.NextMarker
	}

	return writeXMLResponse(w, http.StatusOK, result)
}

func (s *s3) listObjectsV2(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket))
	log.Debug("list objects")

	// parse arguments
	q := r.URL.Query()
	prefix := prefixFromQuery(q)
	page, err := listObjectsPageFromQuery(q)
	if err != nil {
		return err
	}
	encodeURL, err := urlEncodingFromQuery(q)
	if err != nil {
		return err
	}

	// don't allow unordered listing with delimiter
	if _, unordered := q["allow-unordered"]; unordered && prefix.Delimiter != "" {
		return s3errs.ErrInvalidArgument
	}

	// list objects
	objects, err := s.backend.ListObjects(r.Context(), access.bucketID, prefix, page)
	if err != nil {
		return err
	} else if aws.ToBool(page.FetchOwner) {
		setOwner(objects, access.owner)
	}

	// URL-escape object keys and common prefixes if requested
	if encodeURL {
		for i := range objects.Contents {
			objects.Contents[i].Key = urlEscape(objects.Contents[i].Key)
		}
		for i := range objects.CommonPrefixes {
			objects.CommonPrefixes[i].Prefix = urlEscape(objects.CommonPrefixes[i].Prefix)
		}
	}

	// continuation token should be omitted if not set, but if it is set to an
	// empty string, it should still be included.
	var continuationToken *string
	if _, hasToken := q["continuation-token"]; hasToken {
		token := q.Get("continuation-token")
		continuationToken = &token
	}

	// prepare result
	var result = &ListObjectsV2Result{
		ListObjectsResultBase: ListObjectsResultBase{
			Xmlns:          "http://s3.amazonaws.com/doc/2006-03-01/",
			Name:           bucket,
			CommonPrefixes: objects.CommonPrefixes,
			Contents:       objects.Contents,
			IsTruncated:    objects.IsTruncated,
			Delimiter:      prefix.Delimiter,
			Prefix:         prefix.Prefix,
			MaxKeys:        page.MaxKeys,
			EncodingType:   q.Get("encoding-type"),
		},
		KeyCount:          int64(len(objects.CommonPrefixes) + len(objects.Contents)),
		StartAfter:        q.Get("start-after"),
		ContinuationToken: continuationToken,
	}
	if objects.NextMarker != "" {
		// S3 continuation tokens are opaque base64-like values, so we just
		// base64 encode the next marker and hand it out as a continuation
		// token.
		result.NextContinuationToken = base64.URLEncoding.EncodeToString([]byte(objects.NextMarker))
	}

	return writeXMLResponse(w, http.StatusOK, result)
}

func (s *s3) listObjectVersions(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket))
	log.Debug("list object versions")

	// parse arguments
	q := r.URL.Query()
	prefix := prefixFromQuery(q)
	page, err := listObjectVersionsPageFromQuery(q)
	if err != nil {
		return err
	}
	encodeURL, err := urlEncodingFromQuery(q)
	if err != nil {
		return err
	}

	versions, err := s.backend.ListObjectVersions(r.Context(), access.bucketID, prefix, page)
	if err != nil {
		return err
	}

	escape := func(s string) string {
		if encodeURL {
			return urlEscape(s)
		}
		return s
	}

	result := ListObjectVersionsResult{
		ListObjectsResultBase: ListObjectsResultBase{
			Xmlns:       "http://s3.amazonaws.com/doc/2006-03-01/",
			Name:        bucket,
			Prefix:      escape(prefix.Prefix),
			MaxKeys:     page.MaxKeys,
			Delimiter:   escape(prefix.Delimiter),
			IsTruncated: versions.IsTruncated,
		},
		KeyMarker:       escape(q.Get("key-marker")),
		VersionIDMarker: q.Get("version-id-marker"),
		Versions:        []VersionListEntry{},
	}
	if encodeURL {
		result.EncodingType = "url"
	}
	if versions.IsTruncated {
		result.NextKeyMarker = escape(versions.NextKeyMarker)
		// NextVersionIDMarker is already wire-encoded by the backend ("null" for
		// the null version, "" for a common-prefix boundary).
		result.NextVersionIDMarker = versions.NextVersionIDMarker
	}
	for _, v := range versions.Versions {
		if v.IsDeleteMarker {
			result.Versions = append(result.Versions, DeleteMarker{
				Key:          escape(v.Key),
				VersionID:    FormatVersion(v.VersionID),
				IsLatest:     v.IsLatest,
				LastModified: NewContentTime(v.LastModified),
				Owner:        access.owner,
			})
			continue
		}
		result.Versions = append(result.Versions, Version{
			Key:          escape(v.Key),
			VersionID:    FormatVersion(v.VersionID),
			IsLatest:     v.IsLatest,
			LastModified: NewContentTime(v.LastModified),
			Size:         v.Size,
			ETag:         v.ETag,
			Owner:        access.owner,
		})
	}
	result.CommonPrefixes = versions.CommonPrefixes
	for i := range result.CommonPrefixes {
		result.CommonPrefixes[i].Prefix = escape(result.CommonPrefixes[i].Prefix)
	}
	return writeXMLResponse(w, http.StatusOK, result)
}

// setOwner reports the bucket's owner as the owner of every listed object,
// whoever wrote it.
func setOwner(objects *ObjectsListResult, owner *UserInfo) {
	for i := range objects.Contents {
		objects.Contents[i].Owner = owner
	}
}

// FormatVersion renders an internal version ID for an S3 response. The null
// version (the empty string) is rendered as the literal "null".
func FormatVersion(versionID string) string {
	if versionID == "" {
		return Null
	}
	return versionID
}

// VersionRequest identifies which version of an object an operation addresses.
// It distinguishes "no version was specified" (target the current version) from
// "the null version was specified", a distinction a raw version string cannot
// make.
type VersionRequest struct {
	// Specified reports whether the request addressed a particular version. When
	// false the operation targets the current version.
	Specified bool
	// ID is the internal version ID when Specified is true; "" is the null
	// version.
	ID string
}

// NoVersion returns a VersionRequest addressing the current version.
func NoVersion() VersionRequest { return VersionRequest{} }

// SpecificVersion returns a VersionRequest addressing the given internal version
// ID ("" is the null version).
func SpecificVersion(id string) VersionRequest {
	return VersionRequest{Specified: true, ID: id}
}

// VersionFromQuery resolves the ?versionId= subresource into a VersionRequest.
// An absent or empty value addresses the current version; the wire value "null"
// (sent by Boto) addresses the null version, represented internally as "".
func VersionFromQuery(qv []string) VersionRequest {
	if len(qv) == 0 || qv[0] == "" {
		return NoVersion()
	}
	if qv[0] == Null {
		return SpecificVersion("") // the null version
	}
	return SpecificVersion(qv[0])
}

// LogValue renders the requested version for logging: empty when no version was
// specified, otherwise the wire encoding.
func (v VersionRequest) LogValue() string {
	if !v.Specified {
		return ""
	}
	return FormatVersion(v.ID)
}

func (s *s3) putObject(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string) (err error) {
	bucket := access.bucket
	log := s.logger.With(zap.String("bucket", bucket),
		zap.String("object", object))
	log.Debug("put object")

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

	if _, ok := r.Header["X-Amz-Copy-Source"]; ok {
		return s.copyObject(w, r, access, object, meta, lock)
	}

	// content length is mandatory
	if r.ContentLength < 0 {
		return s3errs.ErrMissingContentLength
	}

	// extract Content-MD5 header
	var contentMD5 *[16]byte
	if _, exists := r.Header["Content-Md5"]; exists {
		digest, err := parseContentMD5(r.Header.Get("Content-Md5"))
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

	// AWS requires a body checksum on an upload that carries a retention
	if lock.Retained() && contentMD5 == nil && checksum == nil {
		return fmt.Errorf("a retention requires Content-MD5 or a checksum: %w", s3errs.ErrInvalidRequest)
	}

	tags, err := requestTags(r.Header)
	if err != nil {
		return err
	} else if err := access.assertRequestTagsAllowed(object, tags); err != nil {
		return err
	}

	res, err := s.backend.PutObject(r.Context(), access.bucketID, object, r.Body, PutObjectOptions{
		ContentLength: r.ContentLength,
		ContentMD5:    contentMD5,
		ContentSHA256: contentSHA256,
		Checksum:      checksum,
		Meta:          meta,
		Tags:          tags,
		Preconditions: requestPreconditions(r.Header),
		ObjectLock:    lock,
	})
	if err != nil {
		return err
	}

	s.setLifecycleExpirationHeader(w, r, access, object, r.ContentLength, time.Now(), tags)
	if res.VersionID != "" {
		w.Header().Set("x-amz-version-id", res.VersionID)
	}
	writeChecksumHeader(w, res.Checksum)
	w.Header().Set("ETag", FormatETag(res.ContentMD5[:], 0))
	return nil
}

// prefixes of the header families stored with an object
const (
	checksumPrefix = auth.HeaderXAMZChecksumPrefix
	metaPrefix     = "X-Amz-Meta-"
)

// requestChecksum extracts the checksum a client asked to have validated, or
// nil when the request carries no checksum header the backend can compute.
// Streaming trailers carry their checksum after the body instead and are
// validated in the auth layer.
func requestChecksum(headers http.Header) (*RequestChecksum, error) {
	// S3 refuses a request naming the algorithm the SDK checksummed its body
	// with that carries the checksum neither in a header nor in a trailer
	if headers.Get("X-Amz-Sdk-Checksum-Algorithm") != "" && !declaresChecksum(headers) {
		return nil, s3errs.ErrInvalidRequestSDKChecksumAlgorithm
	}

	var algorithm string
	var size int
	var count int

	for name := range headers {
		suffix, ok := strings.CutPrefix(textproto.CanonicalMIMEHeaderKey(name), checksumPrefix)
		if !ok {
			continue
		}
		// an algorithm the backend cannot compute is left alone rather than
		// refused, so a client sending one still works
		newHash := auth.NewChecksumHash(suffix)
		if newHash == nil {
			continue
		}
		algorithm = suffix
		size = newHash.Size()
		count++
	}

	// AWS refuses a request naming more than one checksum rather than guessing
	// which one the client meant. Counting before decoding keeps that answer
	// independent of header order.
	if count > 1 {
		return nil, s3errs.ErrInvalidRequest
	} else if count == 0 {
		return nil, nil
	}

	// a value that does not decode to a digest of the right length answers
	// BadDigest, while InvalidDigest stays reserved for Content-MD5
	sum, err := base64.StdEncoding.DecodeString(headers.Get(checksumPrefix + algorithm))
	if err != nil || len(sum) != size {
		return nil, s3errs.ErrBadDigest
	}
	return &RequestChecksum{Algorithm: algorithm, Sum: sum}, nil
}

// trailingChecksum returns the checksum the request declares as a trailer, or
// nil when it declares none the backend can compute. The sum is nil since the
// auth layer validates it after the body.
func trailingChecksum(headers http.Header) *RequestChecksum {
	for h := range strings.SplitSeq(headers.Get(auth.HeaderXAMZTrailer), ",") {
		suffix, ok := checksumSuffix(h)
		if ok && auth.NewChecksumHash(suffix) != nil {
			return &RequestChecksum{Algorithm: suffix}
		}
	}
	return nil
}

// writeChecksumValueHeader echoes the checksum the backend computed for the
// data it just stored.
func writeChecksumValueHeader(w http.ResponseWriter, checksum *RequestChecksum) {
	if checksum == nil {
		return
	}
	w.Header().Set(checksumPrefix+checksum.Algorithm, base64.StdEncoding.EncodeToString(checksum.Sum))
}

// writeChecksumHeader echoes the checksum the backend computed for the object
// it just stored, which always covers the object in full.
func writeChecksumHeader(w http.ResponseWriter, checksum *RequestChecksum) {
	if checksum == nil {
		return
	}
	writeChecksumValueHeader(w, checksum)
	w.Header().Set(HeaderXAMZChecksumType, string(ChecksumTypeFullObject))
}

// checksumSuffix returns the algorithm suffix of an X-Amz-Checksum-* header
// name, canonically formatted.
func checksumSuffix(name string) (string, bool) {
	return strings.CutPrefix(textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(name)), checksumPrefix)
}

// s3ChecksumAlgorithms are the X-Amz-Checksum-* suffixes S3 accepts, including
// those the backend cannot compute.
var s3ChecksumAlgorithms = map[string]struct{}{
	"Crc32": {}, "Crc32c": {}, "Crc64nvme": {}, "Md5": {}, "Sha1": {},
	"Sha256": {}, "Sha512": {}, "Xxhash3": {}, "Xxhash64": {}, "Xxhash128": {},
}

// declaresChecksum reports whether the request carries a checksum of any S3
// algorithm, in a header or in a trailer the auth layer reads.
func declaresChecksum(headers http.Header) bool {
	isChecksum := func(name string) bool {
		suffix, ok := checksumSuffix(name)
		if !ok {
			return false
		}
		_, ok = s3ChecksumAlgorithms[suffix]
		return ok
	}
	for name := range headers {
		if isChecksum(name) {
			return true
		}
	}
	// only the trailer payload modes read a trailer
	switch headers.Get(auth.HeaderXAMZContentSHA256) {
	case auth.ContentStreamingUnsignedPayloadTrailer, auth.ContentStreamingAWS4HMACSHA256PayloadTrailer:
		for name := range strings.SplitSeq(headers.Get(auth.HeaderXAMZTrailer), ",") {
			if isChecksum(name) {
				return true
			}
		}
	}
	return false
}

// decodeDigestedXMLBody reads an XML body with [readDigestedBody] and decodes
// it into v.
func decodeDigestedXMLBody(r *http.Request, required bool, v any) error {
	body, err := readDigestedBody(r, required)
	if err != nil {
		return err
	}
	return decodeXMLBody(bytes.NewReader(body), v)
}

// readDigestedBody reads an XML body and checks every digest the request
// carries. When required, the body has to carry Content-MD5 or a checksum, as
// S3 requires of the configuration and batch requests it cannot afford to
// apply from a corrupted body. A checksum the backend cannot compute is left
// unverified, as in [requestChecksum].
func readDigestedBody(r *http.Request, required bool) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxXMLBodySize+1))
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, s3errs.ErrIncompleteBody
	} else if err != nil {
		return nil, err
	} else if len(body) > maxXMLBodySize {
		return nil, s3errs.ErrMalformedXML
	} else if r.ContentLength >= 0 && int64(len(body)) < r.ContentLength {
		return nil, s3errs.ErrIncompleteBody
	}

	payloadHash, err := auth.Sha256HashFromRequest(r)
	if err != nil {
		return nil, err
	} else if payloadHash != nil && sha256.Sum256(body) != *payloadHash {
		return nil, s3errs.ErrBadDigest
	}

	checksum, err := requestChecksum(r.Header)
	if err != nil {
		return nil, err
	}
	declared := declaresChecksum(r.Header)

	if value, ok := r.Header["Content-Md5"]; ok {
		if len(value) != 1 {
			return nil, s3errs.ErrInvalidDigest
		}
		digest, err := parseContentMD5(value[0])
		if err != nil {
			return nil, err
		} else if md5.Sum(body) != *digest {
			return nil, s3errs.ErrBadDigest
		}
	} else if required && !declared {
		return nil, s3errs.ErrInvalidRequestMissingContentMD5
	}
	if checksum != nil {
		h := checksum.NewHash()
		h.Write(body)
		if !bytes.Equal(h.Sum(nil), checksum.Sum) {
			return nil, s3errs.ErrBadDigest
		}
	}
	return body, nil
}

// objectLocation returns the URL an object was addressed by, which a response
// that reports where it stored something has to carry.
func (s *s3) objectLocation(r *http.Request, bucket, object string) string {
	location := url.URL{Scheme: "http", Host: r.Host, Path: "/" + bucket + "/" + object}
	if r.TLS != nil {
		location.Scheme = "https"
	}
	if _, ok := s.bucketFromHost(r.Host); ok {
		location.Path = "/" + object
	}
	return location.String()
}

// FormatETag formats the given hash as an S3 ETag string.
func FormatETag(hash []byte, partsCount int) string {
	if partsCount > 0 {
		return `"` + hex.EncodeToString(hash) + "-" + strconv.Itoa(partsCount) + `"`
	}
	return `"` + hex.EncodeToString(hash) + `"`
}

// ParseETag attempts to parse the given ETag string into a 16-byte MD5 sum.
// Returns a zero array if the ETag is empty or invalid.
func ParseETag(s string) [16]byte {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, `"`)
	if s == "" {
		return [16]byte{}
	}

	// strip multipart suffix
	if idx := strings.LastIndex(s, "-"); idx != -1 {
		s = s[:idx]
	}

	var etag [16]byte
	decoded, err := hex.DecodeString(s)
	if err != nil {
		return [16]byte{}
	}
	copy(etag[:], decoded)

	return etag
}

// parseContentMD5 decodes a base64 encoded MD5 digest, as a Content-MD5
// header or a form field carries it.
func parseContentMD5(encoded string) (*[16]byte, error) {
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(decoded) != 16 {
		return nil, s3errs.ErrInvalidDigest
	}
	var digest [16]byte
	copy(digest[:], decoded)
	return &digest, nil
}

// parseSource parses an X-Amz-Copy-Source string and returns the bucket,
// object and the source version from a "?versionId=<id>" suffix (the current
// version when absent).
func parseSource(source string) (bucket, object string, version VersionRequest, err error) {
	pathAndQuery := strings.SplitN(source, "?", 2)

	// the separator may itself be encoded, so decode before splitting the
	// bucket from the object
	decoded, err := url.PathUnescape(pathAndQuery[0])
	if err != nil {
		return "", "", NoVersion(), s3errs.ErrInvalidArgument
	}
	parts := strings.SplitN(strings.TrimPrefix(decoded, "/"), "/", 2)
	if len(parts) != 2 {
		return "", "", NoVersion(), s3errs.ErrInvalidArgument
	}
	srcBucket, srcObject := parts[0], parts[1]

	if len(pathAndQuery) == 2 {
		q, err := url.ParseQuery(pathAndQuery[1])
		if err != nil {
			return "", "", NoVersion(), s3errs.ErrInvalidArgument
		}
		version = VersionFromQuery(q["versionId"])
	}
	return srcBucket, srcObject, version, nil
}

// defaultObjectContentType is the Content-Type S3 serves an object stored
// without one.
const defaultObjectContentType = "binary/octet-stream"

// responseHeaderOverrides maps the query parameters a signed GET or HEAD may set
// to the response header each overrides.
var responseHeaderOverrides = map[string]string{
	"response-cache-control":       "Cache-Control",
	"response-content-disposition": "Content-Disposition",
	"response-content-encoding":    "Content-Encoding",
	"response-content-language":    "Content-Language",
	"response-content-type":        "Content-Type",
	"response-expires":             "Expires",
}

// hasResponseHeaderOverrides reports whether the query overrides a response
// header.
func hasResponseHeaderOverrides(query url.Values) bool {
	for param := range responseHeaderOverrides {
		if query.Has(param) {
			return true
		}
	}
	return false
}

// applyResponseHeaderOverrides sets the response headers the query overrides.
func applyResponseHeaderOverrides(h http.Header, query url.Values) {
	for param, header := range responseHeaderOverrides {
		if query.Has(param) {
			h.Set(header, query.Get(param))
		}
	}
}

// objectMetadataHeaders are the header names stored with the object rather than
// with the request that carried it. User defined metadata arrives under
// metaPrefix instead.
var objectMetadataHeaders = map[string]struct{}{
	"Cache-Control":       {},
	"Content-Disposition": {},
	"Content-Encoding":    {},
	"Content-Language":    {},
	"Content-Type":        {},
	"Expires":             {},

	// X-Amz-Website-Redirect-Location is an object header, but s3d does not
	// implement static website hosting, so storing it would report a redirect
	// that never happens.
	// "X-Amz-Website-Redirect-Location": {},
}

// isObjectMetadataHeader reports whether the canonically formatted header name
// belongs with the object rather than with the request that carried it.
func isObjectMetadataHeader(name string) bool {
	if strings.HasPrefix(name, metaPrefix) {
		return true
	}
	_, ok := objectMetadataHeaders[name]
	return ok
}

// isServedMetadataHeader reports whether the canonically formatted header name
// is served back with the object. The X-Amz-Checksum-* family is written by the
// backend alongside the checksum it computed, so it is served without being
// storable from a request.
func isServedMetadataHeader(name string) bool {
	return isObjectMetadataHeader(name) || strings.HasPrefix(name, checksumPrefix)
}

// metadataHeaders extracts S3 metadata headers from the given HTTP headers.
func metadataHeaders(headers map[string][]string, sizeLimit int) (map[string]string, error) {
	meta := make(map[string]string)
	for hk, hv := range headers {
		hk = textproto.CanonicalMIMEHeaderKey(hk)
		if isObjectMetadataHeader(hk) {
			meta[hk] = hv[0]
		}
	}

	// strip aws-chunked from Content-Encoding since it is a transfer encoding
	// detail that should not be persisted
	if ce, ok := meta["Content-Encoding"]; ok {
		var parts []string
		for _, p := range strings.Split(ce, ",") {
			p = strings.TrimSpace(p)
			if p != "" && !strings.EqualFold(p, "aws-chunked") {
				parts = append(parts, p)
			}
		}
		if len(parts) == 0 {
			delete(meta, "Content-Encoding")
		} else {
			meta["Content-Encoding"] = strings.Join(parts, ", ")
		}
	}

	metaSize := 0
	for k, v := range meta {
		metaSize += len(k) + len(v)
	}

	if sizeLimit > 0 && metaSize > sizeLimit {
		return meta, s3errs.ErrMetadataTooLarge
	}

	return meta, nil
}

// ListObjectsPage specifies pagination options for listing objects in a bucket.
type ListObjectsPage struct {
	// FetchOwner specifies whether the response reports object owners. Backends
	// leave Owner nil; the S3 API handler fills in the bucket owner.
	FetchOwner *bool

	// Marker specifies the key in the bucket that represents the last item in
	// the previous page. The first key in the returned page will be the next
	// lexicographically (UTF-8 binary) sorted key after Marker. If HasMarker is
	// true, this must be non-empty.
	Marker *string

	// MaxKeys sets the maximum number of keys returned in the response body.
	// The response might contain fewer keys, but will never contain more. If
	// additional keys satisfy the search criteria, but were not returned
	// because max-keys was exceeded, the response contains
	// <isTruncated>true</isTruncated>. To return the additional keys, see
	// key-marker and version-id-marker.
	//
	MaxKeys int64
}

// ListObjectVersionsPage specifies pagination options for listing object
// versions in a bucket.
type ListObjectVersionsPage struct {
	// KeyMarker is the key to resume listing after, or nil to start from the
	// beginning.
	KeyMarker *string

	// VersionIDMarker is the wire-encoded version to resume within KeyMarker, or
	// nil for all of KeyMarker's versions. The wire value "null" represents the
	// null version.
	VersionIDMarker *string

	// MaxKeys sets the maximum number of versions returned in the response.
	MaxKeys int64
}

// ObjectVersion is a single version (or delete marker) of an object, as
// returned by ListObjectVersions.
type ObjectVersion struct {
	Key            string
	VersionID      string // "" represents the null version
	IsLatest       bool
	IsDeleteMarker bool
	LastModified   time.Time
	ETag           string // empty for delete markers
	Size           int64
}

// ObjectVersionsListResult contains the result of a ListObjectVersions
// operation. Versions are ordered by key ascending, then by version creation
// order descending (newest first), with delete markers interleaved.
type ObjectVersionsListResult struct {
	CommonPrefixes []CommonPrefix
	Versions       []ObjectVersion
	IsTruncated    bool
	NextKeyMarker  string
	// NextVersionIDMarker is wire-encoded: "null" for the null version, "" when
	// the truncation boundary is a common prefix (no version applies).
	NextVersionIDMarker string

	// prefixes maintains an index of common prefixes that have already been
	// rolled up, so repeated keys under the same prefix are deduped.
	prefixes prefixSet
	maxKeys  int64
}

// NewObjectVersionsListResult creates a new, empty ObjectVersionsListResult. Use
// AddVersion and AddPrefix to populate it.
func NewObjectVersionsListResult(maxKeys int64) *ObjectVersionsListResult {
	return &ObjectVersionsListResult{maxKeys: maxKeys}
}

// Count returns the number of versions and common prefixes added so far.
func (r *ObjectVersionsListResult) Count() int64 {
	return int64(len(r.Versions) + len(r.CommonPrefixes))
}

// AddVersion appends a version (or delete marker), or marks the result truncated
// if the page is already full.
func (r *ObjectVersionsListResult) AddVersion(v ObjectVersion) {
	if r.Count() >= r.maxKeys {
		r.IsTruncated = true
		return
	}
	r.Versions = append(r.Versions, v)
	// wire-encode the marker; an empty null-version value would be dropped by
	// the encoder, breaking mid-key resumption.
	r.NextKeyMarker, r.NextVersionIDMarker = v.Key, FormatVersion(v.VersionID)
}

// AddPrefix rolls a key up under a common prefix (deduping repeats), or marks
// the result truncated if the page is already full.
func (r *ObjectVersionsListResult) AddPrefix(prefix string) {
	if r.prefixes == nil {
		r.prefixes = prefixSet{}
	}
	if !r.prefixes.Add(prefix) {
		return
	}
	if r.Count() >= r.maxKeys {
		r.IsTruncated = true
		return
	}
	r.CommonPrefixes = append(r.CommonPrefixes, CommonPrefix{Prefix: prefix})
	r.NextKeyMarker, r.NextVersionIDMarker = prefix, ""
}

// ObjectRange specifies a byte range within an object. The backend derives this
// from an ObjectRangeRequest or a CopySourceRange using the size of the object.
type ObjectRange struct {
	Start, Length int64
}

// ObjectRangeRequest specifies a requested byte range within an object. Clients
// provide this since they don't necessarily know the size of an object. A nil
// request is an absent Range header, which is not the same as one covering the
// whole object: only the latter responds 206 with a Content-Range.
type ObjectRangeRequest struct {
	Start, End int64
	FromEnd    bool
}

// Range computes the actual byte range to retrieve based on the
// ObjectRangeRequest and the total size of the object. A nil request resolves to
// a nil range, meaning the whole object as an unranged response.
func (o *ObjectRangeRequest) Range(size int64) (*ObjectRange, error) {
	if o == nil {
		return nil, nil
	}

	var start, length int64

	if !o.FromEnd {
		start = o.Start
		end := o.End

		if o.End == -1 {
			// If no end is specified, range extends to end of the file.
			length = size - start
		} else {
			length = end - start + 1
		}
	} else {
		// If no start is specified, end specifies the range start relative
		// to the end of the file.
		end := o.End
		start = size - end
		length = size - start
	}

	if start < 0 || length < 0 || start >= size {
		return nil, s3errs.ErrInvalidRange
	}

	if start+length > size {
		return &ObjectRange{Start: start, Length: size - start}, nil
	}

	return &ObjectRange{Start: start, Length: length}, nil
}

// CopySourceRange is the byte range requested by an X-Amz-Copy-Source-Range
// header. A nil range is the whole source object.
type CopySourceRange struct {
	Start, End int64
}

// Range computes the byte range to copy from a source object of the given
// size. Returns ErrInvalidRange if the object is empty or the range does not fit
// within it, and ErrInvalidArgument if the range itself is malformed. The bounds
// are re-checked here since a backend may construct a range directly.
func (c *CopySourceRange) Range(size int64) (ObjectRange, error) {
	if size <= 0 {
		return ObjectRange{}, s3errs.ErrInvalidRange
	} else if c == nil {
		return ObjectRange{Start: 0, Length: size}, nil
	} else if c.Start < 0 || c.End < c.Start {
		return ObjectRange{}, s3errs.ErrInvalidArgument
	} else if c.End >= size {
		return ObjectRange{}, s3errs.ErrInvalidRange
	}
	return ObjectRange{
		Start:  c.Start,
		Length: c.End - c.Start + 1,
	}, nil
}

// parseCopySourceRange validates the X-Amz-Copy-Source-Range header, returning
// nil when it is absent. It only allows a single range of the form
// "bytes=start-end" and returns ErrInvalidArgument for malformed headers. The
// backend resolves the range, being the layer that knows the source size.
func parseCopySourceRange(header string) (*CopySourceRange, error) {
	header = strings.TrimSpace(header)
	if header == "" {
		return nil, nil
	}

	var rng CopySourceRange
	var suffix string
	n, _ := fmt.Sscanf(header, "bytes=%d-%d%s", &rng.Start, &rng.End, &suffix)
	if n != 2 {
		return nil, s3errs.ErrInvalidArgument
	} else if rng.Start < 0 || rng.End < rng.Start {
		return nil, s3errs.ErrInvalidArgument
	}
	return &rng, nil
}

// maxXMLBodySize bounds an XML request body, which is enough for any S3 one.
const maxXMLBodySize = 1 << 20

func decodeXMLBody(r io.Reader, v interface{}) error {
	// limit reader to prevent attacks
	limited := io.LimitReader(r, maxXMLBodySize)
	decoder := xml.NewDecoder(limited)
	if err := decoder.Decode(&v); err != nil {
		return s3errs.ErrMalformedXML
	}
	return nil
}

// urlEncodingFromQuery reports whether a listing asked for its keys to be URL
// encoded. "url" is the only encoding S3 knows, and any other is refused.
func urlEncodingFromQuery(query url.Values) (bool, error) {
	switch query.Get("encoding-type") {
	case "":
		return false, nil
	case "url":
		return true, nil
	default:
		return false, s3errs.ErrInvalidArgumentEncodingType
	}
}

func listObjectsPageFromQuery(query url.Values) (page ListObjectsPage, rerr error) {
	maxKeys, err := parseClampedInt(query.Get("max-keys"), DefaultMaxBucketKeys, 0, MaxBucketKeys, s3errs.ErrInvalidArgumentMaxKeys)
	if err != nil {
		return page, err
	}
	page.MaxKeys = maxKeys

	if _, hasMarker := query["continuation-token"]; hasMarker {
		// list Objects V2 uses continuation-token preferentially, or
		// start-after if continuation-token is missing. continuation-token is
		// an opaque value that looks like this: 1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=.
		// This just looks like base64 junk so we just cheat and base64 encode
		// the next marker and hide it in a continuation-token.
		tok, err := base64.URLEncoding.DecodeString(query.Get("continuation-token"))
		if err != nil {
			return page, s3errs.ErrInvalidArgument
		}
		page.Marker = aws.String(string(tok))
	} else if _, hasMarker := query["start-after"]; hasMarker {
		// list Objects V2 uses start-after if continuation-token is missing:
		page.Marker = aws.String(query.Get("start-after"))
	}

	if query.Get("fetch-owner") == "true" {
		page.FetchOwner = aws.Bool(true)
	}

	return page, nil
}

func listObjectVersionsPageFromQuery(query url.Values) (page ListObjectVersionsPage, rerr error) {
	maxKeys, err := parseClampedInt(query.Get("max-keys"), DefaultMaxBucketKeys, 0, MaxBucketKeys, s3errs.ErrInvalidArgumentMaxKeysVersions)
	if err != nil {
		return page, err
	}

	page.MaxKeys = maxKeys

	var keyMarker *string
	if _, ok := query["key-marker"]; ok {
		keyMarker = aws.String(query.Get("key-marker"))
	}
	var versionIDMarker *string
	if _, ok := query["version-id-marker"]; ok {
		versionIDMarker = aws.String(query.Get("version-id-marker"))
	}
	err = page.setMarkers(keyMarker, versionIDMarker)
	return page, err
}

// setMarkers sets where the listing resumes from the wire-encoded markers.
func (page *ListObjectVersionsPage) setMarkers(keyMarker, versionIDMarker *string) error {
	page.KeyMarker = keyMarker
	if versionIDMarker == nil {
		return nil
	} else if keyMarker == nil {
		// a version-id marker is meaningless without a key marker
		return s3errs.ErrInvalidArgument
	}
	// the wire value "null" addresses the null version internally.
	v := *versionIDMarker
	if v == Null {
		v = ""
	}
	page.VersionIDMarker = &v
	return nil
}

func parseClampedInt(in string, defaultValue, minValue, maxValue int64, invalid s3errs.Error) (int64, error) {
	var v int64
	if in == "" {
		v = defaultValue
	} else {
		var err error
		v, err = strconv.ParseInt(in, 10, 0)
		if err != nil || v < 0 {
			return defaultValue, invalid
		}
	}

	if v < minValue {
		v = minValue
	} else if v > maxValue {
		v = maxValue
	}

	return v, nil
}

// parseRangeHeader parses a single byte range from the Range header. A header
// S3 cannot serve as one byte range, because it is malformed, names another
// unit or asks for several ranges, is ignored and the whole object is served,
// as RFC 9110 allows and S3 does. A well formed range the object cannot
// satisfy is refused once the object's size is known.
//
// Amazon S3 doesn't support retrieving multiple ranges of data per GET request:
// https://docs.aws.amazon.com/AmazonS3/latest/API/RESTObjectGET.html
func parseRangeHeader(s string) *ObjectRangeRequest {
	const b = "bytes="
	if !strings.HasPrefix(s, b) {
		return nil
	}

	rnge := strings.TrimSpace(s[len(b):])
	i := strings.Index(rnge, "-")
	if i < 0 || strings.Contains(rnge, ",") {
		return nil
	}

	var o ObjectRangeRequest
	start, end := strings.TrimSpace(rnge[:i]), strings.TrimSpace(rnge[i+1:])
	if start == "" {
		suffix, err := strconv.ParseInt(end, 10, 64)
		if err != nil || suffix < 0 {
			return nil
		}
		o.FromEnd = true
		o.End = suffix
		return &o
	}

	first, err := strconv.ParseInt(start, 10, 64)
	if err != nil || first < 0 {
		return nil
	}
	o.Start = first
	if end == "" {
		o.End = -1
		return &o
	}
	last, err := strconv.ParseInt(end, 10, 64)
	if err != nil || last < first {
		return nil
	}
	o.End = last
	return &o
}

// setLifecycleExpirationHeader sets the x-amz-expiration response header when an
// enabled lifecycle expiration rule applies to the object. It is best-effort:
// any error fetching the configuration is swallowed so the request is unaffected.
func (s *s3) setLifecycleExpirationHeader(w http.ResponseWriter, r *http.Request, access *bucketAccess, object string, size int64, lastModified time.Time, tags TagSet) {
	if err := access.assertBucketAllowed(actionGetLifecycleConfiguration); err != nil {
		return
	}
	config, err := s.backend.GetBucketLifecycleConfiguration(r.Context(), access.bucketID)
	if err != nil {
		return
	}
	if v := config.ExpirationHeader(object, size, lastModified, tags); v != "" {
		w.Header().Set("x-amz-expiration", v)
	}
}

// checksumModeEnabled reports whether the request asks for checksum headers
// through x-amz-checksum-mode, as a header or as a presigned query parameter.
func checksumModeEnabled(r *http.Request) bool {
	mode := r.Header.Get(HeaderXAMZChecksumMode)
	if mode == "" {
		mode = r.URL.Query().Get(HeaderXAMZChecksumMode)
	}
	return strings.EqualFold(mode, "ENABLED")
}

// writeGetOrHeadObjectHeaders contains shared logic for constructing headers for
// a HEAD and a GET request for a /bucket/object URL.
func writeGetOrHeadObjectHeaders(obj *Object, w http.ResponseWriter, r *http.Request) error {
	checksumRequested := checksumModeEnabled(r)
	partRead := r.URL.Query().Get("partNumber") != ""

	// a part read reports the part's digest, falling back to the object's only
	// on a single part object, whose one part the object checksum covers in
	// full. every other partial read reports no digest, since one would let the
	// client check a slice against the whole object's checksum
	singlePart := obj.PartsCount == nil || *obj.PartsCount <= 1
	servePartChecksum := checksumRequested && partRead && obj.PartChecksum != nil
	serveObjectChecksum := checksumRequested && !servePartChecksum && (obj.Range == nil || (partRead && singlePart))

	for mk, mv := range obj.Metadata {
		// stored keys are not guaranteed to be canonically formatted
		mk = textproto.CanonicalMIMEHeaderKey(mk)

		if !isServedMetadataHeader(mk) {
			continue
		}

		if strings.HasPrefix(mk, checksumPrefix) && !serveObjectChecksum {
			continue
		}

		// user metadata key is always returned in lowercase
		if key, found := strings.CutPrefix(mk, metaPrefix); found {
			w.Header()[fmt.Sprintf("%s%s", metaPrefix, strings.ToLower(key))] = []string{mv}
		} else {
			w.Header().Set(mk, mv)
		}
	}

	if servePartChecksum {
		if checksum := ObjectChecksumFromMeta(obj.Metadata); checksum != nil {
			w.Header().Set(checksum.Algorithm.Header(), base64.StdEncoding.EncodeToString(obj.PartChecksum))
			if checksum.Type != "" {
				w.Header().Set(HeaderXAMZChecksumType, string(checksum.Type))
			}
		}
	}

	// a part read is a ranged GET, so it reports the whole object's ETag
	var partsCount int
	if obj.PartsCount != nil {
		partsCount = int(*obj.PartsCount)
	}
	etag := FormatETag(obj.ContentMD5[:], partsCount)
	w.Header().Set("ETag", etag)
	w.Header().Set("Last-Modified", obj.LastModified.UTC().Format(http.TimeFormat))

	if err := requestPreconditions(r.Header).check(etag, obj.LastModified); err != nil {
		return err
	}

	// only an object uploaded in parts reports how many it has
	if partRead && obj.PartsCount != nil {
		w.Header().Set("x-amz-mp-parts-count", fmt.Sprintf("%d", *obj.PartsCount))
	}

	// an object stored without a type is served as S3 serves it, rather than
	// leaving the type to be sniffed from its content
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", defaultObjectContentType)
	}
	applyResponseHeaderOverrides(w.Header(), r.URL.Query())

	writeObjectLockHeaders(w.Header(), obj.ObjectLock)

	writeRangeHeaders(w, obj.Range, obj.Size)
	return nil
}

func writeRangeHeaders(w http.ResponseWriter, r *ObjectRange, size int64) {
	w.Header().Set("Accept-Ranges", "bytes")
	if r != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Start, r.Start+r.Length-1, size))
		w.Header().Set("Content-Length", strconv.FormatInt(r.Length, 10))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	}
}

// errTrackingReader is the interface returned by [newErrTrackingReader]: an
// io.Reader that also reports, via Err, the last non-EOF error its underlying
// reader returned.
type errTrackingReader interface {
	io.Reader
	Err() error
}

// newErrTrackingReader wraps r so that, after copying it with io.Copy, the
// caller can tell a read failure from a write failure: io.Copy returns the
// error from whichever side failed, and a nil Err means the failure happened
// while writing to the destination rather than reading from r.
//
// If r implements io.WriterTo the wrapper does too, preserving io.Copy's
// WriterTo fast path. WriteTo bypasses Read, so read errors are not tracked on
// that path, but the standard library's WriterTo readers only fail on the write
// side, so such a failure is correctly attributed to the writer (Err stays
// nil).
func newErrTrackingReader(r io.Reader) errTrackingReader {
	tr := &trackingReader{r: r}
	if wt, ok := r.(io.WriterTo); ok {
		return &trackingWriterTo{trackingReader: tr, wt: wt}
	}
	return tr
}

type trackingReader struct {
	r   io.Reader
	err error
}

func (t *trackingReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if err != nil && err != io.EOF {
		t.err = err
	}
	return n, err
}

func (t *trackingReader) Err() error { return t.err }

// trackingWriterTo is a trackingReader whose underlying reader also implements
// io.WriterTo, so io.Copy keeps using the WriterTo fast path.
type trackingWriterTo struct {
	*trackingReader
	wt io.WriterTo
}

func (t *trackingWriterTo) WriteTo(w io.Writer) (int64, error) { return t.wt.WriteTo(w) }
