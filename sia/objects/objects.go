package objects

import (
	"errors"
	"fmt"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"go.sia.tech/core/types"
	sdk "go.sia.tech/siastorage"
)

const (
	// SnapshotType is the discriminator written to a snapshot object's metadata
	// so recovery can identify snapshots among all account objects.
	SnapshotType = "s3d-snapshot"

	// SnapshotEncodingGzip is the encoding recorded for snapshots that are
	// gzip compressed before upload.
	SnapshotEncodingGzip = "gzip"

	// maxSnapshotGeneration caps the generation accepted from snapshot
	// metadata. Adopting a snapshot raises the local counter to its generation
	// and later bumps it further, so a value near the int64 limit would
	// overflow the counter into a SQLite REAL and wedge the sync loop on the
	// event.
	maxSnapshotGeneration = 1 << 62 // 4.6e18
)

var (
	// ErrObjectModified is returned by MarkObjectUploaded when the object's
	// content MD5 no longer matches the expected value.
	ErrObjectModified = errors.New("object was modified")

	// ErrObjectNotFound is returned by MarkObjectUploaded when the pending
	// object does not exist.
	ErrObjectNotFound = errors.New("object not found")
)

// Object represents a stored object with its metadata.
type Object struct {
	SiaObject *SiaObject
	FileName  *string
	Name      string
	VersionID string // "" represents the null version
	// Versioned reports whether the bucket has versioning configured
	// (Enabled or Suspended).
	Versioned      bool
	IsDeleteMarker bool
	PartsCount     int32
	Meta           map[string]string
	Tags           s3.TagSet
	Offset         int64
	Length         int64
	Size           int64
	ContentMD5     [16]byte
	LastModified   time.Time

	// PartChecksum is the digest of the part a partNumber read selected, nil
	// when the part carries none.
	PartChecksum []byte

	// ObjectLock is the version's lock state, nil when it carries none.
	ObjectLock *s3.ObjectLockState

	// Parts are the parts of a pending multipart object, read in the same
	// transaction as the rest of the object. nil otherwise.
	Parts []Part
}

// SiaObject pairs a Sia object ID with its sealed metadata.
type SiaObject struct {
	ID     types.Hash256
	Sealed sdk.SealedObject
}

// IsMultipart returns true if the object is a multipart upload (i.e. has parts).
func (o *Object) IsMultipart() bool {
	return o.PartsCount > 0
}

// ETag returns the object's S3 ETag, which encodes its part count for a
// multipart object.
func (o *Object) ETag() string {
	return s3.FormatETag(o.ContentMD5[:], int(o.PartsCount))
}

// Attrs returns the attributes preconditions are matched against.
func (o *Object) Attrs() s3.ObjectAttrs {
	return s3.ObjectAttrs{
		ETag:           o.ETag(),
		Size:           o.Size,
		LastModified:   o.LastModified,
		IsDeleteMarker: o.IsDeleteMarker,
	}
}

// PutOptions are the options for storing an object's metadata.
type PutOptions struct {
	ContentMD5 [16]byte
	Meta       map[string]string
	Tags       s3.TagSet
	Length     int64

	// FileName is the pending upload file backing the object, or nil when the
	// object has no data on disk.
	FileName *string

	Preconditions s3.ObjectPreconditions

	// ObjectLock is the lock to stamp on the new version, overriding the
	// bucket's default retention.
	ObjectLock *s3.ObjectLockState
}

// ObjectForUpload contains the fields needed to upload an object.
type ObjectForUpload struct {
	BucketID     s3.BucketID
	Bucket       string
	Name         string
	VersionID    string
	Filename     string
	ContentMD5   [16]byte
	Length       int64
	Multipart    bool
	LastModified time.Time
}

// MultipartChecksum is the additional checksum a multipart upload was created
// with, zero when the client asked for none.
type MultipartChecksum struct {
	Algorithm s3.ChecksumAlgorithm
	Type      s3.ChecksumType
}

// Part represents a single part of a multipart upload.
type Part struct {
	PartNumber int
	Filename   string
	Size       int64
	ContentMD5 [16]byte

	// Checksum is the part's additional digest, nil when the upload has no
	// algorithm.
	Checksum []byte
}

// MultipartUpload is the upload a multipart upload ID addresses, or the version
// it completed into.
type MultipartUpload struct {
	// Completed reports whether the upload completed into a version.
	Completed bool

	// VersioningEnabled reports whether bucket versioning was enabled when the
	// upload was initiated.
	VersioningEnabled bool

	// Versioned and VersionID describe the completed version as on [Object].
	Versioned bool
	VersionID string

	// Tags are the version's tags, or the upload's while it is active.
	Tags s3.TagSet

	// Directory is the upload directory holding the part files, nil once the
	// completed version is pinned.
	Directory *string

	// ChecksumAlgorithm is the upload's additional checksum algorithm, empty
	// when it has none.
	ChecksumAlgorithm s3.ChecksumAlgorithm
}

// MultipartPart is a part of a [MultipartUpload], addressed by its number.
type MultipartPart struct {
	MultipartUpload
	Part
	SiaObject *SiaObject

	// Offset is the part's position in the completed version.
	Offset int64
}

// UnpinnedObject identifies a Sia object that has been uploaded but not yet
// pinned, along with the deadline before which it must be pinned.
type UnpinnedObject struct {
	SiaObject SiaObject
	PinBefore time.Time
}

// OrphanedFile identifies an on-disk upload file that is no longer referenced
// by any object row.
type OrphanedFile struct {
	Filename string
	Size     int64
}

// DeleteResult is the outcome of deleting one key of a batch.
type DeleteResult struct {
	VersionID      string
	IsDeleteMarker bool
	Orphan         OrphanedFile
	Err            error
}

// SnapshotMetadata is attached to a snapshot's Sia object. It lets recovery
// find snapshots and refuse ones it cannot restore.
type SnapshotMetadata struct {
	Type        string    `json:"type"`
	CreatedAt   time.Time `json:"createdAt"`
	DBVersion   int64     `json:"dbVersion"`
	Encoding    string    `json:"encoding"`
	Generation  int64     `json:"generation"`
	ObjectCount int64     `json:"objectCount"`
	S3DVersion  string    `json:"s3dVersion"`
	Scheduled   bool      `json:"scheduled"`
}

// Validate rejects metadata no version of s3d can have written. Unknown
// encodings and database versions pass so a snapshot from a newer s3d is still
// recognized. S3DVersion is unchecked, it is empty in unstamped builds.
func (m SnapshotMetadata) Validate() error {
	switch {
	case m.Type != SnapshotType:
		return fmt.Errorf("unexpected type %q", m.Type)
	case m.CreatedAt.IsZero():
		return errors.New("missing creation time")
	case m.Encoding == "":
		return errors.New("missing encoding")
	case m.DBVersion <= 0:
		return fmt.Errorf("invalid database version %d", m.DBVersion)
	case m.Generation <= 0 || m.Generation > maxSnapshotGeneration:
		// the generation is bumped before the snapshot row is inserted, so it
		// is never 0, and no counter ever gets near the upper cap
		return fmt.Errorf("invalid generation %d", m.Generation)
	case m.ObjectCount < 0:
		return fmt.Errorf("invalid object count %d", m.ObjectCount)
	}
	return nil
}
