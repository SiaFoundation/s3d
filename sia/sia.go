package sia

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SiaFoundation/s3d/build"
	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/auth"
	"github.com/SiaFoundation/s3d/sia/objects"
	"go.sia.tech/core/types"
	"go.sia.tech/coreutils/threadgroup"
	"go.sia.tech/indexd/slabs"
	sdk "go.sia.tech/siastorage"
	"go.uber.org/zap"
	"lukechampine.com/frand"
)

const (
	// orphanLoopInterval is the interval at which the background loop for
	// processing orphaned objects runs.
	orphanLoopInterval = time.Hour

	// pruneSlabsInterval is the interval at which unreferenced slabs are pruned
	// from the Sia network.
	pruneSlabsInterval = 24 * time.Hour

	// syncMetadataInterval is the interval at which object metadata is synced
	// from the indexer.
	syncMetadataInterval = time.Minute

	// snapshotConfirmDelay is how long a snapshot sits in the pinning or
	// deleting state before we effectively delete it.
	snapshotConfirmDelay = time.Hour

	// scheduledSnapshotPruneInterval is the interval at which the scheduled
	// snapshot loop applies retention.
	scheduledSnapshotPruneInterval = time.Hour

	// scheduledSnapshotRetryDelay is how long the scheduled snapshot loop
	// waits after a failed attempt before trying again.
	scheduledSnapshotRetryDelay = time.Hour

	// defaultLifecycleLoopInterval is the default interval at which the
	// background lifecycle loop runs.
	defaultLifecycleLoopInterval = time.Hour

	// defaultLifecycleDayDuration is the default wall-clock duration treated as
	// a single "day" when evaluating lifecycle Days windows.
	defaultLifecycleDayDuration = 24 * time.Hour

	// defaultDiskUsageTimeout is the maximum time a request waits for disk
	// space to become available before failing with ErrSlowDown.
	defaultDiskUsageTimeout = 2 * time.Minute
	diskSpacePollInterval   = time.Second
	diskFreeMargin          = 64 << 20 // 64 MiB

	// UploadsDirectory is the directory name used for storing pending uploads.
	UploadsDirectory = "uploads"

	// TmpDirectory is the directory name used for temporary files, e.g.
	// database snapshots awaiting upload. It is cleared on startup.
	TmpDirectory = "tmp"
)

// Option is a configuration option for the S3 API handler.
type Option func(*Sia)

// WithLogger sets the logger for the Sia backend.
func WithLogger(logger *zap.Logger) Option {
	return func(s *Sia) {
		s.logger = logger.Named("sia")
	}
}

// WithUploadWaste sets the maximum percentage of wasted space tolerated per
// slab.
func WithUploadWaste(pct float64) Option {
	return func(s *Sia) {
		s.uploadWastePct = pct
	}
}

// WithUploadDisabled disables the background upload loop.
func WithUploadDisabled() Option {
	return func(s *Sia) {
		s.uploadDisabled = true
	}
}

// WithSnapshotsDisabled disables the background snapshots loop.
func WithSnapshotsDisabled() Option {
	return func(s *Sia) {
		s.snapshotsDisabled = true
	}
}

// WithLifecycleLoopInterval sets how often the background lifecycle loop
// evaluates bucket lifecycle rules.
func WithLifecycleLoopInterval(d time.Duration) Option {
	return func(s *Sia) {
		if d > 0 {
			s.lifecycleLoopInterval = d
		}
	}
}

// WithLifecycleDayDuration sets the wall-clock duration treated as a single
// "day" when evaluating lifecycle Days windows. It defaults to 24 hours; tests
// use a shorter value to exercise expiration without waiting real days.
func WithLifecycleDayDuration(d time.Duration) Option {
	return func(s *Sia) {
		if d > 0 {
			s.lifecycleDayDuration = d
		}
	}
}

// WithDiskUsageLimit makes writes wait when buffered logical bytes, excluding parts already stored for the same upload,
// reach the limit. Zero disables this threshold but not the free space check.
func WithDiskUsageLimit(limit uint64) Option {
	return func(s *Sia) {
		s.diskUsageLimit = limit
	}
}

// WithUploadThreads sets the number of object groups the background upload
// loop uploads to Sia concurrently. Zero uses DefaultUploadThreads.
func WithUploadThreads(n int) Option {
	return func(s *Sia) {
		s.uploadThreads = n
	}
}

// WithUploadDeadline sets how long after a pending object was last modified its
// group is uploaded regardless of wasted space. Zero disables the deadline.
func WithUploadDeadline(d time.Duration) Option {
	return func(s *Sia) {
		s.uploadDeadline = d
	}
}

// Sia implements the s3.Backend and s3.AdminBackend interfaces for storing data on Sia.
type Sia struct {
	sdk   SDK
	store Store

	directory string

	slabSize         int64
	diskUsageLimit   uint64
	diskUsageTimeout time.Duration
	diskSpace        func(string) (free, capacity uint64, err error)

	diskUsageMu    sync.Mutex
	diskUsageWake  chan struct{}
	diskUsage      uint64
	spacePoll      *diskSpacePoll
	diskShortfalls map[context.Context]uint64

	uploadMu          sync.Mutex
	uploadWake        chan struct{}
	uploadDisabled    bool
	uploadOptimalSize int64
	uploadWastePct    float64
	uploadThreads     int
	uploadDeadline    time.Duration

	lifecycleLoopInterval time.Duration
	lifecycleDayDuration  time.Duration

	snapshotMu         sync.Mutex
	snapshotWake       chan struct{}
	snapshotsDisabled  bool
	snapshotRetryAt    time.Time
	snapshotRetrySched s3.SnapshotSchedule

	pinMu   sync.Mutex
	pinWake chan struct{}

	lockedUploadsMu sync.Mutex
	lockedUploads   map[string]*lockedUpload

	failedUploads atomic.Int64

	// synced reports whether a metadata sync drained the event stream without
	// failing, it gates orphan processing and snapshot deletions
	synced     atomic.Bool
	orphanWake chan struct{}

	transfer transferStats

	tg     *threadgroup.ThreadGroup
	logger *zap.Logger
}

// SDK describes the SDK used to interact with Sia.
type SDK interface {
	Account(ctx context.Context) (sdk.Account, error)
	DeleteObject(ctx context.Context, id types.Hash256) error
	Download(ctx context.Context, obj *sdk.Object, rnge *s3.ObjectRange) (io.ReadCloser, error)
	Object(ctx context.Context, id types.Hash256) (*sdk.Object, error)
	ObjectEvents(ctx context.Context, cursor slabs.Cursor, limit int) ([]sdk.ObjectEvent, error)
	ObjectEventSummaries(ctx context.Context, cursor slabs.Cursor, limit int) ([]sdk.ObjectEventSummary, error)
	OptimalDataSize(ctx context.Context) (int64, error)
	Upload(ctx context.Context, obj *sdk.Object, r io.Reader, opts ...sdk.UploadOption) (*sdk.Object, error)
	UploadPacked(ctx context.Context, opts ...sdk.UploadOption) (PackedUpload, error)
	PinObject(ctx context.Context, obj *sdk.Object) error
	PruneSlabs(ctx context.Context, before time.Time) error
	SealObject(obj *sdk.Object) (sdk.SealedObject, error)
	UnsealObject(sealed sdk.SealedObject) (*sdk.Object, error)
}

// Store represents the storage backend used by the Sia backend.
type Store interface {
	// ValidVersionID reports whether id has the form of a version ID the store
	// issues.
	ValidVersionID(id string) bool

	// user and access key management
	CreateUser(name string) error
	DeleteUser(name string) error
	ListUsers() ([]string, error)
	CreateAccessKey(userName, accessKeyID, secretKey string) error
	DeleteAccessKey(accessKeyID string) error
	ListAccessKeys(userName *string) ([]s3.AccessKeyMetadata, error)
	LoadSecret(accessKeyID string) (secret, userName string, err error)

	AllFilenames() ([]string, error)
	CopyObject(srcBucket s3.BucketID, srcName string, srcVersion s3.VersionRequest, dstBucket s3.BucketID, dstName string, opts s3.CopyObjectOptions) (*s3.CopyObjectResult, objects.OrphanedFile, error)
	CreateBucket(accessKeyID, name string, objectLock bool) error
	DeleteBucket(bucket s3.BucketID) error
	DeleteObject(bucket s3.BucketID, objectID s3.ObjectID, bypass bool) (string, bool, objects.OrphanedFile, error)
	DeleteObjects(bucket s3.BucketID, objectIDs []s3.ObjectID, bypass bool) ([]objects.DeleteResult, error)
	GetObject(bucket s3.BucketID, object string, version s3.VersionRequest, partNumber *int32) (*objects.Object, error)
	GetObjectWithTags(bucket s3.BucketID, object string, version s3.VersionRequest, partNumber *int32) (*objects.Object, error)
	DiskUsage() (uint64, error)
	BucketAccessInfo(name string) (s3.BucketAccessInfo, error)
	GetBucketVersioning(bucket s3.BucketID) (string, error)
	PutBucketVersioning(bucket s3.BucketID, status string) error
	GetBucketObjectLockConfiguration(bucket s3.BucketID) (s3.ObjectLockConfiguration, error)
	PutBucketObjectLockConfiguration(bucket s3.BucketID, config s3.ObjectLockConfiguration) error
	GetObjectLegalHold(bucket s3.BucketID, name string, version s3.VersionRequest) (string, error)
	GetObjectRetention(bucket s3.BucketID, name string, version s3.VersionRequest) (s3.ObjectLockState, error)
	PutObjectLegalHold(bucket s3.BucketID, name string, version s3.VersionRequest, status string) error
	PutObjectRetention(bucket s3.BucketID, name string, version s3.VersionRequest, retention s3.ObjectLockState, bypass bool) error
	PutBucketPolicy(bucket s3.BucketID, document string) error
	DeleteBucketPolicy(bucket s3.BucketID) error
	GetBucketTagging(bucket s3.BucketID) (s3.TagSet, error)
	PutBucketTagging(bucket s3.BucketID, tags s3.TagSet) error
	DeleteBucketTagging(bucket s3.BucketID) error
	GetObjectTagging(bucket s3.BucketID, name string, version s3.VersionRequest) (s3.ObjectTagging, error)
	PutObjectTagging(bucket s3.BucketID, name string, version s3.VersionRequest, tags s3.TagSet) (string, error)
	DeleteObjectTagging(bucket s3.BucketID, name string, version s3.VersionRequest) (string, error)
	ObjectsCursor() (slabs.Cursor, error)
	SetObjectsCursor(cursor slabs.Cursor) error
	ListBuckets(accessKeyID string) ([]s3.BucketInfo, error)
	ListObjects(bucket s3.BucketID, prefix s3.Prefix, page s3.ListObjectsPage) (*s3.ObjectsListResult, error)
	ListObjectVersions(bucket s3.BucketID, prefix s3.Prefix, page s3.ListObjectVersionsPage) (*s3.ObjectVersionsListResult, error)
	ObjectAttributes(bucket s3.BucketID, name string, version s3.VersionRequest, page *s3.ListPartsPage) (*s3.ObjectAttributes, error)
	ObjectPartsByName(bucket s3.BucketID, name, versionID string) ([]objects.Part, error)
	ObjectsForUpload() ([]objects.ObjectForUpload, error)
	OrphanedObjects(limit int) ([]types.Hash256, error)
	PutObject(bucket s3.BucketID, name string, opts objects.PutOptions) (string, objects.OrphanedFile, error)
	MarkObjectUploaded(bucket s3.BucketID, name, versionID string, contentMD5 [16]byte, sealed sdk.SealedObject, pinBefore time.Time) error
	MarkObjectPinned(siaObjectID types.Hash256) ([]objects.OrphanedFile, error)
	ScheduleObjectForReupload(siaObjectID types.Hash256) error
	ObjectsForPinning(now time.Time, limit int) ([]objects.UnpinnedObject, error)
	NextPinningAttempt() (time.Time, bool, error)
	RescheduleUnpinnedObject(siaObjectID types.Hash256, nextAttemptAt time.Time) error
	UpdateSiaObjects(siaObjects []objects.SiaObject) (int64, error)
	RemoveOrphanedObject(objectID types.Hash256) error
	AbortMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID) (int64, error)
	AddMultipartPart(bucket s3.BucketID, name string, uploadID s3.UploadID, filename string, partNumber int, contentMD5 [16]byte, contentLength int64, checksum []byte) (string, int64, error)
	CreateMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID, meta map[string]string, tags s3.TagSet, lock *s3.ObjectLockState, checksum objects.MultipartChecksum) error
	CompleteMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID, parts []objects.Part, checksum *s3.ObjectChecksum, preconditions s3.ObjectPreconditions) (string, objects.OrphanedFile, []objects.Part, error)
	GetPart(bucket s3.BucketID, name string, uploadID s3.UploadID, partNumber int) (*objects.MultipartPart, error)
	MultipartUploadSize(bucket s3.BucketID, name string, uploadID s3.UploadID) (uint64, error)
	ListMultipartUploads(bucket s3.BucketID, prefix s3.Prefix, page s3.ListMultipartUploadsPage) (*s3.ListMultipartUploadsResult, error)
	ListParts(bucket s3.BucketID, name string, uploadID s3.UploadID, partNumberMarker int, maxParts int64) (*s3.ListPartsResult, error)
	MultipartParts(bucket s3.BucketID, name string, uploadID s3.UploadID) (objects.MultipartChecksum, []objects.Part, error)
	MultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID) (*objects.MultipartUpload, error)
	MultipartUploadChecksum(bucket s3.BucketID, name string, uploadID s3.UploadID) (objects.MultipartChecksum, error)
	UploadStats() (s3.UploadStats, error)

	PutBucketLifecycleConfiguration(bucket s3.BucketID, config string) error
	GetBucketLifecycleConfiguration(bucket s3.BucketID) (string, error)
	DeleteBucketLifecycleConfiguration(bucket s3.BucketID) error
	AllBucketLifecycleConfigurations() ([]BucketLifecycleConfiguration, error)
	AbortMultipartUploads(bucket s3.BucketID, prefix string, before time.Time, limit int) ([]AbortedUpload, error)
	ExpireObjects(bucket s3.BucketID, prefix string, sizeGreaterThan, sizeLessThan *int64, tags s3.TagSet, before time.Time, limit int) (int, []objects.OrphanedFile, error)
	ExpireNoncurrentVersions(bucket s3.BucketID, prefix string, sizeGreaterThan, sizeLessThan *int64, tags s3.TagSet, retain int, before time.Time, limit int) (int, []objects.OrphanedFile, error)
	ExpireDeleteMarkers(bucket s3.BucketID, prefix string, before time.Time, limit int) (int, []objects.OrphanedFile, error)

	Backup(ctx context.Context, destPath string) (int64, error)
	DBVersion() int64

	AdoptSnapshot(objectID types.Hash256, createdAt time.Time, gen, objectCount int64, scheduled bool) (s3.Snapshot, error)
	CreateSnapshot(scheduled bool) (s3.Snapshot, int64, error)
	DeleteSnapshotsBySiaObject(objectID types.Hash256) (int64, error)
	HasSnapshotObject(objectID types.Hash256) (bool, error)
	ListSnapshots() ([]s3.Snapshot, error)
	MarkSnapshotPinned(objectID types.Hash256) error
	MarkSnapshotPinning(id int64, objectID types.Hash256, objectCount int64) error
	RollbackIncompleteSnapshots() (int64, error)
	RollbackSnapshot(id int64) error
	SnapshotSchedule() (s3.SnapshotSchedule, error)
	SnapshotsForDeletion(before time.Time) ([]types.Hash256, error)
	UpdateSnapshotSchedule(sched s3.SnapshotSchedule) error
	UpdateSnapshotScheduleSince(sched s3.SnapshotSchedule, since time.Time) error
}

// New creates a new Sia backend instance.
func New(ctx context.Context, sdk SDK, store Store, directory string, opts ...Option) (*Sia, error) {
	sia := &Sia{
		sdk:   sdk,
		store: store,

		directory:             directory,
		uploadWastePct:        DefaultUploadWastePct,
		uploadThreads:         DefaultUploadThreads,
		uploadDeadline:        DefaultUploadDeadline,
		lifecycleLoopInterval: defaultLifecycleLoopInterval,
		lifecycleDayDuration:  defaultLifecycleDayDuration,
		diskUsageTimeout:      defaultDiskUsageTimeout,
		diskSpace:             diskSpace,
		lockedUploads:         make(map[string]*lockedUpload),

		logger: zap.NewNop(),
		tg:     threadgroup.New(),
	}
	sia.diskUsageWake = make(chan struct{})
	sia.uploadWake = make(chan struct{}, 1)
	sia.pinWake = make(chan struct{}, 1)
	sia.orphanWake = make(chan struct{}, 1)
	sia.snapshotWake = make(chan struct{}, 1)
	for _, opt := range opts {
		opt(sia)
	}
	if sia.uploadWastePct <= 0 {
		return nil, errors.New("upload waste percentage must be greater than 0")
	} else if sia.uploadThreads < 0 {
		return nil, fmt.Errorf("upload threads must not be negative, got %d", sia.uploadThreads)
	} else if sia.uploadDeadline < 0 {
		return nil, fmt.Errorf("upload deadline must not be negative, got %s", sia.uploadDeadline)
	}
	if sia.uploadThreads == 0 {
		sia.uploadThreads = DefaultUploadThreads
	}

	dir := filepath.Join(sia.directory, UploadsDirectory)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create directory %q: %w", dir, err)
	}
	diskUsage, err := sia.store.DiskUsage()
	if err != nil {
		return nil, fmt.Errorf("failed to determine disk usage: %w", err)
	}
	sia.diskUsage = diskUsage

	// initialize optimal upload size
	optimalSize, err := sia.sdk.OptimalDataSize(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to determine optimal upload size: %w", err)
	}
	sia.uploadOptimalSize = optimalSize

	// clean up any orphaned uploads on startup
	deleted, err := sia.deleteOrphanedUploads()
	if err != nil {
		return nil, fmt.Errorf("failed to delete orphaned uploads: %w", err)
	} else if deleted > 0 {
		sia.logger.Info("removed orphaned uploads", zap.Int("removed", deleted))
	}

	// recreate the tmp dir to remove files left behind by a crash
	tmpDir := filepath.Join(sia.directory, TmpDirectory)
	if err := os.RemoveAll(tmpDir); err != nil {
		return nil, fmt.Errorf("failed to remove tmp directory: %w", err)
	} else if err := os.MkdirAll(tmpDir, 0700); err != nil {
		return nil, fmt.Errorf("failed to create tmp directory: %w", err)
	}

	// roll back snapshots whose object was never uploaded. One left awaiting
	// its pin is completed by the sync loop if the pin landed and reaped by
	// the deletion pass otherwise
	if deleted, err := sia.store.RollbackIncompleteSnapshots(); err != nil {
		return nil, fmt.Errorf("failed to roll back incomplete snapshots: %w", err)
	} else if deleted > 0 {
		sia.logger.Info("rolled back incomplete snapshots", zap.Int64("deleted", deleted))
	}

	launchBgLoop := func(loopFn func(context.Context)) error {
		ctx, cancel, err := sia.tg.AddContext(ctx)
		if err != nil {
			return err
		}
		go func() {
			defer cancel()
			loopFn(ctx)
		}()
		return nil
	}

	if err := errors.Join(
		launchBgLoop(sia.processOrphansLoop),
		launchBgLoop(sia.pruneSlabsLoop),
		launchBgLoop(sia.syncMetadataLoop),
		launchBgLoop(sia.uploadLoop),
		launchBgLoop(sia.lifecycleLoop),
		launchBgLoop(sia.snapshotsLoop),
		launchBgLoop(sia.pinLoop),
		launchBgLoop(sia.statsLoop),
	); err != nil {
		return nil, err
	}

	return sia, nil
}

// Close shuts down the Sia backend and waits for background goroutines.
func (s *Sia) Close() error {
	s.tg.Stop()
	return nil
}

// CreateSnapshot flushes pending objects to Sia, then records a snapshot,
// backs up the database, uploads it gzip compressed to Sia as a tagged
// snapshot object, pins it, and marks the record pinned. On failure the
// snapshot is rolled back.
func (s *Sia) CreateSnapshot(ctx context.Context) (s3.Snapshot, error) {
	return s.createSnapshot(ctx, false)
}

// createSnapshot implements CreateSnapshot with the scheduled flag.
func (s *Sia) createSnapshot(ctx context.Context, scheduled bool) (_ s3.Snapshot, err error) {
	// a snapshot backs up the metadata database, which stays worth capturing
	// when an object cannot be flushed, so a failed flush is reported and the
	// snapshot continues
	if err := s.FlushObjects(ctx); err != nil {
		if ctx.Err() != nil {
			return s3.Snapshot{}, fmt.Errorf("failed to flush objects before snapshot: %w", err)
		}
		s.logger.Warn("failed to flush objects before snapshot", zap.Error(err))
	}
	if stats, sErr := s.store.UploadStats(); sErr != nil {
		s.logger.Warn("failed to read upload stats before snapshot", zap.Error(sErr))
	} else if stats.PendingObjects > 0 || stats.UnpinnedObjects > 0 || stats.MultipartUploads > 0 {
		s.logger.Warn("snapshot does not cover objects not yet pinned or multipart uploads in progress",
			zap.Int64("pendingObjects", stats.PendingObjects),
			zap.Int64("pendingSize", stats.PendingSize),
			zap.Int64("unpinnedObjects", stats.UnpinnedObjects),
			zap.Int64("multipartUploads", stats.MultipartUploads))
	}

	snap, gen, err := s.store.CreateSnapshot(scheduled)
	if err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to create snapshot: %w", err)
	}

	defer func() {
		if err == nil {
			return
		}
		// a record whose pin may have reached the network is marked for
		// deletion rather than removed
		if dErr := s.store.RollbackSnapshot(snap.ID); dErr != nil {
			s.logger.Error("failed to roll back snapshot", zap.Int64("snapshotID", snap.ID), zap.Error(dErr))
			return
		}
		s.wakeOrphanLoop()
	}()

	tmp := filepath.Join(s.directory, TmpDirectory, fmt.Sprintf("snapshot-%x.tmp", frand.Bytes(8)))
	backupStart := time.Now()
	objectCount, err := s.store.Backup(ctx, tmp)
	if err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to back up database: %w", err)
	}
	defer func() {
		if rErr := os.Remove(tmp); rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
			s.logger.Warn("failed to remove snapshot file", zap.String("path", tmp), zap.Error(rErr))
		}
	}()

	backupDuration := time.Since(backupStart)
	var imageSize int64
	if info, sErr := os.Stat(tmp); sErr != nil {
		s.logger.Warn("failed to stat snapshot file", zap.Error(sErr))
	} else {
		imageSize = info.Size()
	}
	s.logger.Info("snapshot backup complete",
		zap.Int64("snapshotID", snap.ID),
		zap.Duration("elapsed", backupDuration),
		zap.Int64("imageSize", imageSize),
		zap.Int64("objectCount", objectCount))

	meta, err := json.Marshal(objects.SnapshotMetadata{
		Type:        objects.SnapshotType,
		CreatedAt:   snap.CreatedAt,
		DBVersion:   s.store.DBVersion(),
		Encoding:    objects.SnapshotEncodingGzip,
		Generation:  gen,
		ObjectCount: objectCount,
		S3DVersion:  build.Version(),
		Scheduled:   scheduled,
	})
	if err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to marshal snapshot metadata: %w", err)
	}

	f, err := os.Open(tmp)
	if err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to open snapshot file: %w", err)
	}
	defer f.Close()

	// compress the snapshot during upload since database files compress well
	// and Sia storage is paid per byte
	pr, pw := io.Pipe()
	compressed := new(atomic.Int64)
	go func() {
		// the compressor emits a few hundred bytes at a time and the pipe has
		// no buffer of its own, so batch the writes the uploader reads
		bw := bufio.NewWriterSize(countingWriter{w: pw, n: compressed}, 1<<20)
		gw := gzip.NewWriter(bw)
		if _, err := io.Copy(gw, f); err != nil {
			pw.CloseWithError(fmt.Errorf("failed to compress snapshot: %w", err))
			return
		}
		if err := gw.Close(); err != nil {
			pw.CloseWithError(err)
			return
		}
		pw.CloseWithError(bw.Flush())
	}()
	// closing the read side unblocks the compressor if the upload aborts early
	defer pr.Close()

	obj, err := s.sdk.Upload(ctx, sdk.NewEmptyObject().WithMetadata(meta), pr,
		sdk.WithUploadProgress(s.shardProgress))
	if err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to upload snapshot: %w", err)
	}

	sealed, err := s.sdk.SealObject(obj)
	if err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to seal snapshot object: %w", err)
	}
	objectID := sealed.ID()

	// record the object before the pin can reach the indexer, so a crash
	// during the pin leaves a record claiming it
	if err := s.store.MarkSnapshotPinning(snap.ID, objectID, objectCount); err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to record snapshot object: %w", err)
	}
	if err := s.sdk.PinObject(ctx, obj); err != nil {
		return s3.Snapshot{}, fmt.Errorf("failed to pin snapshot: %w", err)
	}
	// the sync loop may have observed the pin and completed the snapshot already
	if err := s.store.MarkSnapshotPinned(objectID); err != nil && !errors.Is(err, s3.ErrSnapshotNotFound) {
		return s3.Snapshot{}, fmt.Errorf("failed to mark snapshot pinned: %w", err)
	}
	snap.SiaObjectID = objectID
	snap.ObjectCount = objectCount

	s.logger.Info("snapshot complete",
		zap.Int64("snapshotID", snap.ID),
		zap.Stringer("objectID", &snap.SiaObjectID),
		zap.Duration("backup", backupDuration),
		zap.Duration("total", time.Since(backupStart)),
		zap.Int64("imageSize", imageSize),
		zap.Int64("uploadedSize", compressed.Load()))
	return snap, nil
}

// countingWriter totals the bytes written through it.
type countingWriter struct {
	w io.Writer
	n *atomic.Int64
}

func (c countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n.Add(int64(n))
	return n, err
}

// isObjectNotFound reports whether err indicates the object does not exist on
// the indexer. The SDK transports errors over HTTP, so the sentinel is matched
// by string.
func isObjectNotFound(err error) bool {
	return err != nil && strings.Contains(err.Error(), slabs.ErrObjectNotFound.Error())
}

// isCancelled reports whether err is ctx's own cancellation rather than an
// independent failure that coincided with it. The SDK returns the context's
// cause for a cancelled call.
func isCancelled(ctx context.Context, err error) bool {
	return err != nil && ctx.Err() != nil && (errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx)))
}

// wakeOrphanLoop signals the orphan loop to run without waiting for its tick.
func (s *Sia) wakeOrphanLoop() {
	select {
	case s.orphanWake <- struct{}{}:
	default:
	}
}

// DeleteSnapshot unpins a snapshot's Sia object from the network and removes
// its record, releasing the orphaned objects it was withholding.
func (s *Sia) DeleteSnapshot(ctx context.Context, objectID types.Hash256) error {
	// an arbitrary id would unpin live object data
	if known, err := s.store.HasSnapshotObject(objectID); err != nil {
		return fmt.Errorf("failed to look up snapshot: %w", err)
	} else if !known {
		return s3.ErrSnapshotNotFound
	}

	// an unreferenced Sia object is never collected
	if err := s.sdk.DeleteObject(ctx, objectID); err != nil && !isObjectNotFound(err) {
		return fmt.Errorf("failed to unpin snapshot object: %w", err)
	}

	// the sync loop may have already removed the record in response to the
	// unpin above, so a missing row means the delete is done rather than absent
	if _, err := s.store.DeleteSnapshotsBySiaObject(objectID); err != nil {
		return fmt.Errorf("failed to delete snapshot: %w", err)
	}
	s.logger.Info("deleted snapshot", zap.Stringer("objectID", &objectID))

	s.wakeOrphanLoop()
	return nil
}

// ListSnapshots returns the recorded database snapshots and whether the last
// metadata sync drained the network's event stream.
func (s *Sia) ListSnapshots(_ context.Context) (s3.SnapshotList, error) {
	synced := s.synced.Load()
	snapshots, err := s.store.ListSnapshots()
	if err != nil {
		return s3.SnapshotList{}, err
	}
	return s3.SnapshotList{Synced: synced, Snapshots: snapshots}, nil
}

// processOrphansLoop periodically processes orphaned objects.
func (s *Sia) processOrphansLoop(ctx context.Context) {
	t := time.NewTicker(orphanLoopInterval)
	defer t.Stop()

	for {
		s.processSnapshotDeletions(ctx, time.Now())
		s.ProcessOrphans(ctx)
		if ctx.Err() != nil {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-s.orphanWake:
		case <-t.C:
		}
	}
}

// pruneSlabsLoop unpins slabs that are no longer referenced by an object at
// startup and then once per interval. Deleting an object already unpins the
// slabs it was the last reference to, so this only catches slabs left behind by
// an upload that never pinned its object.
func (s *Sia) pruneSlabsLoop(ctx context.Context) {
	t := time.NewTicker(pruneSlabsInterval)
	defer t.Stop()

	for {
		s.logger.Info("pruning orphaned slabs")
		start := time.Now()
		// slabs are pinned before their object, so anything newer than
		// pinDeadline may still belong to an upload that is retrying its pin
		if err := s.sdk.PruneSlabs(ctx, time.Now().Add(-pinDeadline)); isCancelled(ctx, err) {
			return
		} else if err != nil {
			s.logger.Error("failed to prune slabs", zap.Error(err))
		} else {
			s.logger.Info("finished pruning orphaned slabs from Sia network", zap.Duration("elapsed", time.Since(start)))
		}

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// processSnapshotDeletions unpins the objects of snapshots marked for deletion
// and of snapshots a crash left awaiting their pin, and removes each record
// once the indexer reports its object gone. Only records past
// snapshotConfirmDelay are handled, so a not found reply is final. Like orphan
// processing it waits for a metadata sync first, the sync completes a record
// whose pin landed rather than leaving it to be reaped.
func (s *Sia) processSnapshotDeletions(ctx context.Context, now time.Time) {
	if !s.synced.Load() {
		s.logger.Debug("deferring snapshot deletions until object metadata is synced")
		return
	}

	ids, err := s.store.SnapshotsForDeletion(now.Add(-snapshotConfirmDelay))
	if err != nil {
		s.logger.Error("failed to fetch snapshots awaiting deletion", zap.Error(err))
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if err := s.sdk.DeleteObject(ctx, id); isCancelled(ctx, err) {
			return
		} else if err == nil {
			// unpinned now, a later pass or the sync loop confirms the deletion
			s.logger.Info("unpinned snapshot object", zap.Stringer("objectID", &id))
		} else if !isObjectNotFound(err) {
			s.logger.Error("failed to unpin snapshot object", zap.Stringer("objectID", &id), zap.Error(err))
		} else if _, err := s.store.DeleteSnapshotsBySiaObject(id); err != nil {
			s.logger.Error("failed to delete snapshot", zap.Stringer("objectID", &id), zap.Error(err))
		} else {
			s.logger.Info("deleted snapshot", zap.Stringer("objectID", &id))
		}
	}
}

// ProcessOrphans unpins orphaned objects from the indexer and removes them
// from the orphaned_objects table in batches. Processing waits for a metadata
// sync to complete first, the network may hold snapshots that reference
// orphaned objects but are not adopted yet.
//
// NOTE: there is no race condition with re-uploaded objects here because
// re-uploading an object always creates a new ID. The only way to create
// duplicate IDs is via copying, and once an object is orphaned it can no
// longer be copied.
func (s *Sia) ProcessOrphans(ctx context.Context) {
	if !s.synced.Load() {
		s.logger.Debug("deferring orphan processing until object metadata is synced")
		return
	}

	const batchSize = 100
	var totalUnpinned int
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		orphans, err := s.store.OrphanedObjects(batchSize)
		if err != nil {
			s.logger.Error("failed to fetch orphaned objects", zap.Error(err))
			return
		}
		for _, id := range orphans {
			select {
			case <-ctx.Done():
				return
			default:
			}

			if err := s.sdk.DeleteObject(ctx, id); isCancelled(ctx, err) {
				return
			} else if err != nil && !isObjectNotFound(err) {
				s.logger.Error("failed to unpin object from indexer", zap.Error(err), zap.Stringer("objectID", &id))
				return
			}
			if err := s.store.RemoveOrphanedObject(id); err != nil {
				s.logger.Error("failed to remove orphaned object", zap.Error(err), zap.Stringer("objectID", &id))
				return
			}
			s.logger.Debug("processed orphaned object", zap.Stringer("objectID", &id))
			totalUnpinned++
		}
		if len(orphans) < batchSize {
			break
		}
	}
	if totalUnpinned > 0 {
		s.logger.Info("processed orphaned objects", zap.Int("unpinned", totalUnpinned))
	}
}

// LoadSecret loads the secret key for the given access key ID and the name of
// the user it belongs to, which is the user's S3 owner ID.
func (s *Sia) LoadSecret(_ context.Context, accessKeyID string) (auth.SecretAccessKey, string, error) {
	secret, userName, err := s.store.LoadSecret(accessKeyID)
	if err != nil {
		return nil, "", err
	}
	return auth.SecretAccessKey(secret), userName, nil
}

func (s *Sia) deleteOrphanedUploads() (int, error) { //nolint:revive
	// fetch all files on disk
	entries, err := os.ReadDir(s.uploadDir())
	if err != nil {
		s.logger.Error("failed to read uploads directory", zap.Error(err))
		return 0, err
	}

	// fetch all filenames from store
	filenames, err := s.store.AllFilenames()
	if err != nil {
		s.logger.Error("failed to fetch filenames from store", zap.Error(err))
		return 0, err
	}

	// build lookup table
	lookup := make(map[string]struct{})
	for _, filename := range filenames {
		lookup[filename] = struct{}{}
	}

	// remove unreferenced files
	var removed int
	for _, entry := range entries {
		if _, ok := lookup[entry.Name()]; !ok {
			path := filepath.Join(s.uploadDir(), entry.Name())
			s.logger.Warn("removing orphaned upload", zap.String("path", path))
			if _, err := s.removeUpload(path, 0); err != nil {
				s.logger.Error("failed to remove orphaned upload", zap.String("path", path), zap.Error(err))
				continue
			}
			removed++
		}
	}
	return removed, nil
}

// syncMetadataLoop periodically syncs object metadata from the indexer.
func (s *Sia) syncMetadataLoop(ctx context.Context) {
	t := time.NewTicker(syncMetadataInterval)
	defer t.Stop()

	for {
		s.syncMetadata(ctx)

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// syncFailed logs a failure that cut a metadata sync short and gates orphan
// processing again. A sync that did not reach the end of the event stream
// cannot prove that every published snapshot event was consumed.
func (s *Sia) syncFailed(msg string, fields ...zap.Field) {
	s.logger.Error(msg, fields...)
	s.synced.Store(false)
}

// syncMetadata fetches object events from the indexer since the last sync
// and applies metadata updates to local objects.
func (s *Sia) syncMetadata(ctx context.Context) { //nolint:revive
	// fetch the cursor
	cursor, err := s.store.ObjectsCursor()
	if err != nil {
		s.syncFailed("failed to get objects cursor", zap.Error(err))
		return
	}

	// fetch and apply events one batch at a time, advancing the cursor as
	// each batch is applied
	var synced int
	for ctx.Err() == nil {
		next, n, more := s.syncBatch(ctx, cursor)
		synced += n
		if !more {
			break
		}
		cursor = next
	}

	if synced > 0 {
		s.logger.Info("synced object metadata", zap.Int("synced", synced))
	}
}

// syncBatch consumes one batch of object events and advances the cursor past
// the consumed events. It returns the next cursor, the number of objects
// updated, and whether another batch should be fetched.
func (s *Sia) syncBatch(ctx context.Context, cursor slabs.Cursor) (slabs.Cursor, int, bool) {
	const batchSize = 100

	events, err := s.sdk.ObjectEvents(ctx, cursor, batchSize)
	if isCancelled(ctx, err) {
		// the sync stopped short of the end of the stream
		s.synced.Store(false)
		return cursor, 0, false
	} else if err != nil {
		s.syncFailed("failed to fetch object events", zap.Error(err))
		return cursor, 0, false
	}

	if len(events) == 0 {
		// every published snapshot event is consumed so orphan processing
		// is safe. Only a gate that was closed leaves the orphan loop
		// waiting on a wake
		if !s.synced.Swap(true) {
			s.wakeOrphanLoop()
			s.wakeSnapshotLoop()
		}
		return cursor, 0, false
	}

	// consume events in order, stopping at the first snapshot object that
	// can't be handled yet so it is retried on the next sync
	var batch []objects.SiaObject
	processed := 0
	for _, ev := range events {
		if ev.Deleted {
			// drop snapshots whose backup object was deleted on the
			// indexer so they stop withholding orphans
			if n, err := s.store.DeleteSnapshotsBySiaObject(ev.ID); err != nil {
				s.syncFailed("failed to delete snapshot for deleted object", zap.Stringer("objectID", &ev.ID), zap.Error(err))
				break
			} else if n > 0 {
				s.logger.Info("deleted snapshot for deleted object", zap.Stringer("objectID", &ev.ID))
			}
			processed++
			continue
		} else if ev.Object == nil {
			s.logger.Warn("skipping event with nil object", zap.Stringer("objectID", &ev.ID))
			processed++
			continue
		} else if meta, ok := snapshotMetadata(ev.Object.Metadata()); ok {
			if !s.handleSnapshotObject(ev.ID, meta) {
				break
			}
			processed++
			continue
		}

		sealed, err := s.sdk.SealObject(ev.Object)
		if err != nil {
			// Breaking leaves the cursor on this event, so the sync retries it
			// rather than moving past it. Sealing can only fail when the bridge
			// to the native side is down, so the next object would fail too.
			s.syncFailed("failed to seal object", zap.Stringer("objectID", &ev.ID), zap.Error(err))
			break
		}
		batch = append(batch, objects.SiaObject{ID: sealed.ID(), Sealed: sealed})
		processed++
	}

	var synced int
	if len(batch) > 0 {
		n, err := s.store.UpdateSiaObjects(batch)
		if err != nil {
			s.syncFailed("failed to batch update Sia objects", zap.Error(err))
			return cursor, 0, false
		}
		synced = int(n)
	}

	// advance the cursor past the consumed events only
	if processed == 0 {
		return cursor, synced, false
	}
	last := events[processed-1]
	cursor = slabs.Cursor{After: last.UpdatedAt, Key: last.ID}
	if err := s.store.SetObjectsCursor(cursor); err != nil {
		s.syncFailed("failed to update objects cursor", zap.Error(err))
		return cursor, synced, false
	}
	return cursor, synced, processed == len(events)
}

// snapshotMetadata parses the object's metadata and reports whether it tags
// the object as a snapshot.
func snapshotMetadata(raw []byte) (objects.SnapshotMetadata, bool) {
	var meta objects.SnapshotMetadata
	if len(raw) == 0 || json.Unmarshal(raw, &meta) != nil {
		return objects.SnapshotMetadata{}, false
	}
	return meta, meta.Type == objects.SnapshotType
}

// handleSnapshotObject checks a snapshot object against the local
// records, completes a record a crash left awaiting its pin, and adopts the
// object when no record exists rather than unpinning it, e.g. after restoring
// from a backup made by a previous database. It reports whether the event was
// handled. Metadata s3d can't have written is ignored, leaving the object
// pinned.
func (s *Sia) handleSnapshotObject(objectID types.Hash256, meta objects.SnapshotMetadata) bool {
	if err := meta.Validate(); err != nil {
		// adopting would withhold every orphan the object might reference
		s.logger.Warn("ignoring malformed snapshot object", zap.Stringer("objectID", &objectID), zap.Error(err))
		return true
	}
	// complete a record awaiting its pin first, the known check would skip it
	if err := s.store.MarkSnapshotPinned(objectID); err == nil {
		s.logger.Info("completed snapshot", zap.Stringer("objectID", &objectID))
		return true
	} else if !errors.Is(err, s3.ErrSnapshotNotFound) {
		s.syncFailed("failed to complete snapshot", zap.Stringer("objectID", &objectID), zap.Error(err))
		return false
	}

	// a known object is already pinned or marked for deletion
	if known, err := s.store.HasSnapshotObject(objectID); err != nil {
		s.syncFailed("failed to check snapshot object", zap.Stringer("objectID", &objectID), zap.Error(err))
		return false
	} else if known {
		return true
	}

	snap, err := s.store.AdoptSnapshot(objectID, meta.CreatedAt, meta.Generation, meta.ObjectCount, meta.Scheduled)
	if err != nil {
		s.syncFailed("failed to adopt snapshot object", zap.Stringer("objectID", &objectID), zap.Error(err))
		return false
	}
	s.logger.Info("adopted snapshot object", zap.Int64("snapshotID", snap.ID), zap.Stringer("objectID", &objectID))
	return true
}
