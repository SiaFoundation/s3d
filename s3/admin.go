package s3

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/SiaFoundation/s3d/internal/prometheus"
	"github.com/SiaFoundation/s3d/s3/auth"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/robfig/cron/v3"
	"go.sia.tech/core/types"
	"go.sia.tech/jape"
)

var (
	// ErrSnapshotNotFound is returned when deleting a snapshot that does not exist.
	ErrSnapshotNotFound = errors.New("snapshot not found")

	// ErrUserAlreadyExists is returned when creating a user that already exists.
	ErrUserAlreadyExists = errors.New("user already exists")

	// ErrReservedUserName is returned when creating a user whose name bucket
	// policies use for anonymous callers.
	ErrReservedUserName = errors.New("user name is reserved")

	// ErrUserNotFound is returned when a user does not exist.
	ErrUserNotFound = errors.New("user not found")

	// ErrUserHasBuckets is returned when deleting a user that still owns buckets.
	ErrUserHasBuckets = errors.New("user still owns buckets")

	// ErrAccessKeyAlreadyExists is returned when creating an access key that
	// already exists.
	ErrAccessKeyAlreadyExists = errors.New("access key already exists")

	// ErrAccessKeyNotFound is returned when an access key does not exist.
	ErrAccessKeyNotFound = errors.New("access key not found")
)

// the default page size of the admin object listings
const defaultAdminListLimit = 100

// the largest admin request body, the same limit jape.Context.Decode uses
const maxAdminJSONBody = 1e7 // 10 MB

var rejectAdminNulls = json.UnmarshalFromFunc(func(dec *jsontext.Decoder, _ any) error {
	if dec.PeekKind() == 'n' {
		return errors.New("null is not allowed in admin requests")
	}
	return errors.ErrUnsupported
})

// AdminBackend defines the interface the admin API is served from. Bucket
// configuration and listings are served through the embedded [Backend].
type AdminBackend interface {
	Backend

	// UploadStats returns statistics about the background upload pipeline.
	UploadStats(ctx context.Context) (UploadStats, error)

	// FlushObjects uploads all pending objects to Sia regardless of padding,
	// rather than waiting for the background pipeline to batch them into
	// efficiently packed slabs. It blocks until the uploads complete.
	FlushObjects(ctx context.Context) error

	// CreateSnapshot backs up the database, uploads it to Sia as a tagged
	// snapshot object, and records the object ID.
	CreateSnapshot(ctx context.Context) (Snapshot, error)

	// ListSnapshots returns the recorded database snapshots and whether the
	// last metadata sync drained the network's event stream.
	ListSnapshots(ctx context.Context) (SnapshotList, error)

	// DeleteSnapshot unpins a snapshot's Sia object from the network and
	// removes its record, releasing the orphaned objects it was withholding.
	//
	// - If no such snapshot exists, [ErrSnapshotNotFound] must be returned.
	DeleteSnapshot(ctx context.Context, objectID types.Hash256) error

	// SnapshotSchedule returns the snapshot schedule.
	SnapshotSchedule(ctx context.Context) (SnapshotSchedule, error)

	// UpdateSnapshotSchedule replaces the snapshot schedule.
	UpdateSnapshotSchedule(ctx context.Context, sched SnapshotSchedule) error

	// CreateUser creates a user with the given name.
	//
	// - If the user already exists, [ErrUserAlreadyExists] must be returned.
	CreateUser(ctx context.Context, name string) error

	// DeleteUser deletes the user with the given name and their access keys.
	//
	// - If the user does not exist, [ErrUserNotFound] must be returned.
	//
	// - If the user still owns buckets, [ErrUserHasBuckets] must be returned.
	DeleteUser(ctx context.Context, name string) error

	// ListUsers returns the names of all users.
	ListUsers(ctx context.Context) ([]string, error)

	// CreateAccessKey creates an access key pair for the given user.
	//
	// - If the user does not exist, [ErrUserNotFound] must be returned.
	//
	// - If the access key ID is taken, [ErrAccessKeyAlreadyExists] must be
	//   returned.
	CreateAccessKey(ctx context.Context, userName, accessKeyID, secretKey string) error

	// DeleteAccessKey deletes the access key with the given ID.
	//
	// - If the access key does not exist, [ErrAccessKeyNotFound] must be
	//   returned.
	DeleteAccessKey(ctx context.Context, accessKeyID string) error

	// ListAccessKeys returns the access keys of the given user, or of every
	// user when userName is nil.
	ListAccessKeys(ctx context.Context, userName *string) ([]AccessKeyMetadata, error)

	// ListAllBuckets returns the buckets of every user, sorted by name.
	ListAllBuckets(ctx context.Context) ([]AdminBucket, error)

	// AdminBucket returns the bucket with the given name.
	//
	// - If the bucket does not exist, [ErrNoSuchBucket] must be returned.
	AdminBucket(ctx context.Context, name string) (AdminBucket, error)

	// CreateBucketForUser creates a bucket owned by the given user. Object lock
	// also enables versioning.
	//
	// - If the user does not exist, [ErrUserNotFound] must be returned.
	//
	// - If the bucket exists and is owned by the user,
	//   [ErrBucketAlreadyOwnedByYou] must be returned. If it is owned by another
	//   user, [ErrBucketAlreadyExists] must be returned.
	CreateBucketForUser(ctx context.Context, req CreateBucketRequest) error
}

// Snapshot describes a database snapshot uploaded to Sia. It is returned by the
// [POST] /snapshots endpoint.
type Snapshot struct {
	ID          int64         `json:"-"`
	CreatedAt   time.Time     `json:"createdAt"`
	SiaObjectID types.Hash256 `json:"siaObjectID"`
	ObjectCount int64         `json:"objectCount"`
	Scheduled   bool          `json:"scheduled"`
}

// SnapshotList describes the recorded database snapshots and whether the
// instance has finished syncing with the Sia network. It is returned by the
// [GET] /snapshots endpoint.
type SnapshotList struct {
	Synced    bool       `json:"synced"`
	Snapshots []Snapshot `json:"snapshots"`
}

// SnapshotSchedule defines when snapshots are taken and how many calendar days,
// weeks and months of scheduled snapshots are kept. An empty expression disables
// scheduled snapshots.
type SnapshotSchedule struct {
	Expression  string    `json:"expression"`
	Since       time.Time `json:"since"`
	KeepDaily   int       `json:"keepDaily"`
	KeepWeekly  int       `json:"keepWeekly"`
	KeepMonthly int       `json:"keepMonthly"`
}

// Validate rejects a schedule the snapshot loop cannot apply.
func (sched SnapshotSchedule) Validate() error {
	if sched.KeepDaily < 0 || sched.KeepWeekly < 0 || sched.KeepMonthly < 0 {
		return errors.New("snapshot retention counts must not be negative")
	} else if sched.Expression == "" {
		if sched.KeepDaily != 0 || sched.KeepWeekly != 0 || sched.KeepMonthly != 0 {
			return errors.New("snapshot retention requires a snapshot schedule")
		}
		return nil
	} else if sched.KeepDaily == 0 && sched.KeepWeekly == 0 && sched.KeepMonthly == 0 {
		return errors.New("a snapshot schedule requires at least one positive retention count")
	} else if sched.Since.IsZero() {
		return errors.New("a snapshot schedule must record the time it runs from")
	}
	_, err := ParseSnapshotSchedule(sched.Expression)
	return err
}

// ParseSnapshotSchedule parses a standard five field cron expression or one of
// the @hourly, @daily, @weekly, @monthly and @yearly descriptors. The schedule
// fires in the location of the time it is evaluated against.
func ParseSnapshotSchedule(expr string) (cron.Schedule, error) {
	// the parser panics on a bare time zone prefix and accepts a zero @every
	// interval, which would fire on every tick
	if expr = strings.TrimSpace(expr); strings.Contains(expr, "=") || strings.HasPrefix(expr, "@every") {
		return nil, fmt.Errorf("invalid snapshot schedule %q, expected a cron expression or a descriptor like @daily", expr)
	}
	sched, err := cron.ParseStandard(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid snapshot schedule %q: %w", expr, err)
	} else if sched.Next(time.Now()).IsZero() {
		return nil, fmt.Errorf("invalid snapshot schedule %q, it never fires", expr)
	}
	return sched, nil
}

// AccessKey describes an access key pair and the user it belongs to. It is
// returned by the [POST] /keys endpoint.
type AccessKey struct {
	AccessKeyID string `json:"accessKeyID"`
	SecretKey   string `json:"secretKey"`
	UserName    string `json:"userName"`
}

// AccessKeyMetadata describes an access key without its secret. It is returned
// by the [GET] /keys endpoint.
type AccessKeyMetadata struct {
	AccessKeyID string `json:"accessKeyID"`
	UserName    string `json:"userName"`
}

// AdminBucket describes a bucket and the user that owns it.
type AdminBucket struct {
	Name              string    `json:"name"`
	Owner             string    `json:"owner"`
	CreatedAt         time.Time `json:"createdAt"`
	Versioning        string    `json:"versioning"`
	ObjectLockEnabled bool      `json:"objectLockEnabled"`
	HasPolicy         bool      `json:"hasPolicy"`
}

// BucketTagging is the tag set of a bucket, served by the
// [GET] /buckets/:name/tags endpoint.
type BucketTagging struct {
	Tags TagSet `json:"tags"`
}

// BucketVersioning is the versioning status of a bucket, served by the
// [GET] /buckets/:name/versioning endpoint.
type BucketVersioning struct {
	Status string `json:"status"`
}

// AdminObject describes an object in a bucket listing.
type AdminObject struct {
	Key          string    `json:"key"`
	Size         int64     `json:"size"`
	ETag         string    `json:"etag"`
	LastModified time.Time `json:"lastModified"`
}

// AdminObjectList is a page of a bucket's objects, served by the
// [GET] /buckets/:name/objects endpoint. NextMarker is empty on the last page.
type AdminObjectList struct {
	Objects        []AdminObject `json:"objects"`
	CommonPrefixes []string      `json:"commonPrefixes"`
	NextMarker     string        `json:"nextMarker"`
}

// AdminObjectVersion describes an object version or delete marker in a version
// listing.
type AdminObjectVersion struct {
	Key            string    `json:"key"`
	VersionID      string    `json:"versionID"`
	IsLatest       bool      `json:"isLatest"`
	IsDeleteMarker bool      `json:"isDeleteMarker"`
	Size           int64     `json:"size"`
	ETag           string    `json:"etag"`
	LastModified   time.Time `json:"lastModified"`
}

// AdminObjectVersionList is a page of a bucket's object versions, served by the
// [GET] /buckets/:name/versions endpoint. NextKeyMarker is empty on the last
// page, and NextVersionMarker is also empty when a page ends at a common
// prefix.
type AdminObjectVersionList struct {
	Versions          []AdminObjectVersion `json:"versions"`
	CommonPrefixes    []string             `json:"commonPrefixes"`
	NextKeyMarker     string               `json:"nextKeyMarker"`
	NextVersionMarker string               `json:"nextVersionMarker"`
}

// CreateBucketRequest describes a bucket to create on behalf of a user.
type CreateBucketRequest struct {
	Name              string `json:"name"`
	Owner             string `json:"owner"`
	ObjectLockEnabled bool   `json:"objectLockEnabled"`
}

// CreateUserRequest is the request body of the [POST] /users endpoint.
type CreateUserRequest struct {
	Name string `json:"name"`
}

// CreateAccessKeyRequest is the request body of the [POST] /keys endpoint. The
// pair is generated when both AccessKeyID and SecretKey are empty.
type CreateAccessKeyRequest struct {
	UserName    string `json:"userName"`
	AccessKeyID string `json:"accessKeyID"`
	SecretKey   string `json:"secretKey"`
}

// ActiveUpload describes an upload group being streamed from the local buffer
// to Sia.
type ActiveUpload struct {
	Label      string `json:"label"`
	Objects    int64  `json:"objects"`
	Size       int64  `json:"size"`
	Sent       int64  `json:"sent"`
	Finalizing bool   `json:"finalizing"`
}

// TransferStats contains live transfer activity. Byte totals cover the current
// process and rates cover a five second window.
type TransferStats struct {
	IngressActive int64 `json:"ingressActive"`
	IngressBytes  int64 `json:"ingressBytes"`
	IngressRate   int64 `json:"ingressRate"`
	UploadBytes   int64 `json:"uploadBytes"`
	UploadRate    int64 `json:"uploadRate"`

	ActiveUploads []ActiveUpload `json:"activeUploads,omitempty"`
}

// UploadStats contains statistics about the background upload pipeline.
type UploadStats struct {
	PendingObjects   int64         `json:"pendingObjects"`
	PendingSize      int64         `json:"pendingSize"`
	UploadedObjects  int64         `json:"uploadedObjects"`
	UploadedSize     int64         `json:"uploadedSize"`
	UnpinnedObjects  int64         `json:"unpinnedObjects"`
	FailedUploads    int64         `json:"failedUploads"`
	OrphanedObjects  int64         `json:"orphanedObjects"`
	MultipartUploads int64         `json:"multipartUploads"`
	BufferUsed       int64         `json:"bufferUsed"`
	BufferLimit      int64         `json:"bufferLimit"`
	Transfer         TransferStats `json:"transfer"`
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// upload stats response.
func (s UploadStats) PrometheusMetric() []prometheus.Metric {
	return []prometheus.Metric{
		{
			Name:  "s3d_upload_pending_objects",
			Value: float64(s.PendingObjects),
		},
		{
			Name:  "s3d_upload_pending_size_bytes",
			Value: float64(s.PendingSize),
		},
		{
			Name:  "s3d_upload_uploaded_objects",
			Value: float64(s.UploadedObjects),
		},
		{
			Name:  "s3d_upload_uploaded_size_bytes",
			Value: float64(s.UploadedSize),
		},
		{
			Name:  "s3d_upload_unpinned_objects",
			Value: float64(s.UnpinnedObjects),
		},
		{
			Name:  "s3d_upload_failed_uploads",
			Value: float64(s.FailedUploads),
		},
		{
			Name:  "s3d_upload_orphaned_objects",
			Value: float64(s.OrphanedObjects),
		},
		{
			Name:  "s3d_upload_multipart_uploads",
			Value: float64(s.MultipartUploads),
		},
		{
			Name:  "s3d_upload_buffer_used_bytes",
			Value: float64(s.BufferUsed),
		},
		{
			Name:  "s3d_upload_buffer_limit_bytes",
			Value: float64(s.BufferLimit),
		},
		{
			Name:  "s3d_transfer_ingress_active",
			Value: float64(s.Transfer.IngressActive),
		},
		{
			Name:  "s3d_transfer_ingress_bytes_total",
			Value: float64(s.Transfer.IngressBytes),
		},
		{
			Name:  "s3d_transfer_upload_active",
			Value: float64(len(s.Transfer.ActiveUploads)),
		},
		{
			Name:  "s3d_transfer_upload_bytes_total",
			Value: float64(s.Transfer.UploadBytes),
		},
	}
}

// PrometheusMetric implements the prometheus.Marshaller interface for the
// snapshot list. The latest snapshot metrics are omitted when there are no
// snapshots.
func (l SnapshotList) PrometheusMetric() []prometheus.Metric {
	synced := 0.0
	if l.Synced {
		synced = 1
	}
	metrics := []prometheus.Metric{
		{
			Name:  "s3d_snapshots",
			Value: float64(len(l.Snapshots)),
		},
		{
			Name:  "s3d_snapshots_synced",
			Value: synced,
		},
	}
	if len(l.Snapshots) == 0 {
		return metrics
	}
	latest := l.Snapshots[0]
	for _, snap := range l.Snapshots[1:] {
		if snap.CreatedAt.After(latest.CreatedAt) {
			latest = snap
		}
	}
	return append(metrics,
		prometheus.Metric{
			Name:  "s3d_snapshot_latest_timestamp_seconds",
			Value: float64(latest.CreatedAt.Unix()),
		},
		prometheus.Metric{
			Name:  "s3d_snapshot_latest_objects",
			Value: float64(latest.ObjectCount),
		},
	)
}

// handlePrometheus serves the admin API metrics in the Prometheus text
// exposition format: the background upload stats and the database snapshots.
func (s *s3) handlePrometheus(jc jape.Context) {
	stats, err := s.admin.UploadStats(jc.Request.Context())
	if jc.Check("failed to get upload stats", err) != nil {
		return
	}
	snapshots, err := s.admin.ListSnapshots(jc.Request.Context())
	if jc.Check("failed to list snapshots", err) != nil {
		return
	}

	jc.ResponseWriter.Header().Set("Content-Type", "text/plain; version=0.0.4")
	enc := prometheus.NewEncoder(jc.ResponseWriter)
	if jc.Check("failed to marshal prometheus response", enc.Append(stats)) != nil {
		return
	} else if jc.Check("failed to marshal prometheus response", enc.Append(snapshots)) != nil {
		return
	}
}

// decodeAdminJSON decodes a request body into v like jc.Decode, but rejects
// unknown fields and anything after the first JSON value.
func decodeAdminJSON(jc jape.Context, v any) error {
	body := http.MaxBytesReader(jc.ResponseWriter, jc.Request.Body, maxAdminJSONBody)
	err := json.UnmarshalRead(body, v, json.RejectUnknownMembers(true), json.WithUnmarshalers(rejectAdminNulls))
	if err == nil {
		return nil
	}
	var tooLargeErr *http.MaxBytesError
	if errors.As(err, &tooLargeErr) {
		return jc.Error(errors.New("request body too large"), http.StatusRequestEntityTooLarge)
	}
	return jc.Error(fmt.Errorf("couldn't decode request type (%T): %w", v, err), http.StatusBadRequest)
}

// handleGetUploadStats serves the background upload pipeline stats as JSON.
func (s *s3) handleGetUploadStats(jc jape.Context) {
	stats, err := s.admin.UploadStats(jc.Request.Context())
	if jc.Check("failed to get upload stats", err) != nil {
		return
	}
	jc.Encode(stats)
}

// handleFlushObjects flushes all pending objects to Sia via AdminBackend.FlushObjects.
func (s *s3) handleFlushObjects(jc jape.Context) {
	jc.Check("failed to flush objects", s.admin.FlushObjects(jc.Request.Context()))
}

// handleCreateSnapshot backs up the database, uploads it to Sia as a tagged
// snapshot object, and records the object ID.
func (s *s3) handleCreateSnapshot(jc jape.Context) {
	snapshot, err := s.admin.CreateSnapshot(jc.Request.Context())
	if jc.Check("failed to create snapshot", err) != nil {
		return
	}
	jc.Encode(snapshot)
}

// handleListSnapshots lists the recorded database snapshots.
func (s *s3) handleListSnapshots(jc jape.Context) {
	list, err := s.admin.ListSnapshots(jc.Request.Context())
	if jc.Check("failed to list snapshots", err) != nil {
		return
	}
	jc.Encode(list)
}

// handleDeleteSnapshot unpins a snapshot's Sia object and removes its record,
// releasing the orphaned objects it was withholding.
func (s *s3) handleDeleteSnapshot(jc jape.Context) {
	var objectID types.Hash256
	if jc.DecodeParam("objectID", &objectID) != nil {
		return
	}

	err := s.admin.DeleteSnapshot(jc.Request.Context(), objectID)
	if errors.Is(err, ErrSnapshotNotFound) {
		jc.Error(ErrSnapshotNotFound, http.StatusNotFound)
		return
	}
	jc.Check("failed to delete snapshot", err)
}

// handleGetSnapshotSchedule returns the snapshot schedule.
func (s *s3) handleGetSnapshotSchedule(jc jape.Context) {
	sched, err := s.admin.SnapshotSchedule(jc.Request.Context())
	if jc.Check("failed to load snapshot schedule", err) != nil {
		return
	}
	jc.Encode(sched)
}

// handleUpdateSnapshotSchedule replaces the snapshot schedule, which runs from
// the time of the request.
func (s *s3) handleUpdateSnapshotSchedule(jc jape.Context) {
	var sched SnapshotSchedule
	if decodeAdminJSON(jc, &sched) != nil {
		return
	}
	sched.Expression = strings.TrimSpace(sched.Expression)
	sched.Since = time.Now()
	if err := sched.Validate(); err != nil {
		jc.Error(err, http.StatusBadRequest)
		return
	}
	jc.Check("failed to set snapshot schedule", s.admin.UpdateSnapshotSchedule(jc.Request.Context(), sched))
}

// handleDeleteSnapshotSchedule disables scheduled snapshots, keeping the
// existing ones.
func (s *s3) handleDeleteSnapshotSchedule(jc jape.Context) {
	jc.Check("failed to disable scheduled snapshots", s.admin.UpdateSnapshotSchedule(jc.Request.Context(), SnapshotSchedule{}))
}

// handleListUsers lists the names of all users.
func (s *s3) handleListUsers(jc jape.Context) {
	users, err := s.admin.ListUsers(jc.Request.Context())
	if jc.Check("failed to list users", err) != nil {
		return
	}
	jc.Encode(users)
}

// handleCreateUser creates a user.
func (s *s3) handleCreateUser(jc jape.Context) {
	var req CreateUserRequest
	if decodeAdminJSON(jc, &req) != nil {
		return
	} else if req.Name == "" {
		jc.Error(errors.New("name is required"), http.StatusBadRequest)
		return
	} else if err := auth.ValidateUserName(req.Name); err != nil {
		jc.Error(err, http.StatusBadRequest)
		return
	}

	err := s.admin.CreateUser(jc.Request.Context(), req.Name)
	if errors.Is(err, ErrUserAlreadyExists) {
		jc.Error(err, http.StatusConflict)
		return
	} else if errors.Is(err, ErrReservedUserName) {
		jc.Error(err, http.StatusBadRequest)
		return
	}
	jc.Check("failed to create user", err)
}

// handleDeleteUser deletes a user and their access keys.
func (s *s3) handleDeleteUser(jc jape.Context) {
	err := s.admin.DeleteUser(jc.Request.Context(), jc.PathParam("name"))
	if errors.Is(err, ErrUserNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, ErrUserHasBuckets) {
		jc.Error(err, http.StatusConflict)
		return
	}
	jc.Check("failed to delete user", err)
}

// handleListAccessKeys lists access keys without their secrets.
func (s *s3) handleListAccessKeys(jc jape.Context) {
	var filter string
	if jc.DecodeForm("username", &filter) != nil {
		return
	}
	var userName *string
	if filter != "" {
		userName = &filter
	}

	keys, err := s.admin.ListAccessKeys(jc.Request.Context(), userName)
	if jc.Check("failed to list access keys", err) != nil {
		return
	}
	jc.Encode(keys)
}

// handleCreateAccessKey creates an access key pair for a user.
func (s *s3) handleCreateAccessKey(jc jape.Context) {
	var req CreateAccessKeyRequest
	if decodeAdminJSON(jc, &req) != nil {
		return
	} else if req.UserName == "" {
		jc.Error(errors.New("userName is required"), http.StatusBadRequest)
		return
	}

	key := AccessKey{AccessKeyID: req.AccessKeyID, SecretKey: req.SecretKey, UserName: req.UserName}
	if key.AccessKeyID == "" && key.SecretKey == "" {
		key.AccessKeyID, key.SecretKey = auth.GenerateAccessKey()
	} else if err := auth.ValidateAccessKey(key.AccessKeyID, key.SecretKey); err != nil {
		jc.Error(err, http.StatusBadRequest)
		return
	}

	err := s.admin.CreateAccessKey(jc.Request.Context(), key.UserName, key.AccessKeyID, key.SecretKey)
	if errors.Is(err, ErrUserNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	} else if errors.Is(err, ErrAccessKeyAlreadyExists) {
		jc.Error(err, http.StatusConflict)
		return
	} else if jc.Check("failed to create access key", err) != nil {
		return
	}
	jc.Encode(key)
}

// handleDeleteAccessKey deletes an access key.
func (s *s3) handleDeleteAccessKey(jc jape.Context) {
	err := s.admin.DeleteAccessKey(jc.Request.Context(), jc.PathParam("accessKeyID"))
	if errors.Is(err, ErrAccessKeyNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	}
	jc.Check("failed to delete access key", err)
}

// handleListBuckets lists the buckets of every user.
func (s *s3) handleListBuckets(jc jape.Context) {
	buckets, err := s.admin.ListAllBuckets(jc.Request.Context())
	if jc.Check("failed to list buckets", err) != nil {
		return
	}
	jc.Encode(buckets)
}

// handleCreateBucket creates a bucket on behalf of a user.
func (s *s3) handleCreateBucket(jc jape.Context) {
	var req CreateBucketRequest
	if decodeAdminJSON(jc, &req) != nil {
		return
	} else if req.Owner == "" {
		jc.Error(errors.New("owner is required"), http.StatusBadRequest)
		return
	} else if err := ValidateBucketName(req.Name); err != nil {
		jc.Error(err, http.StatusBadRequest)
		return
	}

	err := s.admin.CreateBucketForUser(jc.Request.Context(), req)
	if errors.Is(err, ErrUserNotFound) {
		jc.Error(err, http.StatusNotFound)
		return
	}
	checkS3(jc, "failed to create bucket", err)
}

// handleGetBucket returns a bucket and its owner.
func (s *s3) handleGetBucket(jc jape.Context) {
	bucket, err := s.admin.AdminBucket(jc.Request.Context(), jc.PathParam("name"))
	if checkS3(jc, "failed to get bucket", err) != nil {
		return
	}
	jc.Encode(bucket)
}

// handleDeleteBucket deletes an empty bucket.
func (s *s3) handleDeleteBucket(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	checkS3(jc, "failed to delete bucket", s.backend.DeleteBucket(jc.Request.Context(), info.ID))
}

// checkS3 writes an S3 error with the status the S3 API answers it with, and
// any other error as an internal one.
func checkS3(jc jape.Context, msg string, err error) error {
	var s3err s3errs.Error
	if errors.As(err, &s3err) {
		jc.Error(err, s3err.HTTPStatus)
		return err
	}
	return jc.Check(msg, err)
}

// adminBucket loads the bucket named in the request path.
func (s *s3) adminBucket(jc jape.Context) (BucketAccessInfo, bool) {
	info, err := s.backend.BucketAccessInfo(jc.Request.Context(), jc.PathParam("name"))
	return info, checkS3(jc, "failed to get bucket", err) == nil
}

// handleGetBucketPolicy returns a bucket's policy document as it was put.
func (s *s3) handleGetBucketPolicy(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	} else if info.PolicyDocument == "" {
		jc.Error(s3errs.ErrNoSuchBucketPolicy, http.StatusNotFound)
		return
	}
	jc.ResponseWriter.Header().Set("Content-Type", "application/json")
	io.WriteString(jc.ResponseWriter, info.PolicyDocument)
}

// handlePutBucketPolicy replaces a bucket's policy, keeping the document
// verbatim.
func (s *s3) handlePutBucketPolicy(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	document, err := readBucketPolicy(jc.Request.Body)
	if checkS3(jc, "failed to read policy", err) != nil {
		return
	} else if _, err := parseBucketPolicy(jc.PathParam("name"), document); checkS3(jc, "invalid policy", err) != nil {
		return
	}
	checkS3(jc, "failed to put bucket policy", s.backend.PutBucketPolicy(jc.Request.Context(), info.ID, document))
}

// handleDeleteBucketPolicy removes a bucket's policy.
func (s *s3) handleDeleteBucketPolicy(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	checkS3(jc, "failed to delete bucket policy", s.backend.DeleteBucketPolicy(jc.Request.Context(), info.ID))
}

// handleGetBucketLifecycle returns a bucket's lifecycle configuration.
func (s *s3) handleGetBucketLifecycle(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	config, err := s.backend.GetBucketLifecycleConfiguration(jc.Request.Context(), info.ID)
	if checkS3(jc, "failed to get lifecycle configuration", err) != nil {
		return
	}
	jc.Encode(config)
}

// handlePutBucketLifecycle replaces a bucket's lifecycle configuration.
func (s *s3) handlePutBucketLifecycle(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	var config LifecycleConfiguration
	if decodeAdminJSON(jc, &config) != nil {
		return
	} else if checkS3(jc, "invalid lifecycle configuration", config.Validate()) != nil {
		return
	}
	config.assignRuleIDs()
	checkS3(jc, "failed to put lifecycle configuration", s.backend.PutBucketLifecycleConfiguration(jc.Request.Context(), info.ID, config))
}

// handleDeleteBucketLifecycle removes a bucket's lifecycle configuration.
func (s *s3) handleDeleteBucketLifecycle(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	checkS3(jc, "failed to delete lifecycle configuration", s.backend.DeleteBucketLifecycleConfiguration(jc.Request.Context(), info.ID))
}

// handleGetBucketTagging returns a bucket's tag set.
func (s *s3) handleGetBucketTagging(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	tags, err := s.backend.GetBucketTagging(jc.Request.Context(), info.ID)
	if errors.Is(err, s3errs.ErrNoSuchTagSet) {
		tags, err = TagSet{}, nil
	}
	if checkS3(jc, "failed to get bucket tags", err) != nil {
		return
	}
	jc.Encode(BucketTagging{Tags: tags})
}

// handlePutBucketTagging replaces a bucket's tag set.
func (s *s3) handlePutBucketTagging(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	// as with S3, the tag set and every key and value must be present
	var req struct {
		Tags []struct {
			Key   *string `json:"key"`
			Value *string `json:"value"`
		} `json:"tags"`
	}
	if decodeAdminJSON(jc, &req) != nil {
		return
	} else if req.Tags == nil {
		jc.Error(errors.New("tags is required"), http.StatusBadRequest)
		return
	}
	tags := make(TagSet, 0, len(req.Tags))
	for _, tag := range req.Tags {
		if tag.Key == nil || tag.Value == nil {
			jc.Error(errors.New("a tag must contain a key and a value"), http.StatusBadRequest)
			return
		}
		tags = append(tags, Tag{Key: *tag.Key, Value: *tag.Value})
	}
	if checkS3(jc, "invalid tags", tags.validate(bucketTagLimits)) != nil {
		return
	}
	checkS3(jc, "failed to put bucket tags", s.backend.PutBucketTagging(jc.Request.Context(), info.ID, tags))
}

// handleDeleteBucketTagging removes a bucket's tag set.
func (s *s3) handleDeleteBucketTagging(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	checkS3(jc, "failed to delete bucket tags", s.backend.DeleteBucketTagging(jc.Request.Context(), info.ID))
}

// handleGetBucketVersioning returns a bucket's versioning status.
func (s *s3) handleGetBucketVersioning(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	status, err := s.backend.GetBucketVersioning(jc.Request.Context(), info.ID)
	if checkS3(jc, "failed to get bucket versioning", err) != nil {
		return
	}
	jc.Encode(BucketVersioning{Status: status})
}

// handlePutBucketVersioning enables or suspends versioning on a bucket.
func (s *s3) handlePutBucketVersioning(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	var req BucketVersioning
	if decodeAdminJSON(jc, &req) != nil {
		return
	} else if !validVersioningStatus(req.Status) {
		jc.Error(fmt.Errorf("status must be %q or %q", VersioningStatusEnabled, VersioningStatusSuspended), http.StatusBadRequest)
		return
	}
	checkS3(jc, "failed to put bucket versioning", s.backend.PutBucketVersioning(jc.Request.Context(), info.ID, req.Status))
}

// handleGetBucketObjectLock returns a bucket's object lock configuration.
func (s *s3) handleGetBucketObjectLock(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	config, err := s.backend.GetBucketObjectLockConfiguration(jc.Request.Context(), info.ID)
	if checkS3(jc, "failed to get object lock configuration", err) != nil {
		return
	}
	jc.Encode(config)
}

// handlePutBucketObjectLock turns on object lock for a bucket or replaces its
// default retention.
func (s *s3) handlePutBucketObjectLock(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	var config ObjectLockConfiguration
	if decodeAdminJSON(jc, &config) != nil {
		return
	} else if checkS3(jc, "invalid object lock configuration", config.Validate()) != nil {
		return
	}
	checkS3(jc, "failed to put object lock configuration", s.backend.PutBucketObjectLockConfiguration(jc.Request.Context(), info.ID, config))
}

// handleListBucketObjects lists a page of a bucket's objects.
func (s *s3) handleListBucketObjects(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	query := jc.Request.URL.Query()
	limit, err := parseClampedInt(query.Get("limit"), defaultAdminListLimit, 1, MaxBucketKeys, s3errs.ErrInvalidArgument)
	if checkS3(jc, "invalid limit", err) != nil {
		return
	}
	page := ListObjectsPage{MaxKeys: limit}
	if marker := query.Get("marker"); marker != "" {
		page.Marker = &marker
	}

	result, err := s.backend.ListObjects(jc.Request.Context(), info.ID, prefixFromQuery(query), page)
	if checkS3(jc, "failed to list objects", err) != nil {
		return
	}
	list := AdminObjectList{
		Objects:        make([]AdminObject, 0, len(result.Contents)),
		CommonPrefixes: make([]string, 0, len(result.CommonPrefixes)),
	}
	for _, c := range result.Contents {
		list.Objects = append(list.Objects, AdminObject{Key: c.Key, Size: c.Size, ETag: c.ETag, LastModified: c.LastModified.Time})
	}
	for _, p := range result.CommonPrefixes {
		list.CommonPrefixes = append(list.CommonPrefixes, p.Prefix)
	}
	if result.IsTruncated {
		list.NextMarker = result.NextMarker
	}
	jc.Encode(list)
}

// handleListBucketVersions lists a page of a bucket's object versions and
// delete markers.
func (s *s3) handleListBucketVersions(jc jape.Context) {
	info, ok := s.adminBucket(jc)
	if !ok {
		return
	}
	query := jc.Request.URL.Query()
	limit, err := parseClampedInt(query.Get("limit"), defaultAdminListLimit, 1, MaxBucketKeys, s3errs.ErrInvalidArgument)
	if checkS3(jc, "invalid limit", err) != nil {
		return
	}
	var keyMarker *string
	if marker := query.Get("keyMarker"); marker != "" {
		keyMarker = &marker
	}
	var versionMarker *string
	if marker := query.Get("versionMarker"); marker != "" {
		versionMarker = &marker
	}
	page := ListObjectVersionsPage{MaxKeys: limit}
	if checkS3(jc, "invalid markers", page.setMarkers(keyMarker, versionMarker)) != nil {
		return
	}

	result, err := s.backend.ListObjectVersions(jc.Request.Context(), info.ID, prefixFromQuery(query), page)
	if checkS3(jc, "failed to list object versions", err) != nil {
		return
	}
	list := AdminObjectVersionList{
		Versions:       make([]AdminObjectVersion, 0, len(result.Versions)),
		CommonPrefixes: make([]string, 0, len(result.CommonPrefixes)),
	}
	for _, v := range result.Versions {
		list.Versions = append(list.Versions, AdminObjectVersion{
			Key:            v.Key,
			VersionID:      FormatVersion(v.VersionID),
			IsLatest:       v.IsLatest,
			IsDeleteMarker: v.IsDeleteMarker,
			Size:           v.Size,
			ETag:           v.ETag,
			LastModified:   v.LastModified,
		})
	}
	for _, p := range result.CommonPrefixes {
		list.CommonPrefixes = append(list.CommonPrefixes, p.Prefix)
	}
	if result.IsTruncated {
		list.NextKeyMarker, list.NextVersionMarker = result.NextKeyMarker, result.NextVersionIDMarker
	}
	jc.Encode(list)
}
