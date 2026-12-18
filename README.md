# [![S3d](.github/assets/banner.png)](https://sia.tech)

[![GoDoc](https://pkg.go.dev/badge/github.com/SiaFoundation/s3d)](https://pkg.go.dev/github.com/SiaFoundation/s3d)

A lightweight, S3-compatible Renter for the Sia network

## Overview

`s3d` is a lightweight daemon built by the Sia Foundation that translates AWS
S3 API calls into operations on the Sia decentralized storage network. Any
application or tool that speaks S3 can store data on Sia without modification.
It supports AWS Signature V4 authentication, path-style and virtual-hosted-style
bucket addressing, multipart uploads, and upload packing for small objects.

`s3d` is built on top of the [Sia Storage SDK](https://pkg.go.dev/go.sia.tech/siastorage).
All data is encrypted client-side by the SDK and distributed across the Sia
network. The server stores lightweight metadata in a local SQLite database.
Objects are buffered on disk before being uploaded to Sia in the background;
see [Upload Packing](#upload-packing) for details.

Run a single `s3d` instance per app key and data directory. Each instance keeps
its own record of what it has stored and runs cleanup passes against the shared
account on the Sia network, so two instances sharing either will interfere with
each other and can unpin each other's data.

To build your own app on Sia, take a look at the
[Sia Developer Portal](https://devs.sia.storage).

## Building

`s3d` uses SQLite for its persistence. A C compiler toolchain is required.

```sh
git clone https://github.com/SiaFoundation/s3d.git
cd s3d
go generate ./...
CGO_ENABLED=1 go build -tags='netgo timetzdata' -trimpath -a -ldflags '-s -w' ./cmd/s3d
```

## Getting Started

To get started, run

```sh
s3d login
```

`s3d login` will guide you through the initial configuration, prompt for your
12-word recovery phrase (or generate a new one if you leave it blank), and
register `s3d` with the Sia indexer. Visit the printed URL in your browser to
approve the app connection and complete setup.

`S3D_INDEXER_URL`, `S3D_RECOVERY_PHRASE` and `S3D_PREAUTHORIZED_KEY` are used
when set, by `s3d login` and by `s3d` itself on first start. Pass `-env` to
fail instead of prompting when one is missing.

To update the configuration later, run

```sh
s3d config
```

For more information on configuration options, see the
[Configuration](#configuration) section below.

Once logged in, start `s3d` with

```sh
s3d
```

Then create a user and generate an access key pair:

```sh
s3d users create <username>
s3d keys create [--access-key <id> --secret-key <secret>] <username>
```

The commands talk to the admin API of the running instance. The access key pair
is auto-generated when both flags are omitted. Save the printed credentials. The
secret key is only shown once.

## Docker

`s3d` is available as a Docker image at `ghcr.io/siafoundation/s3d`.

### 1. Create the compose file

Create a new file named `docker-compose.yml`. You can use the following as a
template. The `/data` mount is where `s3d` stores its metadata database, config
file, and logs.

```yml
services:
  s3d:
    image: ghcr.io/siafoundation/s3d:master
    restart: unless-stopped
    ports:
      - 8000:8000/tcp
    volumes:
      - s3d:/data

volumes:
  s3d:
```

### 2. Configure and log in

`s3d login` will run the configuration wizard if there is no config file detected. Then it will register `s3d` with the indexer. `s3d` will print a URL that must be visited to approve the connection to the indexer.

```sh
docker compose run --rm s3d login
```

### 3. Start `s3d`

```sh
docker compose up -d
```

### 4. Create a user and access key

```sh
docker compose exec s3d s3d users create <username>
docker compose exec s3d s3d keys create [--access-key <id> --secret-key <secret>] <username>
```

The access key pair is auto-generated when both flags are omitted. Save the
printed credentials. The secret key is only shown once.

### Building the image

```sh
docker build -t s3d .
```

## Upload Packing

Sia stores data in fixed-size slabs made up of 4 MiB sectors. Uploading small
objects individually wastes storage because the unused remainder of each slab
sits empty.

All objects are first written to a local uploads directory on disk. A background
loop periodically collects pending objects and groups them together using a
bin-packing algorithm. A group is uploaded to Sia once its waste falls below the
configured threshold (default 10%). This ensures objects are packed efficiently
into slabs regardless of size, minimizing wasted space on the network.

A group is also uploaded, regardless of wasted space, once any of its objects
was last modified at least `sia.uploadDeadline` ago (default `24h`). The
deadline is a Go duration such as `6h` or `30m`, and `0s` disables it.
`s3d flush` uploads every pending object immediately.

The erasure coding scheme is applied when a group is uploaded, not when an
object is received. Changing `sia.dataShards` or `sia.parityShards` takes
effect on the next restart and applies to every object still waiting in the
uploads directory. Objects already uploaded keep the scheme they were stored
with and remain readable.

## Multipart Uploads

`s3d` supports S3 multipart uploads, allowing large files to be uploaded in
parts and assembled server-side on completion.

| Constraint | Value |
|------------|-------|
| Minimum part size | 5 MiB |
| Maximum part size | 5 GiB |
| Maximum parts per upload | 10,000 |

Parts are buffered on disk. Once the upload completes, the assembled object
is queued for upload to Sia. `UploadPartCopy` is supported for
assembling objects from existing data without re-uploading. `GetPart` reads one
part by its upload ID and number, during the upload and after completion, for
uploads initiated on this version or later.

### Disk buffer

`sia.diskUsageLimit` counts logical bytes, not allocated disk space. It covers
active write reservations, stored multipart parts and objects waiting for upload
or pinning. Objects that share a buffer file count once. On the normal upload
path, pinning releases the file once its last reader closes.

Before a write starts, s3d compares the bytes already buffered against the
limit, excluding parts already stored for the same multipart upload. If the
rest is below the limit, the write can start even if it takes the buffer over
the limit. When large multipart uploads compete for space, one can keep
adding parts. The others wait and return `SlowDown` on timeout until that
upload completes and s3d uploads it to Sia and pins it. Allow room for the
limit plus the largest upload. With less space, all uploads can stall until
one is aborted.
Abandoned parts count until the upload is aborted or expires and its last
reader closes. Use `rclone --transfers 1` to avoid the wait with large files.

On a filesystem with known capacity, each write needs free space for the
request plus 64 MiB. A zero `diskUsageLimit` disables only the logical limit.
An empty `PutObject` or part skips both checks. The free space check is not a
reservation. Concurrent writes, filesystem overhead, other processes and
snapshots can still exhaust the disk. If the declared size plus 64 MiB exceeds
the reported total capacity, s3d returns `EntityTooLarge` before buffering the
payload. s3d skips the free space check when the filesystem reports zero
capacity. A form upload with no exact file size uses its upper bound for the
free space check and waits if that bound plus 64 MiB exceeds capacity.

A blocked write requests a flush if the completed objects can free enough space.
If still blocked after two minutes, it returns `SlowDown`. For longer waits,
increase `--low-level-retries` in rclone or `AWS_MAX_ATTEMPTS` with
`AWS_RETRY_MODE=adaptive` in the AWS CLI. Incomplete uploads
cannot be flushed. Check `multipartSize` in `GET /stats/uploads` and abort an
abandoned upload with `aws s3api abort-multipart-upload`. To expire incomplete
uploads after seven days, include this rule in the bucket lifecycle configuration.
The command below replaces the bucket's existing rules.

```sh
aws --endpoint-url http://127.0.0.1:8000 s3api put-bucket-lifecycle-configuration \
  --bucket "$BUCKET" --lifecycle-configuration '{
    "Rules": [{
      "ID": "abort-incomplete-uploads",
      "Status": "Enabled",
      "Filter": {"Prefix": ""},
      "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}
    }]
  }'
```

## Admin API

`s3d` serves an admin API on a separate HTTP address for monitoring and for
managing users and access keys. It is always enabled and defaults to
`127.0.0.1:8001`. The admin password is set during `s3d config`, or via
`adminAddress` and `adminPassword` in the config file:

```yaml
adminAddress: 127.0.0.1:8001 # must differ from apiAddress
adminPassword: change-me # required
```

Requests are authenticated via HTTP Basic authentication using the configured
password; the username is ignored. The API is served over plain HTTP and the
password can issue access keys for every user, so keep the address on loopback
or put a reverse proxy that terminates TLS in front of it.

The admin API is documented in [`openapi.yml`](openapi.yml) and rendered at
[api.sia.tech/s3d](https://api.sia.tech/s3d). It serves upload pipeline and
snapshot metrics in the Prometheus text exposition format.

```sh
curl -u ":change-me" http://127.0.0.1:8001/prometheus
```

Users and access keys are managed through the API. The `users` and `keys`
commands call the same endpoints, so they need a running instance. A secret key
is only returned when it is created.

User names are unique regardless of case, as in AWS IAM, so `alice` and `Alice`
name the same user. A name keeps the case it was created with.

```sh
curl -u ":change-me" -X POST http://127.0.0.1:8001/users -d '{"name":"alice"}'
curl -u ":change-me" -X POST http://127.0.0.1:8001/keys -d '{"userName":"alice"}'
```

## Snapshots

**Snapshots are experimental.** The commands and the format written to Sia may
still change.

A snapshot is a copy of the SQLite metadata database, compressed and uploaded to
Sia as a pinned object. It captures the mapping from S3 keys to Sia objects
along with the users and access keys, so restoring one brings back an instance
that can serve the data already stored on the network. The object data itself is
never copied, it already lives on Sia and the database only references it.

Creating a snapshot first flushes the objects still buffered on disk, so the
call blocks for as long as that upload takes. Objects that fail to flush are
logged and the snapshot is taken without them.

Each snapshot is identified by its Sia object ID, printed on creation and by
`s3d snapshots list`.

Snapshots assume one `s3d` instance owns the app key, see the
[Overview](#overview).

### Creating and listing

```sh
s3d snapshots create
s3d snapshots list
```

`list` reads the running instance's own records, newest first. Its first line
reports whether the instance has finished syncing with the Sia network. Until it
has, the list may be incomplete.

### Scheduling

`s3d` can take snapshots on a cron schedule and keep a number of daily, weekly
and monthly ones.

```sh
s3d snapshots schedule set --keep-daily 7 --keep-weekly 4 --keep-monthly 12 "0 3 * * *"
s3d snapshots schedule
s3d snapshots schedule disable
```

The expression is standard cron or a descriptor like `@daily`, in the instance's
local time zone. Each count keeps the newest scheduled snapshot of that many
days, weeks or months and the sets are combined. At least one retention count
must be positive. Retention never removes a snapshot created with
`s3d snapshots create`.

### Deleting

Deleting unpins the snapshot's Sia object and removes its record, releasing the
objects it was withholding from cleanup.

```sh
s3d snapshots delete 0d4f2c9a1b7e3568af0c21d9e4b85730c6a91f42db38e7051c9a6b24f80d3e17
```

### Restoring

A restore downloads `s3d.db` from Sia into a new or empty directory. It
recovers buckets, object metadata, users, access keys and bucket policies as
they were when s3d took the snapshot. It leaves out later writes, objects
that were still buffered on disk, and unfinished multipart uploads.

If the local app key is missing or has been revoked, s3d asks for the indexer
URL and the recovery phrase for the account that owns the snapshot. Open the
URL that s3d prints and approve the connection to continue.

After the download, s3d offers to copy your existing config if it finds one.
The new `s3d.yml` points to the restored database. You can edit it before
starting s3d.

> [!WARNING]
> Stop the original instance before starting s3d on the restored database.
> Both instances use the same Sia app key, and their background jobs can
> unpin each other's data. Background jobs continue to run while you
> inspect the restored instance.
>
> Block normal client traffic before starting the restored instance.
> Users, access keys and bucket policies revert to their state in the
> snapshot. Before resuming traffic, reapply any access changes you made
> since the snapshot.

#### Running s3d directly, without Docker

```sh
s3d snapshots restore
```

`s3d snapshots restore` lists the snapshots on Sia by date, newest first.
Enter a snapshot number, then the directory where s3d should save the database.
Restoring by Sia object ID requires a destination. Append
`--out <directory> <sia-object-id>` to the command.

Change into the restored directory and apply any `S3D_CONFIG_FILE` and
`S3D_DATA_DIR` settings printed by restore. If there is no `s3d.yml` in
that directory, run `s3d config` to create it and set an admin password.
Then run `s3d`.
Check that the `database` path in the `server started` message points to the
restored `s3d.db`. Use your S3 client to list your buckets and download a
known object.

If you normally run s3d as a service, give the service the same working
directory and environment to keep using the restored database. To switch
back after inspecting it, press Ctrl+C and start s3d with its original
working directory and environment.

#### Running s3d with Docker Compose

From the directory containing `docker-compose.yml`, restore the snapshot
into the [Compose volume](#docker). This example keeps the original database
at `/data/s3d.db` and writes the restored copy to `/data/restored/s3d.db`.

```sh
docker compose run --rm s3d snapshots restore --out /data/restored
```

To restore a specific snapshot, append its Sia object ID to the command.
If you need a new config, run the wizard with the restored paths.

```sh
docker compose run --rm \
  -e S3D_CONFIG_FILE=/data/restored/s3d.yml -e S3D_DATA_DIR=/data/restored s3d config
```

To inspect the restored database, stop the service and run s3d with the
restored config and data directory.

```sh
docker compose stop s3d
docker compose run --rm --service-ports \
  -e S3D_CONFIG_FILE=/data/restored/s3d.yml -e S3D_DATA_DIR=/data/restored s3d
```

Check that the `server started` message in this terminal shows
`/data/restored/s3d.db`. Use your S3 client to list your buckets and
download a known object.

Press Ctrl+C when you finish. To switch back, run `docker compose up -d`
with the original Compose file. To keep the restored database, set these
variables under the `s3d` service in `docker-compose.yml`.

```yaml
environment:
  S3D_CONFIG_FILE: /data/restored/s3d.yml
  S3D_DATA_DIR: /data/restored
```

Start the service with `docker compose up -d`. Run `docker compose logs s3d`
and check that the latest `server started` message shows `/data/restored/s3d.db`.

For an interactive restore into a fresh container, copy the `s3d` service in
`docker-compose.yml` as `s3d-restored` with its own volume and run
`docker compose run --rm -it s3d-restored snapshots restore`. The prompt
defaults to `/data`, the container's data directory. Relative paths resolve
against the container's working directory `/`, so type absolute paths under
`/data`.

#### Resuming scheduled snapshots

Scheduled snapshots are disabled in the restored database. If you used them,
[set the schedule and retention counts](#scheduling) after switching. With
Compose, prefix the scheduling commands with `docker compose exec s3d`.

## HTTPS

`s3d` can serve the S3 API over TLS in addition to plain HTTP. Set
`apiHTTPSAddress` in the config file or pass `-api.s3.https`:

```yaml
apiAddress: 127.0.0.1:8000
apiHTTPSAddress: 127.0.0.1:8443
```

In the configuration wizard, press Enter to keep the current HTTPS setting or
enter `none` to disable HTTPS.

The certificate is a self-signed certificate for `localhost`, `127.0.0.1`, and
`::1`. It is generated on every start and never written to disk, so clients must
skip certificate verification. While this is supported, it is recommended to use
a reverse proxy with a real certificate in production.

```sh
aws --endpoint-url https://127.0.0.1:8443 --no-verify-ssl s3 ls
```

## Compatibility

`s3d` aims to be as compatible as possible with the S3 API. Authentication uses
AWS Signature V4 exclusively. SigV4A is not implemented. Supported
`x-amz-content-sha256` modes include `UNSIGNED-PAYLOAD`,
`STREAMING-UNSIGNED-PAYLOAD-TRAILER`, `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, and
`STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`. Both path-style
(`s3.example.com/bucket/object`) and virtual-hosted-style
(`bucket.s3.example.com/object`) addressing are supported.

Bucket lifecycle configuration supports `AbortIncompleteMultipartUpload` rules,
`Expiration` of the current version, `NoncurrentVersionExpiration` of older
versions, and `ExpiredObjectDeleteMarker` for a delete marker left as the last
version of its key. A `Days` or `Date` expiration also removes such a marker
once the marker itself is old enough, as S3 does.

`NoncurrentVersionExpiration` honors `NoncurrentDays` and
`NewerNoncurrentVersions`. The latter retains between 1 and 100 versions and
requires a `Filter`, and when both are given a version expires only once it is
both old enough and behind enough newer versions. Noncurrent age is counted from
the moment a version was superseded, which is when its successor was written.

Rules may filter by prefix, by tag and by object size with
`ObjectSizeGreaterThan` and `ObjectSizeLessThan`, which exclude their own
values. A filter combining more than one predicate must wrap them in `And`.
Storage class transitions are rejected.

Object Lock is supported in both `GOVERNANCE` and `COMPLIANCE` mode, with
retention periods, legal holds and bucket default retention rules. Creating a
bucket with `x-amz-bucket-object-lock-enabled` also enables versioning, while
turning object lock on afterwards requires versioning to already be enabled.
Neither can be turned off once object lock is on. Event holds, the mechanism
behind variable retention, are refused with `NotImplemented` rather than
accepted and ignored.

`x-amz-bypass-governance-retention` lets the bucket owner shorten, clear or
delete through a `GOVERNANCE` retention. It has no effect on `COMPLIANCE` and
none on a legal hold.

Lock state lives in the local metadata database alongside the rest of the
object metadata, so the trust boundary for a `COMPLIANCE` retention is write
access to that database, not the S3 API. Restoring a backup of that database
taken before a retention was applied is one way through it. This is the same
shape as an AWS `COMPLIANCE` retention being bounded by the AWS account
continuing to exist.

Browser form uploads via `POST Object` are signed with SigV4, like every other
request. The legacy SigV2 form fields `AWSAccessKeyId` and `signature` are not
accepted. A form may carry `acl`, which is matched against the policy and then
ignored, since ACLs are unimplemented.

Bucket policies are supported. Each user is treated as an AWS account root
user. A principal can be a username, `arn:aws:iam::<username>:root`, or
`{"CanonicalUser":"<username>"}`. The `*` principal includes anonymous
requests. IAM users, roles, and service principals are not supported.

Only the bucket owner can get, put, or delete a bucket policy. The bucket owner
owns all objects in the bucket. A `Deny` statement can block the owner from
objects but not from the bucket policy. Buckets shared with other users are not
included in their `ListBuckets` response.

`aws:userid` and `aws:PrincipalAccount` are the username, or `anonymous` for
unsigned requests. `aws:PrincipalArn` is `arn:aws:iam::<username>:root`.
Condition keys for unsupported features evaluate as missing. Unknown condition
keys are rejected, as is `s3:BucketTag`.

This policy allows `alice` to read and write objects under `alice/`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"AWS": "arn:aws:iam::alice:root"},
      "Action": ["s3:GetObject", "s3:PutObject"],
      "Resource": "arn:aws:s3:::<bucket>/${aws:userid}/*"
    }
  ]
}
```

ACLs, IAM identity policies, and `PublicAccessBlock` are not implemented.

When running behind a reverse proxy, add its address to `s3.trustedProxies`.
`X-Forwarded-For` and `X-Forwarded-Proto` are only used from trusted proxies.
The proxy must overwrite these headers.

Conditional requests are supported. `GetObject`, `HeadObject` and
`GetObjectAttributes` honor `If-Match`, `If-None-Match`, `If-Modified-Since`
and `If-Unmodified-Since`, and the copy source of `CopyObject` and
`UploadPartCopy` honors the matching `x-amz-copy-source-if-*` headers.

`PutObject`, `CopyObject` and `CompleteMultipartUpload` honor `If-Match` and
`If-None-Match` against the current version of the destination, evaluated
atomically with the write. `DeleteObject` honors `If-Match` (including the `*`
wildcard), `x-amz-if-match-size` and `x-amz-if-match-last-modified-time`, and
each object of a multi delete honors its `ETag`, `Size` and `LastModifiedTime`
elements, where a failed precondition fails only that object. A conditional
delete with nothing to delete is a no-op, as an unconditional one is.

`PutObject`, `POST Object` and `UploadPart` validate an `x-amz-checksum-*`
header against the body and echo the checksum back on the response. A trailing
checksum sent with `PutObject` is validated and stored the same way.
`HeadObject` and `GetObject` return the stored checksum and
`x-amz-checksum-type` only when the request carries `x-amz-checksum-mode` set
to `ENABLED`, and a response to a `Range` request never carries one. A read of
a single part through `partNumber` returns that part's checksum rather than the
object's, and a `partNumber` read of an object that was not uploaded in parts
returns the object's own checksum.

`CreateMultipartUpload` accepts an `x-amz-checksum-algorithm` of `CRC32`,
`CRC32C`, `CRC64NVME`, `SHA1` or `SHA256` and an `x-amz-checksum-type` of
`COMPOSITE` or `FULL_OBJECT`. `FULL_OBJECT` is allowed only for the three CRC
algorithms, and `CRC64NVME` takes `FULL_OBJECT` only. When the type is omitted,
`CRC64NVME` defaults to `FULL_OBJECT` and the others to `COMPOSITE`. Every part
is hashed with the upload's algorithm whether or not the client sends a value
of its own, and a part checksum of another algorithm is refused. A
`CompleteMultipartUpload` request may omit the part checksum elements for
either type and any element it carries must match the stored part digest.

`CopyObject` keeps the source checksum and its type unchanged, where AWS would
recompute a full object value, because s3d copies metadata without reading the
data.

### Operations

✓ fully supported, ◐ supported with the limitations listed, ✗ not implemented.

| Operation | Status | Limitations |
|-----------|--------|-------------|
| **Buckets** | | |
| CreateBucket | ✓ | |
| DeleteBucket | ✓ | |
| HeadBucket | ✓ | |
| ListBuckets | ✓ | |
| GetBucketLocation | ✓ | |
| GetBucketVersioning | ✓ | |
| PutBucketVersioning | ◐ | `MfaDelete` is rejected, `Enabled` and `Suspended` are supported, and `Suspended` is refused on an object lock bucket |
| GetBucketAcl | ✗ | |
| PutBucketAcl | ✗ | |
| GetBucketPolicy | ✓ | |
| PutBucketPolicy | ◐ | Only the bucket owner may set a policy, and IAM users, roles and service principals are not supported |
| DeleteBucketPolicy | ✓ | |
| GetBucketPolicyStatus | ✓ | |
| GetBucketLifecycle | ✓ | |
| PutBucketLifecycle | ◐ | Storage class transitions are rejected, and tag and object-size filters cannot be used to abort uploads |
| DeleteBucketLifecycle | ✓ | |
| GetBucketCors | ✗ | |
| PutBucketCors | ✗ | |
| GetBucketTagging | ✓ | |
| PutBucketTagging | ◐ | Tag keys differing only in case are rejected |
| DeleteBucketTagging | ✓ | |
| GetBucketEncryption | ✗ | |
| PutBucketEncryption | ✗ | |
| PublicAccessBlock | ✗ | |
| GetObjectLockConfiguration | ✓ | |
| PutObjectLockConfiguration | ◐ | `DefaultEventHold` is rejected |
| **Objects** | | |
| PutObject | ✓ | |
| POST Object | ◐ | SigV4 signed forms only, the SigV2 form fields are not accepted |
| GetObject | ✓ | |
| HeadObject | ✓ | |
| GetObjectAttributes | ✓ | |
| DeleteObject | ✓ | |
| DeleteObjects | ✓ | |
| CopyObject | ✓ | |
| ListObjects (v1) | ✓ | |
| ListObjects (v2) | ✓ | |
| ListObjectVersions | ✓ | |
| GetObjectAcl | ✗ | |
| PutObjectAcl | ✗ | |
| GetObjectTagging | ✓ | |
| PutObjectTagging | ◐ | Tag keys differing only in case are rejected |
| DeleteObjectTagging | ✓ | |
| GetObjectRetention | ✓ | |
| PutObjectRetention | ◐ | `EventHold` and `EventHoldDuration` are rejected |
| GetObjectLegalHold | ✓ | |
| PutObjectLegalHold | ✓ | |
| SelectObjectContent | ✗ | |
| **Multipart** | | |
| CreateMultipartUpload | ✓ | |
| UploadPart | ✓ | |
| UploadPartCopy | ✓ | |
| CompleteMultipartUpload | ✓ | |
| AbortMultipartUpload | ✓ | |
| ListParts | ✓ | |
| GetPart | ✓ | |
| ListMultipartUploads | ✓ | |

## Configuration

`s3d` is configured via a YAML config file. Run `s3d config` to interactively
generate one.

### Command-Line Flags

| Flag | Description |
|------|-------------|
| `-api.s3` | Address to serve the S3 API on (default `127.0.0.1:8000`) |
| `-api.s3.https` | Address to serve the S3 API on over HTTPS (disabled by default, see [HTTPS](#https)) |
| `-log.file.enabled` | Enable logging to a file (default `true`) |
| `-log.stdout.enableANSI` | Enable ANSI color codes on stdout (default `true`, `false` on Windows) |
| `-env` | Fail instead of prompting when an environment variable is missing |

### Subcommands

| Command | Description |
|---------|-------------|
| `version` | Print the version, commit hash, and build date |
| `config` | Launch the interactive configuration wizard |
| `login` | Prompts for recovery phrase and registers `s3d` with the Sia indexer |
| `status` | Print a basic overview of the background upload pipeline |
| `users` | Manage S3 users (create, delete, list) |
| `keys` | Manage S3 access keys (create, delete, list) |
| `snapshots` | Manage database snapshots backed up to Sia. Experimental, see [Snapshots](#snapshots) |

### Default Ports

| Port | Protocol | Description |
|------|----------|-------------|
| 8000 | TCP | S3 API |
| 8001 | TCP | Admin API, see [Admin API](#admin-api) |

### Default Paths

| Platform | Config File | Data Directory |
|----------|-------------|----------------|
| Linux | `/etc/s3d/s3d.yml` | `/var/lib/s3d` |
| macOS | `~/Library/Application Support/s3d/s3d.yml` | `~/Library/Application Support/s3d` |
| Windows | `%APPDATA%/s3d/s3d.yml` | `%APPDATA%/s3d` |
| Docker | `/data/s3d.yml` | `/data` |

### Environment Variables

Environment variables take the highest precedence, overriding both the config
file and CLI flags. The order of precedence from lowest to highest is:

1. Code defaults
2. Config file (`s3d.yml`)
3. CLI flags
4. Environment variables

| Variable | Description |
|----------|-------------|
| `S3D_CONFIG_FILE` | Override the config file path |
| `S3D_DATA_DIR` | Override the data directory |
| `S3D_INDEXER_URL` | Indexer to register with (default `https://sia.storage`) |
| `S3D_RECOVERY_PHRASE` | Recovery phrase to register with |
| `S3D_PREAUTHORIZED_KEY` | Pre-authorized key in hex, approves the app connection without the browser |

### Example Config

```yaml
apiAddress: 127.0.0.1:8000
apiHTTPSAddress: "" # also serve the S3 API over HTTPS on this address (disabled when blank, see HTTPS)
adminAddress: 127.0.0.1:8001 # serve the admin API on this address (must differ from both S3 API addresses)
adminPassword: change-me # required to access the admin API
directory: /var/lib/s3d
log:
  stdout:
    enabled: true # enable logging to stdout
    level: info # log level (debug, info, warn, error)
    format: human # log format (human, json)
    enableANSI: true # enable ANSI color codes (disabled on Windows)
  file:
    enabled: true # enable logging to file
    level: info # log level (debug, info, warn, error)
    format: json # log format (human, json)
    path: /var/log/s3d/s3d.log # log file path (defaults to <directory>/s3d.log)
sia:
  diskUsageLimit: 10737418240 # logical byte threshold for new writes (0 disables the threshold, default 10 GiB, see Disk buffer)
  uploadThreads: 1 # object groups uploaded to Sia concurrently by the background upload loop (default 4)
  uploadDeadline: 24h # upload a group regardless of waste once an object was last modified this long ago (0s disables the deadline, default 24h)
  dataShards: 10 # shards each slab is split into (default 10)
  parityShards: 20 # recovery shards added to each slab (default 20)
s3:
  trustedProxies: [] # e.g. ["127.0.0.1", "::1"] for a local reverse proxy
  hostBases: # bases for virtual-hosted-style addressing ("localhost" is always included)
    - s3.example.com
```

Access keys are managed via the `s3d users` and `s3d keys` CLI commands or
the [Admin API](#admin-api) and stored in the SQLite database. See
[Getting Started](#getting-started) for details.
