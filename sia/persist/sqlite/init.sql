/*
	When changing the schema, a new migration function must be added to
	migrations.go
*/

CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE
);
-- user names are unique regardless of case, like AWS IAM user names
CREATE UNIQUE INDEX users_name_nocase_idx ON users(name COLLATE NOCASE);

CREATE TABLE access_keys (
    access_key_id TEXT PRIMARY KEY,
    secret_key TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
);
CREATE INDEX access_keys_user_id_idx ON access_keys(user_id);

CREATE TABLE buckets (
    id INTEGER PRIMARY KEY AUTOINCREMENT, -- a deleted bucket's ID is never reused
    created_at INTEGER NOT NULL,
    name TEXT NOT NULL UNIQUE,
    user_id INTEGER NOT NULL,
    versioning_status TEXT NOT NULL DEFAULT '' CHECK (versioning_status IN ('', 'Enabled', 'Suspended')),
    policy TEXT NOT NULL DEFAULT '',
    object_lock_enabled INTEGER NOT NULL DEFAULT FALSE CHECK (object_lock_enabled IN (FALSE, TRUE)) CHECK (object_lock_enabled = FALSE OR versioning_status = 'Enabled'),
    default_retention_mode TEXT NOT NULL DEFAULT '' CHECK (default_retention_mode IN ('', 'GOVERNANCE', 'COMPLIANCE')),
    default_retention_days INTEGER,
    -- a default retention is a mode plus exactly one of days or years
    default_retention_years INTEGER CHECK ((default_retention_mode = '' AND default_retention_days IS NULL AND default_retention_years IS NULL) OR (default_retention_mode != '' AND ((default_retention_days IS NOT NULL) != (default_retention_years IS NOT NULL)))),
    FOREIGN KEY (user_id) REFERENCES users(id)
);
CREATE INDEX buckets_user_id_idx ON buckets(user_id);

CREATE TABLE bucket_tags (
    bucket_id INTEGER NOT NULL,
    position INTEGER NOT NULL, -- keeps the order the client gave
    tag_key TEXT NOT NULL,
    tag_value TEXT NOT NULL,
    FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE,
    PRIMARY KEY (bucket_id, tag_key)
) WITHOUT ROWID;

CREATE TABLE sia_objects (
    id BLOB PRIMARY KEY, -- digest of the object's slab slices
    encrypted_data_key BLOB NOT NULL,
    data_signature BLOB NOT NULL,
    encrypted_metadata_key BLOB,
    encrypted_metadata BLOB,
    metadata_signature BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    created_at_gen INTEGER NOT NULL -- snapshot generation the id was first referenced at, kept on upsert
);

CREATE TABLE sia_slabs (
    id BLOB PRIMARY KEY,
    encryption_key BLOB NOT NULL,
    min_shards INTEGER NOT NULL,
    version INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE sia_slab_slices (
    sia_object_id BLOB NOT NULL,
    slice_index INTEGER NOT NULL, -- position of the slice within the object
    slab_id BLOB NOT NULL,
    offset INTEGER NOT NULL,
    length INTEGER NOT NULL,
    FOREIGN KEY (sia_object_id) REFERENCES sia_objects(id) ON DELETE CASCADE,
    FOREIGN KEY (slab_id) REFERENCES sia_slabs(id) ON DELETE CASCADE,
    PRIMARY KEY (sia_object_id, slice_index)
) WITHOUT ROWID;
CREATE INDEX sia_slab_slices_slab_id_idx ON sia_slab_slices(slab_id);

CREATE TABLE sia_slab_sectors (
    slab_id BLOB NOT NULL,
    sector_index INTEGER NOT NULL, -- position of the shard within the slab
    root BLOB NOT NULL,
    host_key BLOB NOT NULL,
    FOREIGN KEY (slab_id) REFERENCES sia_slabs(id) ON DELETE CASCADE,
    PRIMARY KEY (slab_id, sector_index)
) WITHOUT ROWID;

CREATE TABLE objects (
    bucket_id INTEGER REFERENCES buckets(id) NOT NULL,
    name TEXT NOT NULL,
    version_id TEXT NOT NULL DEFAULT '',
    seq INTEGER NOT NULL,
    is_delete_marker INTEGER NOT NULL DEFAULT FALSE,
    is_latest INTEGER NOT NULL DEFAULT TRUE, -- the current version of (bucket_id, name): the row with the highest seq
    content_md5 BLOB NOT NULL,
    metadata TEXT NOT NULL,
    size INTEGER NOT NULL,
    parts_count INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    filename TEXT, -- name of file for regular uploads or dir for multipart uploads
    sia_object_id BLOB REFERENCES sia_objects(id),
    object_lock_mode TEXT NOT NULL DEFAULT '' CHECK (object_lock_mode IN ('', 'GOVERNANCE', 'COMPLIANCE')),
    object_lock_retain_until INTEGER CHECK ((object_lock_mode = '' AND object_lock_retain_until IS NULL) OR (object_lock_mode != '' AND object_lock_retain_until IS NOT NULL)), -- unix milliseconds
    object_lock_legal_hold TEXT NOT NULL DEFAULT '' CHECK (object_lock_legal_hold IN ('', 'ON', 'OFF')), -- '' means never set
    noncurrent_at INTEGER, -- set when a version stops being current, which is when its successor was written
    upload_id BLOB, -- the multipart upload the version completed from, set only when GetPart may address its parts
    upload_versioning_enabled INTEGER CHECK (upload_versioning_enabled IN (FALSE, TRUE)) CHECK ((upload_id IS NULL) = (upload_versioning_enabled IS NULL)), -- bucket versioning when that upload was initiated
    -- non-empty objects must have a filename, a sia_object_id, or both (between uploading and pinning)
    CHECK ((size = 0 AND filename IS NULL AND sia_object_id IS NULL) OR (size > 0 AND (filename IS NOT NULL OR sia_object_id IS NOT NULL))),
    CHECK (is_delete_marker IN (FALSE, TRUE)),
    CHECK (is_latest IN (FALSE, TRUE)),
    PRIMARY KEY (bucket_id, name, version_id)
) WITHOUT ROWID;
CREATE INDEX objects_sia_object_id_idx ON objects(sia_object_id);
CREATE INDEX objects_filename_idx ON objects(filename) WHERE filename IS NOT NULL;
CREATE INDEX objects_bucket_id_updated_at_idx ON objects(bucket_id, updated_at);
CREATE INDEX objects_bucket_name_seq_idx ON objects(bucket_id, name, seq DESC);
CREATE UNIQUE INDEX objects_is_latest_idx ON objects(bucket_id, name) WHERE is_latest = TRUE;
CREATE INDEX objects_noncurrent_at_idx ON objects(bucket_id, noncurrent_at) WHERE is_latest = FALSE;
CREATE INDEX objects_delete_marker_updated_at_idx ON objects(bucket_id, updated_at) WHERE is_latest = TRUE AND is_delete_marker = TRUE;
CREATE UNIQUE INDEX objects_upload_id_idx ON objects(upload_id) WHERE upload_id IS NOT NULL;

CREATE TABLE unpinned_objects (
    sia_object_id BLOB PRIMARY KEY,
    pin_before INTEGER NOT NULL,
    next_attempt_at INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX unpinned_objects_next_attempt_at_idx ON unpinned_objects(next_attempt_at);

CREATE TABLE multipart_uploads (
    upload_id BLOB PRIMARY KEY,
    bucket_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    metadata TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    object_lock_mode TEXT NOT NULL DEFAULT '' CHECK (object_lock_mode IN ('', 'GOVERNANCE', 'COMPLIANCE')),
    object_lock_retain_until INTEGER CHECK ((object_lock_mode = '' AND object_lock_retain_until IS NULL) OR (object_lock_mode != '' AND object_lock_retain_until IS NOT NULL)), -- unix milliseconds
    object_lock_legal_hold TEXT NOT NULL DEFAULT '' CHECK (object_lock_legal_hold IN ('', 'ON', 'OFF')),
    checksum_algorithm TEXT NOT NULL DEFAULT '' CHECK (checksum_algorithm IN ('', 'CRC32', 'CRC32C', 'CRC64NVME', 'SHA1', 'SHA256')),
    checksum_type TEXT NOT NULL DEFAULT '' CHECK (checksum_type IN ('', 'COMPOSITE', 'FULL_OBJECT')) CHECK ((checksum_algorithm = '') = (checksum_type = '')),
    versioning_enabled INTEGER CHECK (versioning_enabled IN (FALSE, TRUE)), -- bucket versioning at initiation, NULL for an upload initiated before GetPart
    FOREIGN KEY (bucket_id) REFERENCES buckets(id)
);
CREATE INDEX multipart_uploads_bucket_id_name_idx ON multipart_uploads(bucket_id, name);
CREATE INDEX multipart_uploads_bucket_id_name_upload_id_idx ON multipart_uploads(bucket_id, name, upload_id);
CREATE INDEX multipart_uploads_bucket_id_created_at_idx ON multipart_uploads(bucket_id, created_at);

CREATE TABLE multipart_parts (
    upload_id BLOB NOT NULL,
    part_number INTEGER NOT NULL,
    filename TEXT NOT NULL,
    content_md5 BLOB NOT NULL,
    content_length INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    checksum BLOB,
    FOREIGN KEY (upload_id) REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE,
    PRIMARY KEY (upload_id, part_number)
);

CREATE TABLE multipart_upload_tags (
    upload_id BLOB NOT NULL,
    position INTEGER NOT NULL, -- keeps the order the client gave
    tag_key TEXT NOT NULL,
    tag_value TEXT NOT NULL,
    FOREIGN KEY (upload_id) REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE,
    PRIMARY KEY (upload_id, tag_key)
) WITHOUT ROWID;

CREATE TABLE object_parts (
    bucket_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    version_id TEXT NOT NULL DEFAULT '',
    part_number INTEGER NOT NULL,
    filename TEXT NOT NULL,
    content_md5 BLOB NOT NULL,
    content_length INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    checksum BLOB,
    FOREIGN KEY (bucket_id, name, version_id) REFERENCES objects(bucket_id, name, version_id) ON DELETE CASCADE,
    PRIMARY KEY (bucket_id, name, version_id, part_number)
);

CREATE TABLE object_tags (
    bucket_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    version_id TEXT NOT NULL,
    position INTEGER NOT NULL, -- keeps the order the client gave
    tag_key TEXT NOT NULL,
    tag_value TEXT NOT NULL,
    FOREIGN KEY (bucket_id, name, version_id) REFERENCES objects(bucket_id, name, version_id) ON DELETE CASCADE,
    PRIMARY KEY (bucket_id, name, version_id, tag_key)
) WITHOUT ROWID;

CREATE TABLE orphaned_objects (
    sia_object_id BLOB PRIMARY KEY,
    orphaned_at_gen INTEGER NOT NULL,
    created_at_gen INTEGER NOT NULL -- creation stamp carried over from the sia object
);
CREATE INDEX orphaned_objects_gen_idx ON orphaned_objects(orphaned_at_gen);

CREATE TABLE snapshots (
    id INTEGER PRIMARY KEY,
    created_at INTEGER NOT NULL,
    object_count INTEGER NOT NULL, -- uploaded objects captured by the snapshot

    sia_object_id BLOB, -- snapshot object on the network, set before the pin is issued

    gen INTEGER NOT NULL, -- generation the snapshot started at
    gen_completed INTEGER, -- generation it completed at, NULL until pinned

    state INTEGER NOT NULL, -- lifecycle state, values defined in snapshots.go
    state_since INTEGER NOT NULL, -- when the current state was entered
    scheduled INTEGER NOT NULL DEFAULT FALSE CHECK (scheduled IN (FALSE, TRUE)) -- taken by the snapshot schedule
);

-- serves the orphan guard, both halves probe by completion generation
CREATE INDEX snapshots_gen_completed_idx ON snapshots(gen_completed, gen);

-- one record per snapshot object
CREATE UNIQUE INDEX snapshots_sia_object_id_idx ON snapshots(sia_object_id) WHERE sia_object_id IS NOT NULL;

CREATE TABLE bucket_lifecycle_configurations (
    bucket_id INTEGER PRIMARY KEY,
    configuration TEXT NOT NULL,
    FOREIGN KEY (bucket_id) REFERENCES buckets(id) ON DELETE CASCADE
);

CREATE TABLE stats (
    stat TEXT PRIMARY KEY NOT NULL,
    stat_value INTEGER NOT NULL CHECK (stat_value >= 0)
);

-- initialize the upload pipeline stat counters
INSERT INTO stats (stat, stat_value) VALUES
    ('pending_objects', 0),
    ('pending_size', 0),
    ('uploaded_objects', 0),
    ('uploaded_size', 0),
    ('unpinned_objects', 0),
    ('orphaned_objects', 0),
    ('multipart_uploads', 0);

CREATE TABLE global_settings (
	id INTEGER PRIMARY KEY NOT NULL DEFAULT 0 CHECK (id = 0), -- enforce a single row
	db_version INTEGER NOT NULL, -- used for migrations
	app_key BLOB,
	indexer_url TEXT,
	last_sync_at INTEGER NOT NULL DEFAULT 0,
	last_sync_key BLOB NOT NULL DEFAULT X'0000000000000000000000000000000000000000000000000000000000000000',
	snapshot_gen INTEGER NOT NULL DEFAULT 0,
	snapshot_schedule TEXT NOT NULL DEFAULT '',
	snapshot_schedule_since INTEGER NOT NULL DEFAULT 0,
	-- a retention count requires a schedule to take the snapshots it keeps
	snapshot_keep_daily INTEGER NOT NULL DEFAULT 0 CHECK (snapshot_keep_daily = 0 OR snapshot_schedule != ''),
	snapshot_keep_weekly INTEGER NOT NULL DEFAULT 0 CHECK (snapshot_keep_weekly = 0 OR snapshot_schedule != ''),
	snapshot_keep_monthly INTEGER NOT NULL DEFAULT 0 CHECK (snapshot_keep_monthly = 0 OR snapshot_schedule != ''),
	-- app_key and indexer_url are always set or nulled together
	CHECK ((app_key IS NULL AND indexer_url IS NULL) OR (app_key IS NOT NULL AND indexer_url IS NOT NULL))
);

-- initialize the global settings table
INSERT INTO global_settings (id, db_version) VALUES (0, 0); -- should not be changed
