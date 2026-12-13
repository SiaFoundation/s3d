//go:build tox

package tox_test

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/sia"
	"github.com/SiaFoundation/s3d/sia/persist/sqlite"
	"go.sia.tech/core/types"
	"go.sia.tech/indexd/testutils"
	sdk "go.sia.tech/siastorage"
	"go.uber.org/zap"
	"gopkg.in/ini.v1"
)

func TestS3(t *testing.T) {
	log := zap.NewNop()
	dir := t.TempDir()

	// resolve the s3-tests directory
	testsDir := os.Getenv("S3_TESTS_DIR")
	if testsDir == "" {
		t.Skip("S3_TESTS_DIR not set")
	}

	// create a Sia cluster with 30 hosts
	cluster := testutils.NewCluster(t, testutils.WithLogger(log), testutils.WithHosts(30))

	// create an account and wait for contracts
	sk := cluster.AddAccount(t)
	cluster.WaitForContracts(t)

	// create the SDK client
	builder, err := sdk.NewBuilder(cluster.Indexer.AppURL, sdk.AppMetadata{
		AppID:       types.HashBytes([]byte("s3d-tox")),
		Name:        "s3d tox tests",
		Description: "S3 compatibility tests for s3d",
	})
	if err != nil {
		t.Fatalf("failed to create SDK builder: %v", err)
	}
	sdk.SetLogger(log.Named("sdk"))
	sdkClient, err := builder.Connect(t.Context(), sk)
	if err != nil {
		t.Fatalf("failed to create SDK: %v", err)
	}

	// create store
	store, err := sqlite.OpenDatabase(filepath.Join(dir, "s3d.sqlite"), log)
	if err != nil {
		t.Fatalf("failed to open database: %v", err)
	}

	// parse tox conf
	ini.DefaultHeader = true
	toxConf, err := ini.Load("tox.conf")
	if err != nil {
		t.Fatalf("failed to load tox.conf: %v", err)
	}

	// create users and access keys from tox.conf sections
	seen := make(map[string]bool)
	for _, section := range toxConf.Sections() {
		ak := section.Key("access_key").String()
		ssk := section.Key("secret_key").String()
		uid := section.Key("user_id").String()
		if ak == "" || ssk == "" || seen[ak] {
			continue
		}
		seen[ak] = true
		if uid == "" {
			uid = ak
		}
		if err := store.CreateUser(uid); err != nil && !errors.Is(err, s3.ErrUserAlreadyExists) {
			t.Fatalf("failed to create user: %v", err)
		}
		if err := store.CreateAccessKey(uid, ak, ssk); err != nil {
			t.Fatalf("failed to create access key: %v", err)
		}
	}
	// run the lifecycle loop every second and treat a "day" as 11s so the
	// expiration tests observe objects expiring without waiting real days. The
	// 11s window keeps a Days=5 rule live at the tests' 40s check but expired
	// by their 70s check.
	backend, err := sia.New(t.Context(), sia.NewSDK(sdkClient), store, dir,
		sia.WithLogger(log.Named("backend")),
		sia.WithLifecycleLoopInterval(time.Second),
		sia.WithLifecycleDayDuration(11*time.Second),
	)
	if err != nil {
		t.Fatalf("failed to create Sia backend: %v", err)
	}

	// start the s3 server
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	server := &http.Server{Handler: s3.New(backend, s3.WithLogger(log.Named("s3")))}
	errCh := make(chan error, 1)
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			errCh <- err
			return
		}
		close(errCh)
	}()
	t.Cleanup(func() {
		server.Close()
		backend.Close()
		sdkClient.Close()
		builder.Close()
		store.Close()
		if err := <-errCh; err != nil {
			t.Errorf("server error: %v", err)
		}
	})

	// write the s3tests.conf with the allocated port
	port := listener.Addr().(*net.TCPAddr).Port
	toxConf.Section("DEFAULT").Key("port").SetValue(fmt.Sprintf("%d", port))
	confPath := filepath.Join(t.TempDir(), "s3tests.conf")
	if err := toxConf.SaveTo(confPath); err != nil {
		t.Fatalf("failed to write s3tests.conf: %v", err)
	}

	// we ignore the following tests
	//  - the ones that require AWSv2 signatures since we only support v4
	//  - tests sending a mismatched "Expect" header, which S3 ignores but
	//    Go's http server answers with "417 Expectation Failed"
	//  - tests marked "fails_on_rgw" since they cannot manipulate request
	//    headers correctly
	//  - tests around ACLs since we do not implement ACL handling
	t.Run("test_headers", func(t *testing.T) {
		runTox(t, confPath, testsDir,
			"s3tests/functional/test_headers.py",
			"-m", "not s3d_unsupported and not auth_aws2 and not fails_on_rgw",
			"-k", "not _create_bad_expect_mismatch and not _acl",
		)
	})

	// run all test_s3.py tests except those for features we do not support.
	// The marker exclusions cover broad categories while the -k exclusions
	// catch unmarked tests that use unsupported features by name.
	t.Run("test_s3", func(t *testing.T) {
		runTox(t, confPath, testsDir,
			"s3tests/functional/test_s3.py",
			"-m", "not s3d_unsupported and not bucket_logging and not encryption and not sse_s3 and not bucket_encryption and not lifecycle_transition and not object_ownership and not cloud_restore and not iam_user and not iam_account",
			// the policy-status and tags_acl_public tests carry _acl in their
			// names but only use bucket policies, so they stay in.
			//
			// lifecycle_expiration_tags and lifecycle_expiration_versioned_tags2
			// put Prefix, Tag and And side by side in one Filter and are marked
			// fails_on_aws.
			//
			// the delete_marker_* tests read an x-amz-delete-marker header off
			// the 404, which we do not report.
			//
			// bucket_recreate_not_overriding, bucket_list_return_data_versioning
			// and versioning_concurrent_multi_object_delete re-create a bucket
			// they own and expect success, which AWS only allows in us-east-1.
			// We answer BucketAlreadyOwnedByYou in every region.
			//
			// post_object tests sign their form with SigV2 or send it
			// anonymously, so none reach our SigV4 path.
			//
			// multipart_reupload_checksum completes a finished upload twice and
			// expects the idempotent answer AWS gives. We delete the upload on
			// completion and answer NoSuchUpload.
			//
			// put_excess_tags expects RGW's InvalidTag for more than 10 tags.
			// We return BadRequest, matching AWS.
			//
			// put_obj_with_tags expects the tag set sorted by key, which AWS
			// does not specify. We return the order the client sent.
			//
			// request_obj_tag registers its X-Amz-Tagging hook on the owner's
			// client and uploads with the alt client, so the tagged request is
			// never sent.
			//
			// cors_origin tests read the bucket anonymously through a
			// public-read ACL. cors_origin_response also expects a 403 for a
			// GET from an origin no rule matches, which we serve without CORS
			// headers.
			//
			// cors_presigned_url_non_preflight expects no CORS headers from a
			// bucket without a CORS configuration, where we keep the
			// permissive default, and a 403 for a POST no rule allows.
			//
			// the _v2 presigned CORS tests use SigV2 for bucket setup.
			"-k", "(not _acl or publicpolicy_acl_bucket_policy_status or nonpublicpolicy_acl_bucket_policy_status or get_tags_acl_public or put_tags_acl_public) and not multipart_reupload_checksum and not post_object and not _torrent and not cors_origin and not cors_presigned_url_non_preflight and not (cors_presigned and _v2) and not lifecycle_expiration_tags and not lifecycle_expiration_versioned and not delete_marker_nonversioned and not delete_marker_expiration and not lifecycle_transition_set_invalid_date and not bucket_recreate_not_overriding and not bucket_list_return_data_versioning and not versioning_concurrent_multi_object_delete and not request_obj_tag and not put_obj_with_tags and not put_excess_tags",
		)
	})

	// the following suites are currently disabled; uncomment to enable

	// t.Run("test_iam", func(t *testing.T) {
	// 	runTox(t, confPath, testsDir, "s3tests/functional/test_iam.py")
	// })

	// t.Run("test_s3select", func(t *testing.T) {
	// 	runTox(t, confPath, testsDir, "s3tests/functional/test_s3select.py")
	// })

	// t.Run("test_sns", func(t *testing.T) {
	// 	runTox(t, confPath, testsDir, "s3tests/functional/test_sns.py")
	// })

	// t.Run("test_sts", func(t *testing.T) {
	// 	runTox(t, confPath, testsDir, "s3tests/functional/test_sts.py")
	// })

	// t.Run("test_utils", func(t *testing.T) {
	// 	runTox(t, confPath, testsDir, "s3tests/functional/test_utils.py")
	// })
}

func runTox(t *testing.T, confPath, testsDir string, args ...string) {
	t.Helper()

	toxArgs := []string{"run", "--skip-pkg-install", "-c", testsDir, "--"}
	toxArgs = append(toxArgs, args...)

	cmd := exec.CommandContext(t.Context(), "tox", toxArgs...)
	cmd.Env = append(os.Environ(),
		"S3TEST_CONF="+confPath,
		"S3_USE_SIGV4=True",
	)

	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	err := cmd.Run()
	output := buf.String()
	if err != nil {
		t.Fatalf("tox failed: %v\n%s", err, output)
	}
	t.Log(output)
}
