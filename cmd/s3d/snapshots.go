package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/sia"
	"github.com/SiaFoundation/s3d/sia/objects"
	"github.com/SiaFoundation/s3d/sia/persist/sqlite"
	"go.sia.tech/core/types"
	sdk "go.sia.tech/siastorage"
)

const (
	snapshotsUsage = `Usage: s3d snapshots [command]

Manage database snapshots backed up to Sia.

Commands:
	create		Back up the database and upload it to Sia
	list		List snapshots
	delete		Delete a snapshot and unpin its Sia object
	restore		Restore a database from a snapshot on Sia
	schedule	Manage the snapshot schedule
`

	snapshotsCreateUsage = `Usage: s3d snapshots create

Flush any pending objects to Sia, then back up the database and upload it as a
pinned snapshot object. The flush can take a while.`

	snapshotsListUsage = `Usage: s3d snapshots list

List the snapshots recorded by the running instance, newest first. The first
line reports whether the instance has finished syncing with the Sia network.`

	snapshotsDeleteUsage = `Usage: s3d snapshots delete <sia object id>

Unpin a snapshot's Sia object from the network and remove its record, so the
objects it was withholding can be unpinned.

Snapshots are addressed by their Sia object ID, printed when a snapshot is
created and by 'snapshots list'.`

	snapshotsRestoreUsage = `Usage: s3d snapshots restore [--out <dir>] [<sia object id>]

Restore a database from a snapshot stored on Sia into a new data directory.

Run it with no arguments for an interactive restore. It prompts for a recovery
phrase when this machine has no app key, lists the snapshots stored on the
network and asks which one to restore and where to put it. Listing enumerates
every object in the account, so it takes longer the more you have stored.

Given a Sia object ID the snapshot is fetched in a single request and written
to the --out directory, without enumerating and, on a machine that already
holds an authorized app key, without prompting. The object ID is printed when a
snapshot is created and by 'snapshots list'.

Choose an empty folder or a path for a new folder. After saving the snapshot,
s3d prints how to use the restored database on every restart.`

	snapshotsScheduleUsage = `Usage: s3d snapshots schedule [command]

Print the snapshot schedule and its retention.

Commands:
	set		Set the snapshot schedule and its retention
	disable		Disable scheduled snapshots
`

	snapshotsScheduleSetUsage = `Usage: s3d snapshots schedule set [--keep-daily <n>] [--keep-weekly <n>] [--keep-monthly <n>] <expression>

Take snapshots on a cron schedule. The expression has five fields, minute,
hour, day of month, month and day of week, or is one of these descriptors:

	@hourly		0 * * * *	at the start of every hour
	@daily		0 0 * * *	at midnight
	@weekly		0 0 * * 0	at midnight on Sunday
	@monthly	0 0 1 * *	at midnight on the first of the month
	@yearly		0 0 1 1 *	at midnight on the first of January

It runs in the local time zone of the instance, read when s3d starts.

Each count keeps the newest scheduled snapshot of that many days, weeks or
months and the sets are combined. At least one count must be positive. The
command replaces the whole schedule, so a count left out is zero. Snapshots
created with 'snapshots create' are never pruned.

Examples:
	s3d snapshots schedule set --keep-daily 7 "0 3 * * *"
	s3d snapshots schedule set --keep-daily 7 --keep-weekly 4 --keep-monthly 12 @daily
	s3d snapshots schedule set --keep-daily 14 "0 */6 * * *"`

	snapshotsScheduleDisableUsage = `Usage: s3d snapshots schedule disable

Stop taking scheduled snapshots. Existing snapshots are kept.`
)

func runSnapshotsCreate(ctx context.Context, cmd *flag.FlagSet) {
	if len(cmd.Args()) != 0 {
		cmd.Usage()
		os.Exit(1)
	}
	client := newAdminClient()

	fmt.Println("Backing up the database and uploading it to Sia. This may take a while...")
	var snapshot s3.Snapshot
	err := client.request(ctx, http.MethodPost, "/snapshots", nil, &snapshot)
	checkFatalError("failed to create snapshot", err)

	fmt.Printf("Created snapshot %s with %d objects.\n", snapshot.SiaObjectID, snapshot.ObjectCount)
}

func runSnapshotsList(ctx context.Context, cmd *flag.FlagSet) {
	if len(cmd.Args()) != 0 {
		cmd.Usage()
		os.Exit(1)
	}
	client := newAdminClient()

	var list s3.SnapshotList
	err := client.request(ctx, http.MethodGet, "/snapshots", nil, &list)
	checkFatalError("failed to list snapshots", err)

	if list.Synced {
		fmt.Println("The listing is in sync with the Sia network.")
	} else {
		fmt.Println(ansiStyle("33", "Not yet in sync with the Sia network, the listing may be incomplete."))
	}

	if len(list.Snapshots) == 0 {
		fmt.Println("No snapshots.")
		return
	}

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SIA OBJECT ID\tCREATED\tOBJECTS\tSCHEDULED")
	for _, snap := range list.Snapshots {
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\n", snap.SiaObjectID, snap.CreatedAt.Format(time.RFC3339), snap.ObjectCount, scheduledMark(snap.Scheduled))
	}
	w.Flush()
}

func runSnapshotsDelete(ctx context.Context, cmd *flag.FlagSet) {
	if len(cmd.Args()) != 1 {
		cmd.Usage()
		os.Exit(1)
	}
	client := newAdminClient()

	var objectID types.Hash256
	checkFatalError("invalid Sia object id", objectID.UnmarshalText([]byte(cmd.Arg(0))))

	err := client.request(ctx, http.MethodDelete, "/snapshots/"+objectID.String(), nil, nil)
	checkFatalError("failed to delete snapshot", err)

	fmt.Println("Deleted snapshot", objectID)
}

func runSnapshotsRestore(ctx context.Context, cmd *flag.FlagSet, out string) {
	if len(cmd.Args()) > 1 {
		cmd.Usage()
		os.Exit(1)
	}
	interactive := len(cmd.Args()) == 0

	var objectID types.Hash256
	if !interactive {
		checkFatalError("invalid Sia object id", objectID.UnmarshalText([]byte(cmd.Arg(0))))
		if out == "" {
			checkFatalError("failed to restore snapshot", errors.New("--out is required when restoring by Sia object id"))
		}
	}

	destDir := out
	if destDir != "" {
		var err error
		destDir, err = prepareRestoreDir(destDir)
		checkFatalError("invalid destination", err)
	}

	sdkClient := openRestoreSDK(ctx)

	var snap sia.RemoteSnapshot
	if interactive {
		fmt.Println("Looking for snapshots on Sia. This may take a while...")
		snapshots, err := sia.ListRemoteSnapshots(ctx, sdkClient)
		checkFatalError("failed to list remote snapshots", err)
		snap = promptSnapshot(snapshots)
	} else {
		fmt.Println("Fetching snapshot", objectID)
		fetched, err := sia.FetchRemoteSnapshot(ctx, sdkClient, objectID)
		checkFatalError("failed to fetch snapshot", err)
		checkFatalError("failed to restore snapshot", checkSnapshotVersion(fetched))
		snap = fetched
	}

	if destDir == "" {
		destDir = promptRestoreDir()
	}
	dbPath := filepath.Join(destDir, "s3d.db")

	// download to a temporary file so a failed restore cannot leave a
	// truncated database behind
	tmp, err := os.CreateTemp(destDir, "restore-*.tmp")
	checkFatalError("failed to create temporary file", err)

	// remove the partial download before exiting
	checkFatalRestoreError := func(msg string, err error) {
		if err == nil {
			return
		}
		os.Remove(tmp.Name())
		checkFatalError(msg, err)
	}

	fmt.Println("Downloading snapshot", snap.ObjectID)
	if err := sia.DownloadSnapshot(ctx, sdkClient, snap, tmp); err != nil {
		tmp.Close()
		checkFatalRestoreError("failed to download snapshot", err)
	} else if err := tmp.Sync(); err != nil {
		tmp.Close()
		checkFatalRestoreError("failed to sync snapshot", err)
	} else if err := tmp.Close(); err != nil {
		checkFatalRestoreError("failed to close snapshot", err)
	}
	checkFatalRestoreError("failed to write database", os.Rename(tmp.Name(), dbPath))
	checkFatalError("failed to sync the destination", syncDir(destDir))

	fmt.Printf("Saved the %s snapshot with %d objects to %s.\n", snap.Metadata.CreatedAt.Format(time.RFC3339), snap.Metadata.ObjectCount, strconv.Quote(dbPath))
	if runtime.GOOS == "windows" {
		fmt.Println("Run these commands in PowerShell.")
	}
	fmt.Println()

	dir := os.Getenv(dataDirEnvVar)
	assignments := []string{dataDirEnvVar + "=" + destDir}
	if oldConfig, err := filepath.Abs(filepath.Join(dir, "s3d.yml")); dir != "" && err == nil && configFile == oldConfig && os.Getenv(configFileEnvVar) == "" {
		assignments = append(assignments, configFileEnvVar+"="+configFile)
	}

	if configFile == "" {
		fmt.Println("Create a config file and set an admin password.")
		printEnvCommand("s3d config", assignments...)
		fmt.Println()
		if dir == "" {
			fmt.Println("Then run 's3d' and check the database path in the startup log.")
			return
		}
		fmt.Println("Then set this environment variable where you start s3d and start it as usual.")
		printEnvCommand("", assignments...)
	} else {
		fmt.Println("To try it, stop s3d and start it once on the restored database.")
		printEnvCommand("s3d", assignments...)
		fmt.Println()
		if dir == "" {
			fmt.Printf("To keep it, set the data folder in the config file %s and start s3d as usual.\n", strconv.Quote(configFile))
			fmt.Printf("  directory: %s\n", strconv.Quote(destDir))
		} else {
			noun := "this environment variable"
			if len(assignments) > 1 {
				noun = "these environment variables"
			}
			fmt.Printf("To keep it, set %s where you start s3d and start it as usual.\n", noun)
			printEnvCommand("", assignments...)
		}
	}
	fmt.Println()
	fmt.Println("Check the database path in the startup log.")
}

func runSnapshotsSchedule(ctx context.Context, cmd *flag.FlagSet) {
	if len(cmd.Args()) != 0 {
		cmd.Usage()
		os.Exit(1)
	}
	client := newAdminClient()

	var sched s3.SnapshotSchedule
	err := client.request(ctx, http.MethodGet, "/settings/snapshots", nil, &sched)
	checkFatalError("failed to load snapshot schedule", err)

	if sched.Expression == "" {
		fmt.Println("Scheduled snapshots are disabled.")
		return
	}
	printSnapshotSchedule(sched)
}

func runSnapshotsScheduleSet(ctx context.Context, cmd *flag.FlagSet, sched s3.SnapshotSchedule) {
	if len(cmd.Args()) != 1 {
		cmd.Usage()
		os.Exit(1)
	}
	sched.Expression = strings.TrimSpace(cmd.Arg(0))
	if sched.Expression == "" {
		cmd.Usage()
		os.Exit(1)
	}
	client := newAdminClient()

	err := client.request(ctx, http.MethodPut, "/settings/snapshots", sched, nil)
	checkFatalError("failed to set snapshot schedule", err)
	printSnapshotSchedule(sched)
}

func runSnapshotsScheduleDisable(ctx context.Context, cmd *flag.FlagSet) {
	if len(cmd.Args()) != 0 {
		cmd.Usage()
		os.Exit(1)
	}
	client := newAdminClient()

	err := client.request(ctx, http.MethodDelete, "/settings/snapshots", nil, nil)
	checkFatalError("failed to disable scheduled snapshots", err)
	fmt.Println("Scheduled snapshots are disabled.")
}

// openRestoreSDK builds an SDK client from the app key recorded in the
// configured data directory and prompts the user to log in when that key is
// missing or no longer authorized. No database is created either way.
func openRestoreSDK(ctx context.Context) *sia.IndexdSDK {
	appKey, indexerURL, found, err := existingAppKey()
	checkFatalError("failed to read the app key", err)

	if found {
		builder, err := newSDKBuilder(indexerURL)
		checkFatalError("failed to create SDK builder", err)
		defer builder.Close()

		sdkClient, err := builder.Connect(ctx, appKey)
		if err == nil {
			return sia.NewSDK(sdkClient)
		} else if !errors.Is(err, sdk.ErrUnauthorized) {
			checkFatalError("failed to create SDK client", err)
		}
		fmt.Println(ansiStyle("33", "The app key in "+cfg.Directory+" is no longer authorized."))
	} else {
		fmt.Println("No app key found in", cfg.Directory)
	}
	fmt.Println("Log in to reach the snapshots stored on the Sia network.")
	fmt.Println("")

	indexerURL = promptIndexerURL()
	phrase := promptExistingRecoveryPhrase()

	sdkClient, err := registerSDK(ctx, indexerURL, phrase)
	checkFatalError("failed to log in", err)
	return sia.NewSDK(sdkClient)
}

// promptSnapshot prints the snapshots stored on the network, marking those
// this build cannot read, and reads the one to restore.
func promptSnapshot(snapshots []sia.RemoteSnapshot) sia.RemoteSnapshot {
	if len(snapshots) == 0 {
		checkFatalError("failed to restore snapshot", errors.New("no snapshots found on the network"))
	}

	var restorable int
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "#\tSIA OBJECT ID\tCREATED\tOBJECTS\tSCHEDULED\tDB VERSION\tS3D VERSION")
	for i, snap := range snapshots {
		m, note := snap.Metadata, ""
		if checkSnapshotVersion(snap) != nil {
			note = "\tneeds a newer s3d"
		} else {
			restorable++
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%s\t%d\t%s%s\n", i+1, snap.ObjectID, m.CreatedAt.Format(time.RFC3339), m.ObjectCount, scheduledMark(m.Scheduled), m.DBVersion, m.S3DVersion, note)
	}
	w.Flush()
	fmt.Println("")
	if restorable == 0 {
		checkFatalError("failed to restore snapshot", errors.New("every snapshot on the network needs a newer s3d"))
	}

	for {
		input := readInput(fmt.Sprintf("Snapshot to restore (1-%d)", len(snapshots)))
		n, err := strconv.Atoi(input)
		if err != nil || n < 1 || n > len(snapshots) {
			fmt.Println(ansiStyle("31", fmt.Sprintf("Enter a number between 1 and %d.", len(snapshots))))
			continue
		}
		if err := checkSnapshotVersion(snapshots[n-1]); err != nil {
			fmt.Println(ansiStyle("31", err.Error()))
			continue
		}
		return snapshots[n-1]
	}
}

// promptRestoreDir reads the directory to restore into, repeating until one is
// given that a restore cannot overwrite anything in.
func promptRestoreDir() string {
	for {
		dir := readInput("Directory to restore into")
		if dir == "" {
			continue
		}
		abs, err := prepareRestoreDir(dir)
		if err != nil {
			fmt.Println(ansiStyle("31", err.Error()))
			continue
		}
		return abs
	}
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

// prepareRestoreDir creates dir when it is missing, reports an error when it
// already holds anything and returns its absolute path.
func prepareRestoreDir(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	entries, err := os.ReadDir(abs)
	if errors.Is(err, os.ErrNotExist) {
		return abs, os.MkdirAll(abs, 0700)
	} else if err != nil {
		return "", err
	} else if len(entries) != 0 {
		return "", fmt.Errorf("%s is not empty, restore into a new directory", abs)
	}
	return abs, nil
}

// checkSnapshotVersion reports whether this build can read the snapshot's
// database image.
func checkSnapshotVersion(snap sia.RemoteSnapshot) error {
	if v := sqlite.SchemaVersion(); snap.Metadata.DBVersion > v {
		return fmt.Errorf("snapshot database version %d is newer than the %d this build supports", snap.Metadata.DBVersion, v)
	} else if enc := snap.Metadata.Encoding; enc != objects.SnapshotEncodingGzip {
		return fmt.Errorf("snapshot encoding %q is not supported by this build", enc)
	}
	return nil
}

// scheduledMark renders the scheduled column of a snapshot table.
func scheduledMark(scheduled bool) string {
	if scheduled {
		return "yes"
	}
	return ""
}

// printEnvCommand prints NAME=value assignments, followed by cmd when it is not empty, in the form of the shell of
// the running OS.
func printEnvCommand(cmd string, assignments ...string) {
	quoted := make([]string, 0, len(assignments))
	for _, a := range assignments {
		name, value, _ := strings.Cut(a, "=")
		if runtime.GOOS == "windows" {
			quoted = append(quoted, fmt.Sprintf("$env:%s = '%s'", name, strings.ReplaceAll(value, "'", "''")))
		} else {
			quoted = append(quoted, fmt.Sprintf("%s='%s'", name, strings.ReplaceAll(value, "'", "'\"'\"'")))
		}
	}
	if cmd != "" && runtime.GOOS != "windows" {
		fmt.Printf("  %s %s\n", strings.Join(quoted, " "), cmd)
		return
	}
	for _, q := range quoted {
		fmt.Println("  " + q)
	}
	if cmd != "" {
		fmt.Println("  " + cmd)
	}
}

func printSnapshotSchedule(sched s3.SnapshotSchedule) {
	fmt.Printf("Schedule:     %s\n", sched.Expression)
	fmt.Printf("Keep daily:   %d\n", sched.KeepDaily)
	fmt.Printf("Keep weekly:  %d\n", sched.KeepWeekly)
	fmt.Printf("Keep monthly: %d\n", sched.KeepMonthly)
}
