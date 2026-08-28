package riverdatabasesql_test

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/rivershared/util/dbutil"
	"github.com/riverqueue/river/rivershared/util/urlutil"
)

const (
	durablePeriodicJobsDatabaseSQLURLDefault = "postgres://localhost/river_test?sslmode=disable"

	durablePeriodicJobsDatabaseSQLJobID     = "databasesql-e2e"
	durablePeriodicJobsDatabaseSQLFirstTick = time.Hour
	durablePeriodicJobsDatabaseSQLSlowTick  = 24 * time.Hour
)

type DurablePeriodicJobsDatabaseSQLArgs struct{}

func (DurablePeriodicJobsDatabaseSQLArgs) Kind() string { return "database_sql_durable_periodic_job" }

type DurablePeriodicJobsDatabaseSQLWorker struct {
	river.WorkerDefaults[DurablePeriodicJobsDatabaseSQLArgs]
}

func (w *DurablePeriodicJobsDatabaseSQLWorker) Work(ctx context.Context, job *river.Job[DurablePeriodicJobsDatabaseSQLArgs]) error {
	return nil
}

// TestDurablePeriodicJobsDatabaseSQLEndToEnd exercises durable periodic jobs
// through the database/sql dialect end to end: a registered periodic job's
// cursor must appear in river_periodic_job once a client has led, survive a
// graceful stop, and still be intact when a fresh client comes up registering
// the same ID under a slower schedule.
//
// The root package's internal test signals aren't importable from this module,
// so leadership and enqueuer activity are observed through the table itself.
func TestDurablePeriodicJobsDatabaseSQLEndToEnd(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Mirrors the driver test-suite URL handling: TEST_DATABASE_URL wins when
	// set, otherwise fall back to a local development database.
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	if databaseURL == "" {
		databaseURL = durablePeriodicJobsDatabaseSQLURLDefault
	}

	dbPool, err := sql.Open("pgx", urlutil.DatabaseSQLCompatibleURL(databaseURL))
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbPool.Close() })

	driver := riverdatabasesql.New(dbPool)

	schema := riverdbtest.TestSchema(ctx, t, driver, nil)
	qualifiedTable := dbutil.SafeIdentifier(schema) + ".river_periodic_job"

	cursorExists := func() bool {
		var exists bool
		// The schema component was sanitized with dbutil.SafeIdentifier above.
		//nolint:gosec
		err := dbPool.QueryRowContext(ctx,
			"SELECT EXISTS (SELECT 1 FROM "+qualifiedTable+" WHERE id = $1)",
			durablePeriodicJobsDatabaseSQLJobID).Scan(&exists)
		require.NoError(t, err)
		return exists
	}

	fetchCursor := func(t *testing.T) (time.Time, time.Time) {
		t.Helper()

		var nextRunAt, updatedAt time.Time
		// The schema component was sanitized with dbutil.SafeIdentifier above.
		//nolint:gosec
		err := dbPool.QueryRowContext(ctx,
			"SELECT next_run_at, updated_at FROM "+qualifiedTable+" WHERE id = $1",
			durablePeriodicJobsDatabaseSQLJobID).Scan(&nextRunAt, &updatedAt)
		require.NoError(t, err)
		return nextRunAt, updatedAt
	}

	newClientFunc := func(interval time.Duration) *river.Client[*sql.Tx] {
		workers := river.NewWorkers()
		river.AddWorker(workers, &DurablePeriodicJobsDatabaseSQLWorker{})

		client, err := river.NewClient(driver, &river.Config{
			DurablePeriodicJobs: river.DurablePeriodicJobsConfig{
				Enabled:               true,
				StartStaggerThreshold: -1,
			},
			ID: "databasesql-durable-periodic",
			Logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
				Level: slog.LevelWarn,
			})),
			PeriodicJobs: []*river.PeriodicJob{river.NewPeriodicJob(
				river.PeriodicInterval(interval),
				func() (river.JobArgs, *river.InsertOpts) {
					return DurablePeriodicJobsDatabaseSQLArgs{}, nil
				},
				&river.PeriodicJobOpts{ID: durablePeriodicJobsDatabaseSQLJobID},
			)},
			Queues: map[string]river.QueueConfig{
				river.QueueDefault: {MaxWorkers: 1},
			},
			Schema:   schema,
			TestOnly: true,
			Workers:  workers,
		})
		require.NoError(t, err)
		return client
	}

	gracefulStop := func(client *river.Client[*sql.Tx]) {
		stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stopCancel()
		require.NoError(t, client.Stop(stopCtx))
	}

	// First generation: the hourly schedule anchors the durable cursor.
	startRef := time.Now().UTC().Truncate(time.Microsecond)

	clientFast := newClientFunc(durablePeriodicJobsDatabaseSQLFirstTick)
	require.NoError(t, clientFast.Start(ctx))

	require.Eventually(t, cursorExists, 15*time.Second, 20*time.Millisecond,
		"expected a durable periodic job record once the first client led")

	persistedNextRunAt, persistedUpdatedAt := fetchCursor(t)
	require.True(t, persistedNextRunAt.After(startRef),
		"expected next_run_at anchored after the first client started, got %s", persistedNextRunAt)
	require.True(t, persistedNextRunAt.Before(startRef.Add(durablePeriodicJobsDatabaseSQLFirstTick+time.Minute)),
		"expected next_run_at to sit roughly one hourly period out, got %s", persistedNextRunAt)

	gracefulStop(clientFast)

	// Second generation: an upgraded (slower) schedule registers the same ID.
	// The persisted cursor must neither regress to the slow anchor nor vanish;
	// it can only have been rewritten verbatim by the resume path.
	clientSlow := newClientFunc(durablePeriodicJobsDatabaseSQLSlowTick)
	require.NoError(t, clientSlow.Start(ctx))

	var resumedNextRunAt, resumedUpdatedAt time.Time
	require.Eventually(t, func() bool {
		resumedNextRunAt, resumedUpdatedAt = fetchCursor(t)
		return resumedUpdatedAt.After(persistedUpdatedAt)
	}, 15*time.Second, 20*time.Millisecond,
		"expected the second client's scheduling pass to touch the durable record")

	require.Equal(t,
		persistedNextRunAt.Truncate(time.Microsecond),
		resumedNextRunAt.Truncate(time.Microsecond),
		"durable cursor changed across restart despite the slower replacement schedule")

	gracefulStop(clientSlow)
}
