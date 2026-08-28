package river

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/maintenance"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/util/dbutil"
	"github.com/riverqueue/river/rivertype"
)

// Identifiers in this file use the unique "durableAdv" prefix throughout. The
// sibling file durable_periodic_job_cluster_test.go is being extended in
// parallel, so no symbol here may collide with anything declared there.

// durableAdvPeriodicJobTableRestoreDDL restores river_periodic_job from scratch
// after durableAdvDropPeriodicJobTable dropped it. Statements are copied
// verbatim from riverdriver/riverpgxv5/migration/main/008_periodic_job.up.sql;
// that migration's `/* TEMPLATE: schema */` placeholder is spelled `__SCHEMA__`
// here and expanded to the quoted test schema by
// durableAdvCreatePeriodicJobTable.
const durableAdvPeriodicJobTableRestoreDDL = `
CREATE TABLE IF NOT EXISTS __SCHEMA__river_periodic_job (
    id text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    next_run_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT river_periodic_job_id_length
        CHECK (char_length(id) > 0 AND char_length(id) < 512)
);

CREATE INDEX IF NOT EXISTS river_periodic_job_next_run_at_idx
    ON __SCHEMA__river_periodic_job(next_run_at, id);

CREATE INDEX IF NOT EXISTS river_periodic_job_updated_at_idx
    ON __SCHEMA__river_periodic_job(updated_at, id);
`

// durableAdvBundle carries fixtures shared by the adversarial client-layer
// DurablePeriodicJobs tests.
type durableAdvBundle struct {
	dbPool *pgxpool.Pool
	driver *riverpgxv5.Driver
	exec   riverdriver.Executor
	schema string
}

// durableAdvNewClient builds a client over the given pool with its test signals
// initialized, ready to be started.
func durableAdvNewClient(t *testing.T, dbPool *pgxpool.Pool, config *Config) *Client[pgx.Tx] {
	t.Helper()

	client := newTestClient(t, dbPool, config)
	client.testSignals.Init(t)
	return client
}

// durableAdvNewDurableConfig returns a config based on newTestConfig with
// durable periodic jobs enabled and start staggering disabled. Callers adjust
// fields (threshold/spread/client ID/schedule) as their scenario demands.
func durableAdvNewDurableConfig(t *testing.T, schema string, periodicJobs []*PeriodicJob) *Config {
	t.Helper()

	config := newTestConfig(t, schema)
	AddWorker(config.Workers, &periodicJobWorker{})
	config.DurablePeriodicJobs.Enabled = true
	config.DurablePeriodicJobs.StartStaggerThreshold = -1
	config.PeriodicJobs = periodicJobs

	return config
}

// durableAdvNewBundle makes a brand-new schema with all migrations applied plus
// a dedicated pool wired to it.
func durableAdvNewBundle(ctx context.Context, t *testing.T) *durableAdvBundle {
	t.Helper()

	dbPool := durableAdvNewPool(ctx, t)
	driver := riverpgxv5.New(dbPool)

	return &durableAdvBundle{
		dbPool: dbPool,
		driver: driver,
		exec:   driver.GetExecutor(),
		schema: riverdbtest.TestSchema(ctx, t, driver, nil),
	}
}

// durableAdvNewPool clones the shared TEST_DATABASE_URL pool. Each client gets
// its own pool so concurrent followers/leaders never starve connections.
func durableAdvNewPool(ctx context.Context, t *testing.T) *pgxpool.Pool {
	t.Helper()

	return riversharedtest.DBPoolClone(ctx, t)
}

// durableAdvPeriodicJob defines a periodic job over periodicJobArgs, mirroring
// the factory used by the cluster test file.
func durableAdvPeriodicJob(id string, interval time.Duration, runOnStart bool) *PeriodicJob {
	return NewPeriodicJob(PeriodicInterval(interval), func() (JobArgs, *InsertOpts) {
		return periodicJobArgs{}, nil
	}, &PeriodicJobOpts{ID: id, RunOnStart: runOnStart})
}

// durableAdvCountRowsWithPeriodicMetadata counts river_job rows carrying the
// `"periodic": true` marker written by the periodic job enqueuer.
func durableAdvCountRowsWithPeriodicMetadata(ctx context.Context, t *testing.T, bundle *durableAdvBundle) int {
	t.Helper()

	var numRows int64
	err := bundle.dbPool.QueryRow(ctx,
		"SELECT count(*) FROM "+dbutil.SafeIdentifier(bundle.schema)+".river_job WHERE metadata @> '{\"periodic\":true}'::jsonb").
		Scan(&numRows)
	require.NoError(t, err)

	return int(numRows)
}

// durableAdvCreatePeriodicJobTable recreates river_periodic_job from the
// canonical migration DDL, expanding the schema placeholder.
func durableAdvCreatePeriodicJobTable(ctx context.Context, t *testing.T, bundle *durableAdvBundle) {
	t.Helper()

	prefixedDDL := strings.ReplaceAll(durableAdvPeriodicJobTableRestoreDDL,
		"__SCHEMA__", dbutil.SafeIdentifier(bundle.schema)+".")

	for statement := range strings.SplitSeq(prefixedDDL, ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}
		_, err := bundle.dbPool.Exec(ctx, statement)
		require.NoError(t, err)
	}
}

// durableAdvDropPeriodicJobTable drops the durable cursor table, simulating an
// operator error or partial migration state while every other table is healthy.
func durableAdvDropPeriodicJobTable(ctx context.Context, t *testing.T, bundle *durableAdvBundle) {
	t.Helper()

	_, err := bundle.dbPool.Exec(ctx,
		"DROP TABLE IF EXISTS "+dbutil.SafeIdentifier(bundle.schema)+".river_periodic_job")
	require.NoError(t, err)
}

// durableAdvGetDurableCursors reads every river_periodic_job row through the
// executor/pilot seam.
func durableAdvGetDurableCursors(ctx context.Context, t *testing.T, bundle *durableAdvBundle) []*rivertype.DurablePeriodicJob {
	t.Helper()

	cursors, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
	require.NoError(t, err)

	return cursors
}

// durableAdvGetPeriodicJobRows reads all enqueued periodic jobs sorted oldest
// ScheduledAt first.
func durableAdvGetPeriodicJobRows(ctx context.Context, t *testing.T, bundle *durableAdvBundle) []*rivertype.JobRow {
	t.Helper()

	jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
		Kind:   []string{periodicJobArgs{}.Kind()},
		Schema: bundle.schema,
	})
	require.NoError(t, err)

	slices.SortFunc(jobs, func(a, b *rivertype.JobRow) int {
		return a.ScheduledAt.Compare(b.ScheduledAt)
	})

	return jobs
}

// durableAdvSeedCursor plants a durable cursor at the given next run time, the
// way a previous scheduler generation would have left it.
func durableAdvSeedCursor(ctx context.Context, t *testing.T, bundle *durableAdvBundle, id string, nextRunAt time.Time) {
	t.Helper()

	_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
		Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: id, NextRunAt: nextRunAt, UpdatedAt: time.Now().UTC()}},
		Schema: bundle.schema,
	})
	require.NoError(t, err)
}

// durableAdvStartClient starts a client and arranges for it to be stopped at
// cleanup. Use for followers whose leadership status is under test.
func durableAdvStartClient(ctx context.Context, t *testing.T, client *Client[pgx.Tx]) {
	t.Helper()

	require.NoError(t, client.Start(ctx))
	durableAdvStopClientOnCleanup(ctx, t, client)
	riversharedtest.WaitOrTimeout(t, client.baseStartStop.Started())
}

// durableAdvStartClientAndAwaitLeadership starts a client and blocks until it's
// leader and its queue maintainer (and therefore periodic job enqueuer) is
// running. Returns the enqueuer for convenience. Elections are immediate but
// jittery, so leadership waits budget generously instead of relying on the
// tighter shared WaitTimeout default.
func durableAdvStartClientAndAwaitLeadership(ctx context.Context, t *testing.T, client *Client[pgx.Tx]) *maintenance.PeriodicJobEnqueuer {
	t.Helper()

	require.NoError(t, client.Start(ctx))
	durableAdvStopClientOnCleanup(ctx, t, client)
	riversharedtest.WaitOrTimeout(t, client.baseStartStop.Started())

	client.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()
	riversharedtest.WaitOrTimeout(t, client.queueMaintainer.Started())

	return maintenance.GetService[*maintenance.PeriodicJobEnqueuer](client.queueMaintainer)
}

// durableAdvStopClient performs an explicit mid-test graceful stop, releasing
// leadership promptly so the next scheduler generation can win election.
func durableAdvStopClient(ctx context.Context, t *testing.T, client *Client[pgx.Tx]) {
	t.Helper()

	stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	require.NoError(t, client.Stop(stopCtx))
}

func durableAdvStopClientOnCleanup(ctx context.Context, t *testing.T, client *Client[pgx.Tx]) {
	t.Helper()

	t.Cleanup(func() {
		durableAdvStopClient(ctx, t, client)
	})
}

// durableAdvWaitForSignal waits up to timeout on a test signal channel, failing
// the test if nothing arrives. Used where behavior like elections needs a wider
// window than the shared WaitTimeout provides on busy machines.
func durableAdvWaitForSignal[T any](t *testing.T, signalC <-chan T, timeout time.Duration) T {
	t.Helper()

	select {
	case value := <-signalC:
		return value
	case <-time.After(timeout):
		require.FailNowf(t, "timed out waiting for test signal", "waited %s", timeout)
	}
	return *new(T) // unreachable
}

// TestDurablePeriodicJobsAdvFollowerEmitsNoPeriodicTrafficWhileLeaderSchedules
// gathers black-box evidence that with DurablePeriodicJobs enabled a
// non-leader client emits no periodic traffic while the leader schedules: no
// pilot writes, no inserts, no HookPeriodicJobsStart invocation on the
// follower, and exactly one row in river_leader naming the leader.
//
// TEST_STATUS: GREEN. Pins the promise repeated across PeriodicJobBundle docs:
// adding/removing/scheduling periodic jobs "has no effect unless this client is
// elected leader".
func TestDurablePeriodicJobsAdvFollowerEmitsNoPeriodicTrafficWhileLeaderSchedules(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const advFollowerSilenceJobID = "adv-follower-silence"

	type testBundle struct {
		*durableAdvBundle

		followerClient    *Client[pgx.Tx]
		followerHookCalls atomic.Int32
		leaderClient      *Client[pgx.Tx]
		leaderID          string
		totalHookCalls    atomic.Int32
	}

	setup := func(ctx context.Context, t *testing.T) *testBundle {
		t.Helper()

		durableBundle := durableAdvNewBundle(ctx, t)

		newClientWithHooks := func(id string, hookCounter *atomic.Int32) *Client[pgx.Tx] {
			config := durableAdvNewDurableConfig(t, durableBundle.schema,
				[]*PeriodicJob{durableAdvPeriodicJob(advFollowerSilenceJobID, 24*time.Hour, true)})
			config.ID = id
			config.Hooks = []rivertype.Hook{
				HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
					hookCounter.Add(1)
					return nil
				}),
			}
			return durableAdvNewClient(t, durableAdvNewPool(ctx, t), config)
		}

		bundle := &testBundle{
			durableAdvBundle: durableBundle,
			leaderID:         "adv-follower-silence-a",
		}
		bundle.leaderClient = newClientWithHooks(bundle.leaderID, &bundle.totalHookCalls)
		bundle.followerClient = newClientWithHooks("adv-follower-silence-b", &bundle.followerHookCalls)

		return bundle
	}

	t.Run("FollowerStaysSilentWhileLeaderSchedules", func(t *testing.T) {
		t.Parallel()

		bundle := setup(ctx, t)

		// A goes first and gets firmly elected with proof of scheduling.
		enqueuerA := durableAdvStartClientAndAwaitLeadership(ctx, t, bundle.leaderClient)
		durableAdvWaitForSignal(t, enqueuerA.TestSignals.InsertedJobs.WaitC(), 30*time.Second)

		// Only then introduce B.
		durableAdvStartClient(ctx, t, bundle.followerClient)
		enqueuerB := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](bundle.followerClient.queueMaintainer)

		// Exactly one hook invocation overall: the leader's term only.
		require.Eventually(t, func() bool { return bundle.totalHookCalls.Load() >= 1 }, 10*time.Second, 20*time.Millisecond)
		time.Sleep(500 * time.Millisecond) // settle window; any follower call would have landed by now
		require.Equal(t, int32(1), bundle.totalHookCalls.Load(),
			"HookPeriodicJobsStart must fire once, and only within the leader's term")

		// Single leader, and it's A.
		leader, err := bundle.exec.LeaderGetElectedLeader(ctx, &riverdriver.LeaderGetElectedLeaderParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, bundle.leaderID, leader.LeaderID)

		var numLeaders int
		err = bundle.dbPool.QueryRow(ctx,
			"SELECT count(*) FROM "+dbutil.SafeIdentifier(bundle.schema)+".river_leader").Scan(&numLeaders)
		require.NoError(t, err)
		require.Equal(t, 1, numLeaders)

		// The follower's enqueuer emitted nothing at all.
		enqueuerB.TestSignals.PeriodicJobUpserted.RequireEmpty()
		enqueuerB.TestSignals.InsertedJobs.RequireEmpty()
		riversharedtest.RequireNoSignalWithin(t, enqueuerB.TestSignals.InsertedJobs.WaitC(), 2*time.Second)
		riversharedtest.RequireNoSignalWithin(t, enqueuerB.TestSignals.PeriodicJobUpserted.WaitC(), 2*time.Second)
		require.Equal(t, int32(0), bundle.followerHookCalls.Load())

		// Leader output remains undisturbed by the follower's presence.
		require.Len(t, durableAdvGetPeriodicJobRows(ctx, t, bundle.durableAdvBundle), 1)
	})
}

// TestDurablePeriodicJobsAdvGetAllFailureResignsThenRecoversAfterTableRestore
// walks the whole failure chain against a real client: with every other table
// healthy but river_periodic_job missing, starting the client surfaces the
// missing relation three times, exhausts start retries, requests leader
// resignation, leaves zero periodic rows behind, stays started, then fully
// self-heals once the table is restored and a subsequent election succeeds.
//
// TEST_STATUS: GREEN.
func TestDurablePeriodicJobsAdvGetAllFailureResignsThenRecoversAfterTableRestore(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		*durableAdvBundle

		client *Client[pgx.Tx]
	}

	setup := func(ctx context.Context, t *testing.T) *testBundle {
		t.Helper()

		bundle := durableAdvNewBundle(ctx, t)

		config := durableAdvNewDurableConfig(t, bundle.schema,
			[]*PeriodicJob{durableAdvPeriodicJob("adv-table-restore", time.Hour, false)})
		config.ID = "adv-table-restore-client"

		return &testBundle{
			durableAdvBundle: bundle,
			client:           durableAdvNewClient(t, durableAdvNewPool(ctx, t), config),
		}
	}

	t.Run("RecoversOnceTableRestored", func(t *testing.T) {
		t.Parallel()

		bundle := setup(ctx, t)

		// Schema is otherwise ready; remove only the cursor table.
		durableAdvDropPeriodicJobTable(ctx, t, bundle.durableAdvBundle)

		durableAdvStartClient(ctx, t, bundle.client)
		durableAdvWaitForSignal(t, bundle.client.queueMaintainerLeader.TestSignals.ElectedLeader.WaitC(), 30*time.Second)

		enqueuer := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](bundle.client.queueMaintainer)

		// Each of the three start attempts must surface the missing relation.
		for range 3 {
			startErr := durableAdvWaitForSignal(t, bundle.client.queueMaintainerLeader.TestSignals.StartError.WaitC(), 30*time.Second)
			require.ErrorContains(t, startErr, "river_periodic_job")
		}

		// Retries exhausted -> resignation requested.
		durableAdvWaitForSignal(t, bundle.client.queueMaintainerLeader.TestSignals.StartRetriesExhausted.WaitC(), 10*time.Second)

		require.Equal(t, 0, durableAdvCountRowsWithPeriodicMetadata(ctx, t, bundle.durableAdvBundle),
			"a failed periodic job enqueuer start must not leave periodic rows behind")

		select {
		case <-bundle.client.baseStartStop.Started():
		default:
			require.Fail(t, "client must remain started despite maintenance startup failure")
		}

		restoreMark := time.Now().UTC()

		// Heal the world; the resigned client campaigns again and its next
		// leadership term must come up healthy.
		durableAdvCreatePeriodicJobTable(ctx, t, bundle.durableAdvBundle)

		durableAdvWaitForSignal(t, enqueuer.TestSignals.PeriodicJobUpserted.WaitC(), 60*time.Second)

		// Durable evidence of self-heal: the cursor row materialized afresh
		// after the restore (it couldn't exist before; the table had been gone).
		require.Eventually(t, func() bool {
			cursors, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
			if err != nil || len(cursors) != 1 {
				return false
			}
			return cursors[0].UpdatedAt.After(restoreMark)
		}, 30*time.Second, 50*time.Millisecond)
	})
}

// TestDurablePeriodicJobsAdvMissedTicksSkippedOnRestart pins the client-level
// policy adopted by the skip-history semantics change: overdue durable cursors
// are rebased from now without replaying ticks missed while all schedulers
// were offline. This is documented contract (periodic_job.go "Missed runs are
// not inserted retroactively"), asserted unconditionally — a regression here is
// an implementation bug, not a disputed red.
func TestDurablePeriodicJobsAdvMissedTicksSkippedOnRestart(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const advSkipMissedJobID = "adv-skip-missed"

	type testBundle struct {
		*durableAdvBundle

		client       *Client[pgx.Tx]
		seededCursor time.Time
	}

	setup := func(ctx context.Context, t *testing.T) *testBundle {
		t.Helper()

		bundle := durableAdvNewBundle(ctx, t)

		seededCursor := time.Now().UTC().Truncate(time.Microsecond).Add(-3 * time.Hour)
		durableAdvSeedCursor(ctx, t, bundle, advSkipMissedJobID, seededCursor)

		config := durableAdvNewDurableConfig(t, bundle.schema,
			[]*PeriodicJob{durableAdvPeriodicJob(advSkipMissedJobID, time.Hour, false)})
		config.ID = "adv-skip-missed-client"

		return &testBundle{
			durableAdvBundle: bundle,
			client:           durableAdvNewClient(t, durableAdvNewPool(ctx, t), config),
			seededCursor:     seededCursor,
		}
	}

	bundle := setup(ctx, t)
	startedAt := time.Now().UTC()

	enqueuer := durableAdvStartClientAndAwaitLeadership(ctx, t, bundle.client)
	durableAdvWaitForSignal(t, enqueuer.TestSignals.PeriodicJobUpserted.WaitC(), 30*time.Second)
	riversharedtest.RequireNoSignalWithin(t, enqueuer.TestSignals.InsertedJobs.WaitC(), 250*time.Millisecond)
	durableAdvStopClient(ctx, t, bundle.client)

	jobs := durableAdvGetPeriodicJobRows(ctx, t, bundle.durableAdvBundle)
	require.Empty(t, jobs)

	cursors := durableAdvGetDurableCursors(ctx, t, bundle.durableAdvBundle)
	require.Len(t, cursors, 1)
	require.Greater(t, cursors[0].NextRunAt, bundle.seededCursor)
	require.WithinDuration(t, startedAt.Add(time.Hour), cursors[0].NextRunAt, time.Second)
}

// TestDurablePeriodicJobsAdvRunOnStartAcrossRestartsOfSameClient checks the
// RunOnStart contract across scheduler generations sharing one schema: each new
// client generation that wins leadership inserts exactly one RunOnStart job
// (doc promise, periodic_job.go:42-51: RunOnStart inserts "an initial job as a
// new scheduler is started"), and flipping the definition to RunOnStart=false
// stops further insertions while earlier rows persist.
//
// TEST_STATUS: GREEN.
func TestDurablePeriodicJobsAdvRunOnStartAcrossRestartsOfSameClient(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const advRunOnStartJobID = "adv-run-on-start"

	type restartGeneration struct {
		client   *Client[pgx.Tx]
		enqueuer *maintenance.PeriodicJobEnqueuer
	}

	type testBundle struct {
		*durableAdvBundle
	}

	setup := func(ctx context.Context, t *testing.T) *testBundle {
		t.Helper()

		return &testBundle{durableAdvBundle: durableAdvNewBundle(ctx, t)}
	}

	startGeneration := func(ctx context.Context, t *testing.T, b *testBundle, runOnStart bool) *restartGeneration {
		t.Helper()

		config := durableAdvNewDurableConfig(t, b.schema,
			[]*PeriodicJob{durableAdvPeriodicJob(advRunOnStartJobID, 24*time.Hour, runOnStart)})
		config.ID = "adv-run-on-start-" + time.Now().UTC().Format("150405.000000000")

		client := durableAdvNewClient(t, durableAdvNewPool(ctx, t), config)

		return &restartGeneration{
			client:   client,
			enqueuer: durableAdvStartClientAndAwaitLeadership(ctx, t, client),
		}
	}

	stopGeneration := func(t *testing.T, generation *restartGeneration) {
		t.Helper()

		durableAdvStopClient(ctx, t, generation.client)
	}

	t.Run("EachSchedulerGenerationWithRunOnStartInsertsOnce", func(t *testing.T) {
		t.Parallel()

		bundle := setup(ctx, t)

		generation1 := startGeneration(ctx, t, bundle, true)
		durableAdvWaitForSignal(t, generation1.enqueuer.TestSignals.InsertedJobs.WaitC(), 30*time.Second)
		require.Len(t, durableAdvGetPeriodicJobRows(ctx, t, bundle.durableAdvBundle), 1)

		// Restarting on the same schema inserts once more, per scheduler
		// generation.
		stopGeneration(t, generation1)
		generation2 := startGeneration(ctx, t, bundle, true)
		durableAdvWaitForSignal(t, generation2.enqueuer.TestSignals.InsertedJobs.WaitC(), 30*time.Second)

		require.Len(t, durableAdvGetPeriodicJobRows(ctx, t, bundle.durableAdvBundle), 2)
	})

	t.Run("RestartWithRunOnStartDisabledInsertsNothingMore", func(t *testing.T) {
		t.Parallel()

		bundle := setup(ctx, t)

		generation1 := startGeneration(ctx, t, bundle, true)
		durableAdvWaitForSignal(t, generation1.enqueuer.TestSignals.InsertedJobs.WaitC(), 30*time.Second)
		stopGeneration(t, generation1)

		generation2 := startGeneration(ctx, t, bundle, true)
		durableAdvWaitForSignal(t, generation2.enqueuer.TestSignals.InsertedJobs.WaitC(), 30*time.Second)
		stopGeneration(t, generation2)
		require.Len(t, durableAdvGetPeriodicJobRows(ctx, t, bundle.durableAdvBundle), 2)

		// Third round flips RunOnStart off: scheduling resumes (proven by the
		// pilot upsert pass) but nothing more is inserted and prior rows
		// survive.
		generation3 := startGeneration(ctx, t, bundle, false)
		durableAdvWaitForSignal(t, generation3.enqueuer.TestSignals.PeriodicJobUpserted.WaitC(), 30*time.Second)

		riversharedtest.RequireNoSignalWithin(t, generation3.enqueuer.TestSignals.InsertedJobs.WaitC(), 2*time.Second)
		require.Len(t, durableAdvGetPeriodicJobRows(ctx, t, bundle.durableAdvBundle), 2)
	})
}

// TestDurablePeriodicJobsAdvStaggerConfigDoesNotReplayMissedTicks verifies that
// the retained stagger configuration does not change the skip-missed policy.
func TestDurablePeriodicJobsAdvStaggerConfigDoesNotReplayMissedTicks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const advStaggerJobID = "adv-stagger"

	const staggerSpread = 10 * time.Millisecond

	setup := func(ctx context.Context, t *testing.T) (*durableAdvBundle, *Client[pgx.Tx], time.Time) {
		t.Helper()

		bundle := durableAdvNewBundle(ctx, t)

		seededCursor := time.Now().UTC().Truncate(time.Microsecond).Add(-3 * time.Hour)
		durableAdvSeedCursor(ctx, t, bundle, advStaggerJobID, seededCursor)

		config := durableAdvNewDurableConfig(t, bundle.schema,
			[]*PeriodicJob{durableAdvPeriodicJob(advStaggerJobID, time.Hour, false)})
		config.DurablePeriodicJobs.StartStaggerThreshold = 1
		config.DurablePeriodicJobs.StartStaggerSpread = staggerSpread
		config.ID = "adv-stagger-client"

		return bundle, durableAdvNewClient(t, durableAdvNewPool(ctx, t), config), seededCursor
	}

	t.Run("RebasesOverdueCursor", func(t *testing.T) {
		t.Parallel()

		bundle, client, seededCursor := setup(ctx, t)
		startedAt := time.Now().UTC()

		enqueuer := durableAdvStartClientAndAwaitLeadership(ctx, t, client)
		durableAdvWaitForSignal(t, enqueuer.TestSignals.PeriodicJobUpserted.WaitC(), 30*time.Second)
		riversharedtest.RequireNoSignalWithin(t, enqueuer.TestSignals.InsertedJobs.WaitC(), 250*time.Millisecond)
		durableAdvStopClient(ctx, t, client)

		jobs := durableAdvGetPeriodicJobRows(ctx, t, bundle)
		require.Empty(t, jobs)

		cursors := durableAdvGetDurableCursors(ctx, t, bundle)
		require.Len(t, cursors, 1)
		require.Greater(t, cursors[0].NextRunAt, seededCursor)
		require.WithinDuration(t, startedAt.Add(time.Hour), cursors[0].NextRunAt, time.Second)
	})
}
