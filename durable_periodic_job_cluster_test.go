package river

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/riverqueue/river/internal/maintenance"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/dbutil"
	"github.com/riverqueue/river/rivertype"
)

const (
	durablePeriodicJobClusterCrashHelperEnv   = "RIVER_TEST_DURABLE_PERIODIC_JOBS_CRASH_HELPER"
	durablePeriodicJobClusterCrashReadyMarker = "RIVER_DURABLE_PERIODIC_JOB_TX_READY"
	durablePeriodicJobClusterEnv              = "RIVER_TEST_DURABLE_PERIODIC_JOBS_CLUSTER"
)

type durablePeriodicJobClusterCrashMiddleware struct {
	MiddlewareDefaults
}

func (m *durablePeriodicJobClusterCrashMiddleware) InsertMany(
	ctx context.Context,
	manyParams []*rivertype.JobInsertParams,
	doInner func(context.Context) ([]*rivertype.JobInsertResult, error),
) ([]*rivertype.JobInsertResult, error) {
	results, err := doInner(ctx)
	if err != nil {
		return results, err
	}

	for _, params := range manyParams {
		if gjson.GetBytes(params.Metadata, rivercommon.MetadataKeyPeriodicJobID).String() != "crash-due" {
			continue
		}

		fmt.Fprintln(os.Stdout, durablePeriodicJobClusterCrashReadyMarker)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-make(chan struct{}):
		}
	}

	return results, nil
}

func TestDurablePeriodicJobsCluster(t *testing.T) { //nolint:tparallel // Scenarios intentionally share a bounded cluster test budget.
	t.Parallel()

	if os.Getenv(durablePeriodicJobClusterEnv) != "1" {
		t.Skip("set " + durablePeriodicJobClusterEnv + "=1 to run local PostgreSQL cluster tests")
	}

	databaseURL := os.Getenv("TEST_DATABASE_URL")
	require.NotEmpty(t, databaseURL, "TEST_DATABASE_URL must be set explicitly for durable periodic job cluster tests")

	// The cluster budget covers the four regression scenarios plus the
	// LiveNonLeaders/SplitBrain additions below, including their Disputed
	// sibling variants when the strict suite is enabled.
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	t.Cleanup(cancel)

	coordinatorPool, err := pgxpool.New(ctx, databaseURL)
	require.NoError(t, err)
	t.Cleanup(coordinatorPool.Close)
	coordinatorDriver := riverpgxv5.New(coordinatorPool)

	type clusterBundle struct {
		exec   riverdriver.Executor
		schema string
	}

	type clientOpts struct {
		durableOpts func(*DurablePeriodicJobsConfig)
		hook        rivertype.Hook
		id          string
		middleware  rivertype.JobInsertMiddleware
		periodicJob *PeriodicJob
		pollOnly    bool
	}

	setup := func(t *testing.T) *clusterBundle {
		t.Helper()

		schema := riverdbtest.TestSchema(ctx, t, coordinatorDriver, &riverdbtest.TestSchemaOpts{DisableReuse: true})
		return &clusterBundle{exec: coordinatorDriver.GetExecutor(), schema: schema}
	}

	newPool := func(t *testing.T) *pgxpool.Pool {
		t.Helper()

		poolConfig, err := pgxpool.ParseConfig(databaseURL)
		require.NoError(t, err)
		poolConfig.MaxConns = 6
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}

	newClient := func(t *testing.T, bundle *clusterBundle, opts *clientOpts) *Client[pgx.Tx] {
		t.Helper()

		config := newTestConfig(t, bundle.schema)
		config.ID = opts.id
		config.DurablePeriodicJobs.Enabled = true
		config.DurablePeriodicJobs.StartStaggerThreshold = -1
		if opts.durableOpts != nil {
			opts.durableOpts(&config.DurablePeriodicJobs)
		}
		config.PeriodicJobs = []*PeriodicJob{opts.periodicJob}
		config.PollOnly = opts.pollOnly
		config.Queues = map[string]QueueConfig{QueueDefault: {MaxWorkers: 1}}
		AddWorker(config.Workers, &periodicJobWorker{})
		if opts.hook != nil {
			config.Hooks = []rivertype.Hook{opts.hook}
		}
		if opts.middleware != nil {
			config.JobInsertMiddleware = []rivertype.JobInsertMiddleware{opts.middleware}
		}

		client := newTestClient(t, newPool(t), config)
		client.testSignals.Init(t)
		return client
	}

	periodicJob := func(id string, interval time.Duration, runOnStart bool) *PeriodicJob {
		return NewPeriodicJob(PeriodicInterval(interval), func() (JobArgs, *InsertOpts) {
			return periodicJobArgs{}, nil
		}, &PeriodicJobOpts{ID: id, RunOnStart: runOnStart})
	}

	startClient := func(t *testing.T, client *Client[pgx.Tx]) {
		t.Helper()

		require.NoError(t, client.Start(ctx))
		t.Cleanup(func() {
			stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer stopCancel()
			require.NoError(t, client.Stop(stopCtx))
		})
		riversharedtest.WaitOrTimeout(t, client.baseStartStop.Started())
	}

	stopClient := func(t *testing.T, client *Client[pgx.Tx]) {
		t.Helper()

		stopCtx, stopCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer stopCancel()
		require.NoError(t, client.Stop(stopCtx))
	}

	getJobs := func(t *testing.T, bundle *clusterBundle) []*rivertype.JobRow {
		t.Helper()

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{periodicJobArgs{}.Kind()},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		return jobs
	}

	getPeriodicJobs := func(t *testing.T, bundle *clusterBundle) []*rivertype.DurablePeriodicJob {
		t.Helper()

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		return periodicJobs
	}

	seedCursor := func(t *testing.T, bundle *clusterBundle, id string, nextRunAt time.Time) {
		t.Helper()

		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: id, NextRunAt: nextRunAt, UpdatedAt: time.Now().UTC()}},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
	}

	requireSingleLeader := func(t *testing.T, bundle *clusterBundle, clientIDs ...string) *riverdriver.Leader {
		t.Helper()

		leader, err := bundle.exec.LeaderGetElectedLeader(ctx, &riverdriver.LeaderGetElectedLeaderParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Contains(t, clientIDs, leader.LeaderID)

		var leaderCount int
		err = bundle.exec.QueryRow(ctx, "SELECT count(*) FROM "+dbutil.SafeIdentifier(bundle.schema)+".river_leader").Scan(&leaderCount)
		require.NoError(t, err)
		require.Equal(t, 1, leaderCount)
		return leader
	}

	waitForSignal := func(t *testing.T, signal <-chan struct{}, timeout time.Duration) {
		t.Helper()

		select {
		case <-signal:
		case <-time.After(timeout):
			t.Fatalf("timed out after %s waiting for signal", timeout)
		}
	}

	countPeriodicJobsByID := func(t *testing.T, bundle *clusterBundle, id string) int {
		t.Helper()

		var count int
		err := bundle.exec.QueryRow(ctx, "SELECT count(*) FROM "+dbutil.SafeIdentifier(bundle.schema)+".river_periodic_job WHERE id = $1", id).Scan(&count)
		require.NoError(t, err)
		return count
	}

	// waitPeriodicJobRowLockWaiter polls pg_stat_activity until the session
	// tagged with applicationName is blocked on a row lock, mirroring the
	// conformance-suite lock-interleaving discipline
	// (riverdriver/riverdrivertest/periodic_job.go).
	waitPeriodicJobRowLockWaiter := func(t *testing.T, applicationName string) {
		t.Helper()

		require.Eventually(t, func() bool {
			var blockedSessions int
			err := coordinatorPool.QueryRow(ctx, `
SELECT count(*)
FROM pg_stat_activity
WHERE application_name = $1
    AND wait_event_type = 'Lock'`, applicationName).Scan(&blockedSessions)
			return err == nil && blockedSessions == 1
		}, 5*time.Second, 10*time.Millisecond)
	}

	t.Run("CompetingClientsSingleLeader", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
		// Cluster scenarios intentionally run serially to bound PostgreSQL connections and leadership contention.
		bundle := setup(t)
		oldNextRunAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
		seedCursor(t, bundle, "competing", oldNextRunAt)

		var hookCount atomic.Int32
		clients := []*Client[pgx.Tx]{
			newClient(t, bundle, &clientOpts{id: "competing-a", hook: HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				hookCount.Add(1)
				return nil
			}), periodicJob: periodicJob("competing", 24*time.Hour, true)}),
			newClient(t, bundle, &clientOpts{id: "competing-b", hook: HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				hookCount.Add(1)
				return nil
			}), periodicJob: periodicJob("competing", 24*time.Hour, true)}),
			newClient(t, bundle, &clientOpts{id: "competing-c", hook: HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				hookCount.Add(1)
				return nil
			}), periodicJob: periodicJob("competing", 24*time.Hour, true)}),
		}

		startGate := make(chan struct{})
		startErrors := make(chan error, len(clients))
		for _, client := range clients {
			go func() {
				<-startGate
				startErrors <- client.Start(ctx)
			}()
		}
		close(startGate)
		for range clients {
			require.NoError(t, <-startErrors)
		}
		for _, client := range clients {
			t.Cleanup(func() { stopClient(t, client) })
		}

		require.Eventually(t, func() bool {
			jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{periodicJobArgs{}.Kind()}, Schema: bundle.schema})
			if err != nil || len(jobs) != 1 || hookCount.Load() != 1 {
				return false
			}
			periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
			return err == nil && len(periodicJobs) == 1 && periodicJobs[0].NextRunAt.After(oldNextRunAt)
		}, 10*time.Second, 20*time.Millisecond)

		requireSingleLeader(t, bundle, "competing-a", "competing-b", "competing-c")
		startedMaintainers := 0
		for _, client := range clients {
			select {
			case <-client.queueMaintainer.Started():
				startedMaintainers++
			default:
			}
		}
		require.Equal(t, 1, startedMaintainers)

		require.Never(t, func() bool {
			jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{periodicJobArgs{}.Kind()}, Schema: bundle.schema})
			return err != nil || len(jobs) != 1 || hookCount.Load() != 1
		}, 500*time.Millisecond, 20*time.Millisecond)
	})

	t.Run("CrashDuringDueTransaction", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
		// Cluster scenarios intentionally run serially to bound PostgreSQL connections and leadership contention.
		bundle := setup(t)
		oldNextRunAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
		seedCursor(t, bundle, "crash-due", oldNextRunAt)

		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDurablePeriodicJobsClusterCrashHelper$", "-test.timeout=90s") //nolint:gosec // The current test binary is the intentional helper executable.
		cmd.Env = append(os.Environ(),
			durablePeriodicJobClusterCrashHelperEnv+"=1",
			"RIVER_DURABLE_PERIODIC_JOB_CRASH_SCHEMA="+bundle.schema,
			"TEST_DATABASE_URL="+databaseURL,
		)
		stdout, err := cmd.StdoutPipe()
		require.NoError(t, err)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		require.NoError(t, cmd.Start())

		var (
			processOnce sync.Once
			waitErr     error
		)
		killAndWait := func() {
			processOnce.Do(func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
				}
				waitErr = cmd.Wait()
			})
		}
		t.Cleanup(killAndWait)

		ready := make(chan struct{}, 1)
		scannerDone := make(chan error, 1)
		go func() {
			scanner := bufio.NewScanner(stdout)
			for scanner.Scan() {
				if strings.Contains(scanner.Text(), durablePeriodicJobClusterCrashReadyMarker) {
					select {
					case ready <- struct{}{}:
					default:
					}
				}
			}
			scannerDone <- scanner.Err()
		}()

		select {
		case <-ready:
		case <-time.After(15 * time.Second):
			killAndWait()
			require.FailNowf(t, "crash helper did not reach transaction barrier", "stderr: %s; wait error: %v", stderr.String(), waitErr)
		}

		bHookCalled := atomic.Int32{}
		clientB := newClient(t, bundle, &clientOpts{
			hook: HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				bHookCalled.Add(1)
				return nil
			}),
			id:          "crash-b",
			periodicJob: periodicJob("crash-due", time.Hour, true),
			pollOnly:    true,
		})
		startClient(t, clientB)
		require.Equal(t, "crash-a", requireSingleLeader(t, bundle, "crash-a").LeaderID)
		require.Never(t, func() bool { return bHookCalled.Load() != 0 }, 250*time.Millisecond, 20*time.Millisecond)

		killAndWait()
		require.Error(t, waitErr)
		require.NoError(t, <-scannerDone)

		require.Eventually(t, func() bool {
			jobs, jobsErr := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{Kind: []string{periodicJobArgs{}.Kind()}, Schema: bundle.schema})
			periodicJobs, periodicJobsErr := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
			return jobsErr == nil && periodicJobsErr == nil && len(jobs) == 0 && len(periodicJobs) == 1 && periodicJobs[0].NextRunAt.Equal(oldNextRunAt)
		}, 5*time.Second, 20*time.Millisecond)

		// Use PostgreSQL's real clock so takeover proves that the actual lease
		// expires after the crashed connection disappears.
		//
		// The poll-only follower notices expiry only on its own ~5-6s election
		// cycle after the row lapses, which measured ~17-21s end to end here;
		// give it headroom so the scenario is not marginal under load.
		waitForSignal(t, clientB.queueMaintainerLeader.TestSignals.ElectedLeader.WaitC(), 45*time.Second)
		enqueuerB := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientB.queueMaintainer)
		waitForSignal(t, enqueuerB.TestSignals.InsertedJobs.WaitC(), 5*time.Second)

		jobs := getJobs(t, bundle)
		require.Len(t, jobs, 1)
		require.Greater(t, jobs[0].ScheduledAt, oldNextRunAt)
		periodicJobs := getPeriodicJobs(t, bundle)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, jobs[0].ScheduledAt.Add(time.Hour), periodicJobs[0].NextRunAt)
		require.Equal(t, int32(1), bHookCalled.Load())
	})

	t.Run("GracefulLeaderHandoff", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
		// Cluster scenarios intentionally run serially to bound PostgreSQL connections and leadership contention.
		bundle := setup(t)
		oldNextRunAt := time.Now().UTC().Truncate(time.Microsecond).Add(24 * time.Hour)
		expectedNextRunAt := oldNextRunAt
		seedCursor(t, bundle, "handoff", oldNextRunAt)

		clientA := newClient(t, bundle, &clientOpts{id: "handoff-a", periodicJob: periodicJob("handoff", 24*time.Hour, false)})
		startClient(t, clientA)
		clientA.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()
		enqueuerA := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientA.queueMaintainer)
		enqueuerA.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

		var bHookCursor testsignal.TestSignal[time.Time]
		bHookCursor.Init(t)
		clientB := newClient(t, bundle, &clientOpts{
			hook: HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				for _, job := range params.DurableJobs {
					if job.ID == "handoff" {
						bHookCursor.Signal(job.NextRunAt)
					}
				}
				return nil
			}),
			id:          "handoff-b",
			periodicJob: periodicJob("handoff", 24*time.Hour, false),
		})
		startClient(t, clientB)
		requireSingleLeader(t, bundle, "handoff-a")
		require.Never(t, func() bool {
			select {
			case <-bHookCursor.WaitC():
				return true
			default:
				return false
			}
		}, 250*time.Millisecond, 20*time.Millisecond)

		stopClient(t, clientA)
		clientB.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()
		require.Equal(t, expectedNextRunAt, bHookCursor.WaitOrTimeout())
		enqueuerB := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientB.queueMaintainer)
		enqueuerB.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

		require.Empty(t, getJobs(t, bundle))
		periodicJobs := getPeriodicJobs(t, bundle)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, expectedNextRunAt, periodicJobs[0].NextRunAt)
		require.Equal(t, "handoff-b", requireSingleLeader(t, bundle, "handoff-b").LeaderID)
	})

	t.Run("RunOnStartPerLeadershipTerm", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
		// Cluster scenarios intentionally run serially to bound PostgreSQL connections and leadership contention.
		bundle := setup(t)
		clientA := newClient(t, bundle, &clientOpts{id: "run-on-start-a", periodicJob: periodicJob("run-on-start", 24*time.Hour, true)})
		clientB := newClient(t, bundle, &clientOpts{id: "run-on-start-b", periodicJob: periodicJob("run-on-start", 24*time.Hour, true)})

		startClient(t, clientA)
		clientA.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()
		enqueuerA := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientA.queueMaintainer)
		enqueuerA.TestSignals.InsertedJobs.WaitOrTimeout()
		require.Len(t, getJobs(t, bundle), 1)

		startClient(t, clientB)
		requireSingleLeader(t, bundle, "run-on-start-a")
		require.Never(t, func() bool {
			jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
				Kind:   []string{periodicJobArgs{}.Kind()},
				Schema: bundle.schema,
			})
			return err != nil || len(jobs) != 1
		}, 250*time.Millisecond, 20*time.Millisecond)

		stopClient(t, clientA)
		clientB.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()
		enqueuerB := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientB.queueMaintainer)
		enqueuerB.TestSignals.InsertedJobs.WaitOrTimeout()

		require.Len(t, getJobs(t, bundle), 2)
		require.Equal(t, "run-on-start-b", requireSingleLeader(t, bundle, "run-on-start-b").LeaderID)
	})

	t.Run("LiveNonLeadersRegistrationReapedDespiteAliveClient", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
		// Cluster scenarios intentionally run serially to bound PostgreSQL connections and leadership contention.
		const (
			durableStaleThreshold    = 3 * time.Second
			observedPeriodicInterval = 24 * time.Hour
			reaperOwnerID            = "reap-own-b"
		)

		// Keep alive timing note: the enqueuer's ticker is hardcoded to one
		// 10-minute tick per leadership term with the first tick firing
		// immediately on election
		// (internal/maintenance/periodic_job_enqueuer.go:726), and followers
		// never write river_periodic_job. Waiting out real wall-clock staleness
		// inside a cluster test budget is therefore impossible, so the scenario
		// compresses time instead: every client drops StaleThreshold to 3s via
		// durableOpts, and the owner's row is seeded with a backdated
		// updated_at far beyond that horizon. Narratively that equals "the
		// owner's heartbeat eligibility lapsed as real time passed", while the
		// immediate first tick of a freshly (re)elected leader becomes the
		// deterministic observation point.
		durableOpts := func(config *DurablePeriodicJobsConfig) {
			config.StaleThreshold = durableStaleThreshold
		}

		runScenario := func(t *testing.T) ([]string, int) {
			t.Helper()

			bundle := setup(t)

			oldNextRunAt := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Hour)

			// Records what the owner sees when it finally gains leadership,
			// proving whether its registration survived the interim sweep.
			var (
				hookMu         sync.Mutex
				hookDurableIDs []string
			)
			hook := HookPeriodicJobsStartFunc(func(ctx context.Context, params *rivertype.HookPeriodicJobsStartParams) error {
				ids := make([]string, 0, len(params.DurableJobs))
				for _, durableJob := range params.DurableJobs {
					ids = append(ids, durableJob.ID)
				}

				hookMu.Lock()
				defer hookMu.Unlock()
				hookDurableIDs = append(hookDurableIDs, ids...)
				return nil
			})

			// 1) Leader A registers its own job and heartbeats it on election.
			clientA := newClient(t, bundle, &clientOpts{durableOpts: durableOpts, id: "reap-a", periodicJob: periodicJob("reap-own-a", observedPeriodicInterval, false)})
			startClient(t, clientA)
			clientA.queueMaintainerLeader.TestSignals.ElectedLeader.WaitOrTimeout()
			enqueuerA := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientA.queueMaintainer)
			enqueuerA.TestSignals.PeriodicJobKeepAliveAndReap.WaitOrTimeout() // burns A's immediate first tick
			requireSingleLeader(t, bundle, "reap-a")

			// 2) Client B joins as a follower. Its registration lives only in
			// its own memory: followers neither write nor heartbeat
			// river_periodic_job, and that is exactly the property under test.
			//
			// PollOnly matters below: without a notifier B reacts to nothing and
			// bids only on its own ~5-6s ElectInterval cycle, keeping the
			// interim term raceable for the replacement leader.
			clientB := newClient(t, bundle, &clientOpts{
				durableOpts: durableOpts,
				hook:        hook,
				id:          "reap-b",
				periodicJob: periodicJob(reaperOwnerID, observedPeriodicInterval, false),
				pollOnly:    true,
			})
			startClient(t, clientB)
			requireSingleLeader(t, bundle, "reap-a")

			// Replacement candidate A2 also joins while A still leads, so its
			// notifier LISTEN is armed and its failed bid parks it in the
			// resign-notification wake-up path (~0-50ms jitter) ahead of step 4.
			clientA2 := newClient(t, bundle, &clientOpts{durableOpts: durableOpts, id: "reap-a2", periodicJob: periodicJob("reap-own-a", observedPeriodicInterval, false)})
			startClient(t, clientA2)
			requireSingleLeader(t, bundle, "reap-a")

			// 3) Seed the owner's cursor row backdated well past the horizon.
			_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs: []*riverdriver.PeriodicJobUpsertParams{{
					ID:        reaperOwnerID,
					NextRunAt: oldNextRunAt,
					UpdatedAt: time.Now().UTC().Truncate(time.Microsecond).Add(-30 * time.Second),
				}},
				Schema: bundle.schema,
			})
			require.NoError(t, err)

			// 4) Deterministic fresh keep alive term: graceful Stop(A) resigns
			// and broadcasts, A2 wakes through the notifier while B sleeps until
			// its next poll cycle. A2's first keep alive tick on election
			// carries only IDs {reap-own-a}, so nothing protects B's row while
			// B itself runs, alive and registered.
			stopClient(t, clientA)
			waitForSignal(t, clientA2.queueMaintainerLeader.TestSignals.ElectedLeader.WaitC(), 10*time.Second)
			requireSingleLeader(t, bundle, "reap-a2")

			enqueuerA2 := maintenance.GetService[*maintenance.PeriodicJobEnqueuer](clientA2.queueMaintainer)
			waitForSignal(t, enqueuerA2.TestSignals.PeriodicJobKeepAliveAndReap.WaitC(), 10*time.Second)

			ownerCursorRows := countPeriodicJobsByID(t, bundle, reaperOwnerID)

			// 5) Downstream consequence: fully vacate leadership so B actually
			// wins a term, then observe what its leadership start was told.
			stopClient(t, clientA2)
			waitForSignal(t, clientB.queueMaintainerLeader.TestSignals.ElectedLeader.WaitC(), 45*time.Second)
			require.Eventually(t, func() bool {
				hookMu.Lock()
				defer hookMu.Unlock()

				return len(hookDurableIDs) > 0
			}, 10*time.Second, 20*time.Millisecond)

			hookMu.Lock()
			defer hookMu.Unlock()
			return slices.Clone(hookDurableIDs), ownerCursorRows
		}

		t.Run("CursorRecordDestroyedWhileOwnerFollower", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
			// TEST_STATUS: DISPUTED
			//
			// Pins today's behavior: a client whose process is fully alive and
			// holds a durable periodic job registration still loses its
			// river_periodic_job record to another leader's stale sweep, because
			// heartbeats come exclusively from the single elected leader and
			// carry only that leader's own registration set.
			//
			// Why suspicious: under an intuitive lease-as-heartbeat model, a row
			// owned by a live registered instance should survive keep alive.
			// Instead leadership churn silently destroys a healthy subscriber's
			// schedule anchor: when that instance later leads, its cursor has
			// vanished and next_run_at restarts from "now" rather than resuming
			// the persisted position, with no log line or metric surfacing the
			// reap.
			//
			// Implementation:
			// internal/maintenance/periodic_job_enqueuer.go:739-744 sends
			// ID=<the leader's own in-memory registrations> plus
			// StaleUpdatedAtHorizon=now-StaleThreshold;
			// rivershared/riverpilot/durable_periodic_job_pilot.go:19-21 forwards
			// verbatim; riverdriver/riverpgxv5/internal/dbsqlc/river_periodic_job.sql:21-25
			// deletes every stale row NOT in that set (mirrored copy under
			// riverdriver/riverdatabasesql/internal/dbsqlc/).
			//
			// Adjudication options:
			//  1. Accept leader-only heartbeats as intended and document that
			//     follower registrations confer no database protection; keep this
			//     pinning subtest and retire the strict sibling.
			//  2. Merge live registrations into keep alive (followers heartbeat
			//     their own rows, or the sweep excludes rows touched within the
			//     threshold by any live client); then delete this pinning
			//     subtest in favor of the strict sibling.
			//  3. Soft-reap into a per-client tombstone/grace window so survivors
			//     can reclaim their cursors before physical deletion.
			ownerHookDurableIDs, ownerCursorRows := runScenario(t)

			// Residual scheduling hazard: B could still win the interim term if
			// its independent poll timer lands inside the sub-second resignation
			// window, in which case it touches its own row. Prewarming the
			// notified replacement and keeping B poll-only makes that outcome
			// unlikely rather than impossible.
			require.Equal(t, 0, ownerCursorRows, "expected the seeded %q record to be reaped despite its live registered owner", reaperOwnerID)
			require.NotContains(t, ownerHookDurableIDs, reaperOwnerID, "expected the owner's leadership start to be missing its reaped record")
		})

		t.Run("CursorRecordMustSurviveWhileOwnerFollower", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
			riversharedtest.SkipUnlessDurablePeriodicJobsStrict(t)

			ownerHookDurableIDs, ownerCursorRows := runScenario(t)

			recordSurvived := ownerCursorRows > 0 && slices.Contains(ownerHookDurableIDs, reaperOwnerID)
			if !recordSurvived {
				riversharedtest.FailStrictf(t, 10,
					"a live follower's durable periodic job record was destroyed by another leader's stale sweep: rows remaining for %q: %d, durable jobs its leadership start received: %v",
					reaperOwnerID, ownerCursorRows, ownerHookDurableIDs)
			}
		})
	})

	t.Run("SplitBrainWritersCannotRegressCursorInDatabase", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
		// Cluster scenarios intentionally run serially to bound PostgreSQL connections and leadership contention.
		const splitBrainID = "split-brain"

		now := time.Now().UTC().Truncate(time.Microsecond)
		freshNextRunAt := now.Add(2 * time.Hour)
		staleNextRunAt := now.Add(30 * time.Minute)

		// True multi-leader split brain cannot be forced deterministically: the
		// architecture guarantees at most one leader row. What can be proven at
		// the database layer is that the cursor ratchet holds across independent
		// writers. This mirrors the lock-interleaved conformance shape
		// (riverdriver/riverdrivertest/periodic_job.go,
		// UpsertManyConcurrentStaleWriteKeepsCursorMonotonic): both writers state
		// their intent before either commits, so the outcome demonstrates the
		// SQL ratchet rather than accidental serialization by timing.
		runScenario := func(t *testing.T) time.Time {
			t.Helper()

			bundle := setup(t)

			_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: splitBrainID, NextRunAt: now.Add(time.Hour), UpdatedAt: now}},
				Schema: bundle.schema,
			})
			require.NoError(t, err)

			// Writer A installs the newer cursor uncommitted, holding the row
			// lock for the whole exchange.
			newerTx, err := bundle.exec.Begin(ctx)
			require.NoError(t, err)
			defer newerTx.Rollback(ctx)
			_, err = newerTx.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: splitBrainID, NextRunAt: freshNextRunAt, UpdatedAt: now.Add(time.Minute)}},
				Schema: bundle.schema,
			})
			require.NoError(t, err)

			// Writer B queues behind on a second connection, carrying an older
			// cursor value.
			staleTx, err := bundle.exec.Begin(ctx)
			require.NoError(t, err)
			defer staleTx.Rollback(ctx)
			applicationName := fmt.Sprintf("river-periodic-job-%d", time.Now().UnixNano())
			require.NoError(t, staleTx.Exec(ctx, "SELECT set_config('application_name', $1, true)", applicationName))

			upsertDone := make(chan error, 1)
			go func() {
				_, err := staleTx.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
					Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: splitBrainID, NextRunAt: staleNextRunAt, UpdatedAt: now.Add(2 * time.Minute)}},
					Schema: bundle.schema,
				})
				upsertDone <- err
			}()

			waitPeriodicJobRowLockWaiter(t, applicationName)

			require.NoError(t, newerTx.Commit(ctx))
			require.NoError(t, <-upsertDone)
			require.NoError(t, staleTx.Commit(ctx))

			periodicJobs := getPeriodicJobs(t, bundle)
			require.Len(t, periodicJobs, 1)
			return periodicJobs[0].NextRunAt
		}

		t.Run("StaleWriteDoesNotRegressCursor", func(t *testing.T) { //nolint:paralleltest // Cluster scenarios must run serially.
			finalNextRunAt := runScenario(t)

			require.Equal(t, freshNextRunAt, finalNextRunAt.Truncate(time.Microsecond),
				"expected the SQL ratchet to retain the concurrently committed newer cursor")
		})
	})
}

func TestDurablePeriodicJobsClusterCrashHelper(t *testing.T) {
	t.Parallel()

	if os.Getenv(durablePeriodicJobClusterCrashHelperEnv) != "1" {
		t.Skip("crash helper only runs as a subprocess")
	}

	ctx := context.Background()
	databaseURL := os.Getenv("TEST_DATABASE_URL")
	schema := os.Getenv("RIVER_DURABLE_PERIODIC_JOB_CRASH_SCHEMA")
	require.NotEmpty(t, databaseURL)
	require.NotEmpty(t, schema)

	poolConfig, err := pgxpool.ParseConfig(databaseURL)
	require.NoError(t, err)
	poolConfig.MaxConns = 6
	dbPool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(t, err)
	t.Cleanup(dbPool.Close)

	config := newTestConfig(t, schema)
	config.ID = "crash-a"
	config.DurablePeriodicJobs.Enabled = true
	config.DurablePeriodicJobs.StartStaggerThreshold = -1
	config.JobInsertMiddleware = []rivertype.JobInsertMiddleware{&durablePeriodicJobClusterCrashMiddleware{}}
	config.PeriodicJobs = []*PeriodicJob{
		NewPeriodicJob(PeriodicInterval(time.Hour), func() (JobArgs, *InsertOpts) {
			return periodicJobArgs{}, nil
		}, &PeriodicJobOpts{ID: "crash-due", RunOnStart: true}),
	}
	config.PollOnly = true
	config.Queues = map[string]QueueConfig{QueueDefault: {MaxWorkers: 1}}
	AddWorker(config.Workers, &periodicJobWorker{})

	client := newTestClient(t, dbPool, config)
	require.NoError(t, client.Start(ctx))

	select {}
}
