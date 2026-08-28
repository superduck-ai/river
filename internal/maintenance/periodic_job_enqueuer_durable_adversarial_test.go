package maintenance

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	osexec "os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/leadership"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivertype"
)

// G2/G1-variant. Regression guard for R4: a cursor resurrected from an
// enqueuer's in-memory durable cache cannot move the committed next_run_at
// backwards after another instance has already advanced it.
//
// Sequence under test:
//  1. an enqueuer starts with durable jobs enabled and caches cursor T_old;
//  2. a peer advances the committed row to T_new > T_old;
//  3. the enqueuer drops registrations via Clear(), then re-registers the ID.
//
// Clear deliberately retains s.durablePeriodicJobs when durable periodic jobs
// are enabled, so the re-added job attempts to restore T_old. The SQL upsert
// ratchets next_run_at and its RETURNING row updates both the registered job
// and durable cache to T_new.
func TestPeriodicJobEnqueuerDurableClearRetainsMonotonicCursor(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type resurrectionResult struct {
		attemptedNextRunAt     time.Time
		cachedAfterClear       bool
		committedByID          map[string]time.Time
		durableCachedNextRunAt time.Time
		inMemoryNextRunAt      time.Time
		newNextRunAt           time.Time
		oldNextRunAt           time.Time
	}

	setup := func(t *testing.T) (*PeriodicJobEnqueuer, riverdriver.Executor, string, *cursorRegressionPilot, time.Time) {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		oldNextRunAt := time.Now().UTC().Add(30 * time.Minute)
		pilot := &cursorRegressionPilot{
			getAllJobsFunc: func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
				return []*riverpilot.PeriodicJob{{ID: "cursor-cache", NextRunAt: oldNextRunAt, UpdatedAt: time.Now().UTC()}}, nil
			},
		}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      pilot,
			Schema:                     schema,
			StartStaggerThreshold:      -1,
			StaleThreshold:             24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		return svc, exec, schema, pilot, oldNextRunAt
	}

	driveResurrection := func(t *testing.T, newNextRunAt time.Time) resurrectionResult {
		t.Helper()

		svc, exec, schema, pilot, oldNextRunAt := setup(t)

		_, err := svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc("cursor_cache_job_kind"),
			ID:              "cursor-cache",
			ScheduleFunc:    adversarialIntervalSchedule(10 * time.Minute),
		})
		require.NoError(t, err)

		require.NoError(t, svc.Start(ctx))
		t.Cleanup(svc.Stop)

		svc.TestSignals.EnteredLoop.WaitOrTimeout()
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout() // initial scheduling wrote T_old

		// A peer instance advances the committed cursor out-of-band while this
		// process holds its stale cache.
		_, err = exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs: []*riverdriver.PeriodicJobUpsertParams{{
				ID:        "cursor-cache",
				NextRunAt: newNextRunAt,
				UpdatedAt: time.Now().UTC(),
			}},
			Schema: schema,
		})
		require.NoError(t, err)

		require.Equal(t, truncateMicro(newNextRunAt),
			truncateMicro(adversarialDurableCursorByIDs(ctx, t, exec, schema)["cursor-cache"]),
			"peer advance should be visible before re-registration")

		svc.Clear()

		// The retention under dispute: Clear keeps the durable cache populated
		// whenever durable periodic jobs are enabled.
		svc.mu.RLock()
		_, cachedAfterClear := svc.durablePeriodicJobs["cursor-cache"]
		svc.mu.RUnlock()
		require.True(t, cachedAfterClear, "current implementation retains the durable cursor cache across Clear")

		readdedHandle, err := svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc("cursor_cache_job_kind"),
			ID:              "cursor-cache",
			ScheduleFunc:    adversarialIntervalSchedule(10 * time.Minute),
		})
		require.NoError(t, err)

		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout() // re-registration batch

		var inMemoryNextRunAt, durableCachedNextRunAt time.Time
		require.Eventually(t, func() bool {
			svc.mu.RLock()
			defer svc.mu.RUnlock()

			inMemoryNextRunAt = svc.periodicJobs[readdedHandle].nextRunAt
			durableCachedNextRunAt = svc.durablePeriodicJobs["cursor-cache"].NextRunAt
			return truncateMicro(inMemoryNextRunAt).Equal(truncateMicro(newNextRunAt)) &&
				truncateMicro(durableCachedNextRunAt).Equal(truncateMicro(newNextRunAt))
		}, time.Second, 10*time.Millisecond, "database-returned cursor should synchronize both in-memory cursor copies")

		svc.Stop()

		pilotUpserts := pilot.snapshotUpserts()
		require.NotEmpty(t, pilotUpserts)

		lastBatch := pilotUpserts[len(pilotUpserts)-1]
		require.Len(t, lastBatch, 1)
		require.Equal(t, "cursor-cache", lastBatch[0].ID)

		return resurrectionResult{
			attemptedNextRunAt:     lastBatch[0].NextRunAt,
			cachedAfterClear:       cachedAfterClear,
			committedByID:          adversarialDurableCursorByIDs(ctx, t, exec, schema),
			durableCachedNextRunAt: durableCachedNextRunAt,
			inMemoryNextRunAt:      inMemoryNextRunAt,
			newNextRunAt:           newNextRunAt,
			oldNextRunAt:           oldNextRunAt,
		}
	}

	t.Run("StaleCachedCursorCannotRegressDatabaseOrMemory", func(t *testing.T) {
		t.Parallel()

		result := driveResurrection(t, time.Now().UTC().Add(90*time.Minute))

		require.True(t, result.cachedAfterClear)
		require.Equal(t, truncateMicro(result.oldNextRunAt), truncateMicro(result.attemptedNextRunAt),
			"re-registration should exercise a genuinely stale write candidate")
		require.Equal(t, truncateMicro(result.newNextRunAt), truncateMicro(result.committedByID["cursor-cache"]),
			"SQL ratchet should retain the peer's newer cursor")
		require.Equal(t, truncateMicro(result.newNextRunAt), truncateMicro(result.inMemoryNextRunAt),
			"registered job should use the database-returned cursor")
		require.Equal(t, truncateMicro(result.newNextRunAt), truncateMicro(result.durableCachedNextRunAt),
			"durable cache should use the database-returned cursor")
	})
}

// G10 safe face. A constructor mutating the registry from a goroutine while the
// run loop holds its RLock must not deadlock: the spawned RemoveByID +
// AddSafely pair waits for the reader to finish, the recalculate signal wakes
// the loop afterwards, and the replacement schedules normally.
func TestPeriodicJobEnqueuerDurableConstructorMutatesRegistryDuringFire(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const (
		idOriginal     = "mutate-fire-original"
		idAdded        = "mutate-fire-added"
		kindOriginal   = "mutate_fire_original_kind"
		kindAdded      = "mutate_fire_added_kind"
		mutantInterval = time.Hour // long intervals keep extra ticks out of the assertion window
	)

	type testBundle struct {
		exec             riverdriver.Executor
		insertRecorder   *periodicInsertRecorder
		mutationComplete chan struct{}
		schema           string
		svc              *PeriodicJobEnqueuer
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		bundle := &testBundle{
			exec:             exec,
			insertRecorder:   &periodicInsertRecorder{},
			mutationComplete: make(chan struct{}),
			schema:           schema,
		}

		var constructorFired atomic.Bool

		insertBase := makeAdversarialInsertFunc(schema)
		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert: func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
				result, err := insertBase(ctx, tx, insertParams)
				if err == nil {
					bundle.insertRecorder.record(
						sliceutil.Map(insertParams, func(params *rivertype.JobInsertParams) string { return params.Kind }))
				}
				return result, err
			},
			Pilot:                 NewPilotPeriodicJobMock(),
			Schema:                schema,
			StartStaggerThreshold: -1,
			StaleThreshold:        24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)
		bundle.svc = svc

		constructor := func() (*rivertype.JobInsertParams, error) {
			if constructorFired.CompareAndSwap(false, true) {
				go func() {
					require.True(t, svc.RemoveByID(idOriginal))

					_, err := svc.AddSafely(&PeriodicJob{
						ConstructorFunc: makeAdversarialConstructorFunc(kindAdded),
						ID:              idAdded,
						RunOnStart:      true,
						ScheduleFunc:    adversarialIntervalSchedule(mutantInterval),
					})
					require.NoError(t, err)

					close(bundle.mutationComplete)
				}()
			}
			return makeAdversarialConstructorFunc(kindOriginal)()
		}

		_, err = svc.AddSafely(&PeriodicJob{
			ConstructorFunc: constructor,
			ID:              idOriginal,
			RunOnStart:      true,
			ScheduleFunc:    adversarialIntervalSchedule(mutantInterval),
		})
		require.NoError(t, err)

		return bundle
	}

	t.Run("RegistryMutationDoesNotDeadlockLoop", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		require.NoError(t, bundle.svc.Start(ctx))
		t.Cleanup(bundle.svc.Stop)

		// First batch: the RunOnStart insert from the original job, produced
		// while the mutator goroutine sits blocked waiting for the loop's write
		// lock.
		bundle.svc.TestSignals.InsertedJobs.WaitOrTimeout()

		// Bounded window: had the mutation deadlocked against the loop, this
		// would time out rather than complete.
		select {
		case <-bundle.mutationComplete:
		case <-time.After(adversarialWaitOrTimeout()):
			require.Fail(t, "registry mutation from within constructor did not complete; suspected deadlock")
		}

		// The replacement job schedules and fires normally afterwards.
		bundle.svc.TestSignals.InsertedJobs.WaitOrTimeout()

		observations := bundle.insertRecorder.snapshot()
		require.NotEmpty(t, observations)
		require.Contains(t, observations[len(observations)-1].kinds, kindAdded)

		adversarialRequireJobCount(ctx, t, bundle.exec, bundle.schema, kindOriginal, 1)
		adversarialRequireJobCount(ctx, t, bundle.exec, bundle.schema, kindAdded, 1)
	})
}

// TEST_STATUS: KNOWN-LIMITATION[R5]
//
// Child process body for TestPeriodicJobEnqueuerDurableConstructorReentrantLockProbe.
// Skipped unless PERIODIC_JOB_ENQUEUER_REENTRANCY_HELPER=1.
//
// The registered job is due shortly after startup, so the run loop invokes its
// constructor from inside `s.mu.RLock()`.
// The constructor synchronously calls AddSafely, which takes `s.mu.Lock()` on
// that same lock. Go's sync.RWMutex has no reentrancy: Lock blocks forever
// because the owning RLock is wedged on this very call stack, so the first
// insert never lands. READY is printed once the service claims to be started;
// the process then sleeps until the parent's -test.timeout kills it.
func TestPeriodicJobEnqueuerDurableConstructorReentrantLockHelper(t *testing.T) {
	t.Parallel()

	if os.Getenv(adversarialReentrancyHelperEnv) != "1" {
		t.Skipf("helper process body; set %s=1 to activate", adversarialReentrancyHelperEnv)
	}

	ctx := context.Background()

	dbPool := riversharedtest.DBPool(ctx, t)
	driver := riverpgxv5.New(dbPool)
	schema := os.Getenv(adversarialReentrancySchemaEnv)

	pilotMock := NewPilotPeriodicJobMock()
	pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
		return []*riverpilot.PeriodicJob{{ID: adversarialReentrancyJobID, NextRunAt: time.Now().UTC().Add(250 * time.Millisecond)}}, nil
	}

	svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
		DurablePeriodicJobsEnabled: true,
		Insert:                     makeAdversarialInsertFunc(schema),
		Pilot:                      pilotMock,
		Schema:                     schema,
		StartStaggerThreshold:      -1,
		StaleThreshold:             24 * time.Hour,
	}, driver.GetExecutor())
	require.NoError(t, err)
	svc.Logger = riversharedtest.LoggerWarn(t)
	svc.StaggerStartupDisable(true)

	_, err = svc.AddSafely(&PeriodicJob{
		ConstructorFunc: func() (*rivertype.JobInsertParams, error) {
			// Reentrancy probe: acquiring the write lock while the due-tick
			// branch still owns the read lock wedges this goroutine forever.
			_, _ = svc.AddSafely(&PeriodicJob{
				ConstructorFunc: makeAdversarialConstructorFunc("reentrant_spawn_kind"),
				ID:              "reentrant-spawn",
				RunOnStart:      true,
				ScheduleFunc:    adversarialIntervalSchedule(50 * time.Millisecond),
			})
			return makeAdversarialConstructorFunc(adversarialReentrancyKind)()
		},
		ID:           adversarialReentrancyJobID,
		ScheduleFunc: adversarialIntervalSchedule(50 * time.Millisecond),
	})
	require.NoError(t, err)

	require.NoError(t, svc.Start(ctx))

	fmt.Println(adversarialReentrancyReadyLine)

	time.Sleep(2 * time.Minute) // killed by -test.timeout long before this elapses
}

// TEST_STATUS: KNOWN-LIMITATION[R5]
//
// Parent half of the reentrancy probe. Launches this test binary as a child
// running the helper above, waits for READY, and pins today's defect: during a
// bounded observation window the very first insert never appears, and the child
// dies with a non-zero exit code (-test.timeout panic) rather than making
// progress.
//
// There is deliberately no FailStrict wiring for this behavior: the failure
// mode is a hung process rather than a wrong-but-fast semantic, so R5 stays a
// documented known limitation at report level only.
func TestPeriodicJobEnqueuerDurableConstructorReentrantLockProbe(t *testing.T) {
	t.Parallel()

	if os.Getenv(adversarialReentrancyHelperEnv) != "" {
		t.Skip("refusing to recurse inside the helper process")
	}

	ctx := context.Background()

	dbPool := riversharedtest.DBPool(ctx, t)
	driver := riverpgxv5.New(dbPool)
	schema := riverdbtest.TestSchema(ctx, t, driver, nil)
	exec := driver.GetExecutor()

	exePath, err := os.Executable()
	require.NoError(t, err)

	cmd := osexec.CommandContext(ctx, exePath,
		"-test.run", "^"+adversarialReentrancyHelperName+"$",
		"-test.timeout", adversarialReentrancyChildTimeout,
	)
	cmd.Env = append(os.Environ(),
		adversarialReentrancyHelperEnv+"=1",
		adversarialReentrancySchemaEnv+"="+schema,
	)

	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())

	type processResult struct {
		err      error
		exitCode int
	}
	processDone := make(chan processResult, 1)
	go func() {
		err := cmd.Wait()
		exitCode := 0
		var exitErr *osexec.ExitError
		switch {
		case errors.As(err, &exitErr):
			exitCode = exitErr.ExitCode()
		case err != nil:
			exitCode = -1
		}
		processDone <- processResult{err: err, exitCode: exitCode}
	}()

	readyC := make(chan struct{})
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if strings.Contains(scanner.Text(), adversarialReentrancyReadyLine) {
				close(readyC)
				return
			}
		}
	}()

	select {
	case <-readyC:
	case res := <-processDone:
		require.Failf(t, "helper exited before signaling readiness", "exit code %d, error: %v", res.exitCode, res.err)
	case <-time.After(45 * time.Second):
		require.Fail(t, "helper never printed "+adversarialReentrancyReadyLine)
	}

	// Bounded negative window: with the deadlock present the first insert
	// marker (a committed row for the kind) never appears. Should rows appear,
	// the hazard has been fixed elsewhere and this pinning test needs updating
	// toward the healthy path.
	deadline := time.Now().Add(adversarialReentrancyObserveWindow)
	for time.Now().Before(deadline) {
		jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{adversarialReentrancyKind},
			Schema: schema,
		})
		require.NoError(t, err)
		if len(jobs) > 0 {
			require.Failf(t, "reentrancy hazard appears fixed",
				"found %d job row(s) for kind %s although the constructor re-acquires the lock synchronously; revisit the KNOWN-LIMITATION[R5] note",
				len(jobs), adversarialReentrancyKind)
		}
		time.Sleep(250 * time.Millisecond)
	}

	res := durableWaitWithin(t, processDone, adversarialReentrancyChildTimeoutDuration()+30*time.Second)
	require.Error(t, res.err, "wedged helper should have been terminated by its own -test.timeout")
	require.NotZero(t, res.exitCode, "wedged helper must exit non-zero")
}

// G7. Interaction between the 100 ms ready margin applied inside the due-tick
// branch (comment periodic_job_enqueuer.go:560-563, comparison at :568) and
// restored durable cursors sitting near "now".
//
// Subtest constants deviate from the ones originally suggested (+150ms cursor /
// 400ms negative window) because a lone +150ms cursor gets its very own timer
// scheduled at +150ms — by the time that timer fires `now` has caught up, the
// widened clock admits the cursor, and exclusion is unobservable. Exclusion is
// witnessed instead through an earlier cursor forcing a wake whose 100ms
// horizon falls demonstrably short of a farther cursor.
func TestPeriodicJobEnqueuerDurableDueTickMarginInteraction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type seededJob struct {
		id           string
		kind         string
		cursor       time.Time     // resolved by setupSeeded from cursorOffset
		cursorOffset time.Duration // offset from the harness "now", taken post-schema-setup
		interval     time.Duration
	}

	type marginBundle struct {
		exec           riverdriver.Executor
		insertRecorder *periodicInsertRecorder
		schema         string
		svc            *PeriodicJobEnqueuer
	}

	setupSeeded := func(t *testing.T, seeds []seededJob, frozen bool) *marginBundle {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		// Cursor offsets anchor to a clock reading taken only AFTER the slow
		// schema setup above, so enqueuer wakes land where the subtests' timing
		// assertions expect them. When frozen is set, the service clock is then
		// pinned at that reading so that ready-margin admission depends solely
		// on seed offsets — never on how late a heavily loaded scheduler
		// actually woke up (real timers still pace the loop).
		now := time.Now().UTC()
		for i := range seeds {
			seeds[i].cursor = now.Add(seeds[i].cursorOffset)
		}

		pilotMock := NewPilotPeriodicJobMock()
		pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return sliceutil.Map(seeds, func(seed seededJob) *riverpilot.PeriodicJob {
				return &riverpilot.PeriodicJob{ID: seed.id, NextRunAt: seed.cursor}
			}), nil
		}
		// Persist cursor writes for real so committed values are readable
		// through the executor afterwards.
		pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			return (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobUpsertMany(ctx, exec, params)
		}

		recorder := &periodicInsertRecorder{}
		insertBase := makeAdversarialInsertFunc(schema)
		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert: func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
				result, err := insertBase(ctx, tx, insertParams)
				if err == nil {
					recorder.record(
						sliceutil.Map(insertParams, func(params *rivertype.JobInsertParams) string { return params.Kind }))
				}
				return result, err
			},
			Pilot:                 pilotMock,
			Schema:                schema,
			StartStaggerThreshold: -1,
			StaleThreshold:        24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		if frozen {
			svc.Time.StubNow(now)
		}
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		for _, seed := range seeds {
			_, err := svc.AddSafely(&PeriodicJob{
				ConstructorFunc: makeAdversarialConstructorFunc(seed.kind),
				ID:              seed.id,
				ScheduleFunc:    adversarialIntervalSchedule(seed.interval),
			})
			require.NoError(t, err)
		}

		require.NoError(t, svc.Start(ctx))
		t.Cleanup(svc.Stop)

		return &marginBundle{
			exec:           exec,
			insertRecorder: recorder,
			schema:         schema,
			svc:            svc,
		}
	}

	runToBatches := func(t *testing.T, seeds []seededJob, expectedBatches int) *marginBundle {
		t.Helper()

		bundle := setupSeeded(t, seeds, true)
		for range expectedBatches {
			bundle.svc.TestSignals.InsertedJobs.WaitOrTimeout()
		}
		bundle.svc.Stop()

		return bundle
	}

	assertCursorAnchorsPreserved := func(t *testing.T, bundle *marginBundle, seeds []seededJob) {
		t.Helper()

		for _, seed := range seeds {
			jobs := adversarialJobsByKind(ctx, t, bundle.exec, bundle.schema, seed.kind)
			require.Len(t, jobs, 1, seed.id)
			require.Equal(t, truncateMicro(seed.cursor), truncateMicro(jobs[0].ScheduledAt),
				"%s must keep its own cursor as scheduled_at", seed.id)
		}
	}

	assertCursorsAdvancedIndividually := func(t *testing.T, bundle *marginBundle, seeds []seededJob) {
		t.Helper()

		cursorsByID := adversarialDurableCursorByIDs(ctx, t, bundle.exec, bundle.schema)
		for _, seed := range seeds {
			require.Equal(t, truncateMicro(seed.cursor.Add(seed.interval)), truncateMicro(cursorsByID[seed.id]),
				"committed cursor for %s", seed.id)
		}
	}

	t.Run("MarginExcludesJustBeyondHorizonCursor", func(t *testing.T) {
		t.Parallel()

		// This subtest keeps a live service clock (frozen=false): its final
		// phase requires the far-future cursor to eventually fire on its own
		// real timer, which a frozen clock would defer forever. The excluded
		// cursor sits at +1500ms — comfortably above the ~100ms worst-case
		// ready-margin horizon after the first wake, yet near enough that its
		// self-timed tick lands inside WaitOrTimeout's default budget.
		seeds := []seededJob{
			{id: "horizon-driver", kind: "horizon_driver_kind", cursorOffset: 25 * time.Millisecond, interval: 40 * time.Second},
			{id: "horizon-excluded", kind: "horizon_excluded_kind", cursorOffset: 1500 * time.Millisecond, interval: 40 * time.Second},
		}

		bundle := setupSeeded(t, seeds, false)

		bundle.svc.TestSignals.EnteredLoop.WaitOrTimeout()
		bundle.svc.TestSignals.InsertedJobs.WaitOrTimeout() // first wake, driven solely by the +25ms cursor

		firstBatch := bundle.insertRecorder.snapshot()[0]
		require.Contains(t, firstBatch.kinds, "horizon_driver_kind")
		require.NotContains(t, firstBatch.kinds, "horizon_excluded_kind",
			"a cursor beyond the ready-margin horizon must be excluded from the early tick")

		// Negative window: nothing else may fire while the excluded cursor sits
		// outside every reachable horizon (+1500ms cursor versus a worst-case
		// horizon of roughly +125ms after the first wake leaves ~1375ms slack,
		// comfortably above the 400ms window).
		riversharedtest.RequireNoSignalWithin(t, bundle.svc.TestSignals.InsertedJobs.WaitC(), 400*time.Millisecond)

		// The excluded cursor eventually runs on its own terms with its own
		// schedule anchor.
		bundle.svc.TestSignals.InsertedJobs.WaitOrTimeout()
		bundle.svc.Stop()

		secondBatch := bundle.insertRecorder.snapshot()[1]
		require.Contains(t, secondBatch.kinds, "horizon_excluded_kind")

		assertCursorAnchorsPreserved(t, bundle, seeds)
		assertCursorsAdvancedIndividually(t, bundle, seeds)
	})

	t.Run("RestoredCursorWithinMarginFiresEarly", func(t *testing.T) {
		t.Parallel()

		// TEST_STATUS: DISPUTED
		//
		// A +25ms cursor forces the wake; the +80ms cursor lies inside the
		// 100ms ready-margin horizon, so BOTH ride the same tick. With the
		// service clock frozen at the seed anchor (see setupSeeded), plain-now
		// inclusion (`!nextRunAt.After(now)`) could never admit either cursor,
		// so the +80ms job landing in this batch is premature firing by
		// construction — independent of how long ago the wake actually ran on
		// the wall clock. The comment at :560-563 documents the margin's intent
		// ("also ones ready in the very near future"), which keeps this a
		// pinning test — yet inserting work strictly ahead of its scheduled
		// time stays surprising, hence the strict sibling below.
		//
		// Implementation references:
		//   - periodic_job_enqueuer.go:563 — nowWithMargin := now.Add(100 * time.Millisecond)
		//   - periodic_job_enqueuer.go:568 — inclusion compares against the widened clock
		//
		// Adjudication options:
		//   (a) restrict inclusion to `!nextRunAt.After(now)`;
		//   (b) keep premature enqueueing but stamp ScheduledAt with the real
		//       enqueue instant;
		//   (c) leave as-is and document that scheduled_at may lag enqueue time.
		seeds := []seededJob{
			{id: "margin-early", kind: "margin_early_kind", cursorOffset: 25 * time.Millisecond, interval: 30 * time.Second},
			{id: "margin-late", kind: "margin_late_kind", cursorOffset: 80 * time.Millisecond, interval: 30 * time.Second},
		}

		bundle := runToBatches(t, seeds, 1)

		observations := bundle.insertRecorder.snapshot()
		require.Len(t, observations, 1, "both cursors should ride the same early tick")
		require.Contains(t, observations[0].kinds, "margin_early_kind")

		jobsLate := adversarialJobsByKind(ctx, t, bundle.exec, bundle.schema, "margin_late_kind")

		// Premature-firing evidence: with `now` frozen at the seed anchor, the
		// +80ms job's scheduled time had not yet arrived in service terms when
		// it was inserted; only the widened margin admitted it.
		require.Len(t, jobsLate, 1,
			"ready margin inserted a job whose scheduled time had not arrived (frozen now < scheduled_at)")

		assertCursorAnchorsPreserved(t, bundle, seeds)
		assertCursorsAdvancedIndividually(t, bundle, seeds)
	})

	t.Run("StrictMarginShouldNotFireEarlyJobs", func(t *testing.T) {
		t.Parallel()

		riversharedtest.SkipUnlessDurablePeriodicJobsStrict(t)

		seeds := []seededJob{
			{id: "strict-margin-early", kind: "strict_margin_early_kind", cursorOffset: 25 * time.Millisecond, interval: 30 * time.Second},
			{id: "strict-margin-late", kind: "strict_margin_late_kind", cursorOffset: 80 * time.Millisecond, interval: 30 * time.Second},
		}

		bundle := runToBatches(t, seeds, 1)

		observations := bundle.insertRecorder.snapshot()
		require.Len(t, observations, 1)
		require.Contains(t, observations[0].kinds, "strict_margin_early_kind")

		// With the service clock frozen at the seed anchor, the +80ms job's
		// scheduled time had not arrived in service terms at insertion time;
		// landing in this batch means the widened margin inserted work ahead
		// of its schedule.
		if slices.Contains(observations[0].kinds, "strict_margin_late_kind") {
			riversharedtest.FailStrictf(t, 6,
				"ready margin inserted a job whose scheduled time had not arrived (kinds: %v)",
				observations[0].kinds)
		}
	})

	t.Run("TwoNearbyCursorsBatchedInOneTick", func(t *testing.T) {
		t.Parallel()

		seeds := []seededJob{
			{id: "nearby-earlier", kind: "nearby_earlier_kind", cursorOffset: 25 * time.Millisecond, interval: 45 * time.Second},
			{id: "nearby-future", kind: "nearby_future_kind", cursorOffset: 40 * time.Millisecond, interval: 45 * time.Second},
		}

		bundle := runToBatches(t, seeds, 1)

		observations := bundle.insertRecorder.snapshot()
		require.Len(t, observations, 1, "one wake should cover both cursors through the margin window")
		require.Len(t, observations[0].kinds, 2)
		require.ElementsMatch(t, []string{"nearby_earlier_kind", "nearby_future_kind"}, observations[0].kinds)

		assertCursorAnchorsPreserved(t, bundle, seeds)
		assertCursorsAdvancedIndividually(t, bundle, seeds)
	})
}

// G3. A failing PeriodicJobGetAll during Start's synchronous section must abort
// startup entirely: the returned error surfaces verbatim, no run-loop or upsert
// signals fire, nothing is written into the process-local cursor cache, and the
// service ends fully stopped.
func TestPeriodicJobEnqueuerDurableGetAllFailureAbortsStart(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		exec      riverdriver.Executor
		pilotMock *PilotPeriodicJobMock
		schema    string
		svc       *PeriodicJobEnqueuer
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		bundle := &testBundle{
			exec:      exec,
			pilotMock: NewPilotPeriodicJobMock(),
			schema:    schema,
		}
		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, errors.New("get all failed")
		}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      bundle.pilotMock,
			Schema:                     schema,
			StartStaggerThreshold:      -1,
			StaleThreshold:             24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)
		bundle.svc = svc

		return bundle
	}

	t.Run("StartReturnsPilotError", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		_, err := bundle.svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc("get_all_abort_kind"),
			ID:              "get-all-abort",
			RunOnStart:      true, // would insert if start got anywhere near the run loop
			ScheduleFunc:    adversarialIntervalSchedule(50 * time.Millisecond),
		})
		require.NoError(t, err)

		require.EqualError(t, bundle.svc.Start(ctx), "get all failed")

		bundle.svc.TestSignals.EnteredLoop.RequireEmpty()
		bundle.svc.TestSignals.PeriodicJobUpserted.RequireEmpty()
		bundle.svc.TestSignals.InsertedJobs.RequireEmpty()

		bundle.svc.mu.RLock()
		require.Empty(t, bundle.svc.durablePeriodicJobs, "no durable cursor may enter the in-memory cache")
		bundle.svc.mu.RUnlock()

		// Startup failed synchronously, so the service must be fully stopped.
		riversharedtest.WaitOrTimeout(t, bundle.svc.Stopped())

		adversarialRequireJobCount(ctx, t, bundle.exec, bundle.schema, "get_all_abort_kind", 0)
	})
}

// G3 continuation at the leader level. When the enqueuer keeps failing to
// start, QueueMaintainerLeader retries queueMaintainerMaxStartAttempts times,
// emits StartError for every attempt, signals StartRetriesExhausted, and then
// invokes RequestResignFunc so leadership can move somewhere healthier.
func TestPeriodicJobEnqueuerDurableGetAllFailureResignsAfterRetries(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("RetriesThenRequestsResign", func(t *testing.T) {
		t.Parallel()

		var (
			dbPool    = riversharedtest.DBPool(ctx, t)
			driver    = riverpgxv5.New(dbPool)
			schema    = riverdbtest.TestSchema(ctx, t, driver, nil)
			archetype = riversharedtest.BaseServiceArchetype(t)
		)
		archetype.Logger = riversharedtest.LoggerWarn(t) // retry noise across three attempts is very loud

		pilotMock := NewPilotPeriodicJobMock()
		pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, errors.New("get all failed")
		}

		enqueuer, err := NewPeriodicJobEnqueuer(archetype, &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      pilotMock,
			Schema:                     schema,
			StartStaggerThreshold:      -1,
			StaleThreshold:             24 * time.Hour,
		}, driver.GetExecutor())
		require.NoError(t, err)
		enqueuer.StaggerStartupDisable(true)
		enqueuer.TestSignals.Init(t)

		elector := leadership.NewElector(archetype, driver.GetExecutor(), nil, &leadership.Config{
			ClientID: "adversarial_client",
			Schema:   schema,
		})
		require.NoError(t, elector.Start(ctx))
		t.Cleanup(elector.Stop)

		maintainer := NewQueueMaintainer(archetype, []startstop.Service{enqueuer})
		maintainer.StaggerStartupDisable(true)

		resignCalled := make(chan struct{})
		leader := NewQueueMaintainerLeader(archetype, &QueueMaintainerLeaderConfig{
			ClientID:        "adversarial_client",
			Elector:         elector,
			QueueMaintainer: maintainer,
			RequestResignFunc: func(ctx context.Context) error {
				close(resignCalled)
				return nil
			},
		})
		leader.TestSignals.Init(t)

		require.NoError(t, leader.Start(ctx))
		t.Cleanup(leader.Stop)

		// Election with the default 5s elect interval legitimately exceeds
		// testutil.WaitTimeout, hence the custom windows below.
		durableWaitWithin(t, leader.TestSignals.ElectedLeader.WaitC(), 15*time.Second)

		for range queueMaintainerMaxStartAttempts {
			startErr := durableWaitWithin(t, leader.TestSignals.StartError.WaitC(), 30*time.Second)
			require.EqualError(t, startErr, "get all failed")
		}

		durableWaitWithin(t, leader.TestSignals.StartRetriesExhausted.WaitC(), 30*time.Second)

		riversharedtest.WaitOrTimeout(t, resignCalled)
	})
}

// G4. Keep-alive/reap failure semantics on the background subservice. Each
// manual subservice start triggers exactly one immediate tick
// (timeutil.NewTickerWithInitialTick), so multiple deterministic ticks are
// produced by restarting the subservice rather than waiting ten minutes.
func TestPeriodicJobEnqueuerDurableKeepAliveFailureSemantics(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type keepAliveBundle struct {
		callCount atomic.Int32
		pilotMock *PilotPeriodicJobMock
		svc       *PeriodicJobEnqueuer
	}

	setup := func(t *testing.T) *keepAliveBundle {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		bundle := &keepAliveBundle{pilotMock: NewPilotPeriodicJobMock()}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      bundle.pilotMock,
			Schema:                     schema,
			StaleThreshold:             24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.Time.StubNow(time.Now().UTC())
		svc.TestSignals.Init(t)
		bundle.svc = svc

		return bundle
	}

	startKeepAliveRound := func(t *testing.T, bundle *keepAliveBundle) startstop.Service {
		t.Helper()

		service := startstop.StartStopFunc(bundle.svc.periodicJobKeepAliveAndReapPeriodically)
		require.NoError(t, service.Start(ctx))
		t.Cleanup(service.Stop)

		// Wait until the goroutine has actually entered its run loop before
		// awaiting the tick, so a fast Stop can never cancel it first.
		riversharedtest.WaitOrTimeout(t, startstop.WaitAllStartedC(service))
		return service
	}

	awaitCallCount := func(t *testing.T, bundle *keepAliveBundle, target int32) {
		t.Helper()

		require.Eventually(t, func() bool { return bundle.callCount.Load() >= target },
			adversarialWaitOrTimeout(), 5*time.Millisecond, "keep alive call count should reach %d", target)
	}

	runKeepAliveRounds := func(t *testing.T, bundle *keepAliveBundle, targets ...int32) {
		t.Helper()

		for i, target := range targets {
			service := startKeepAliveRound(t, bundle)
			awaitCallCount(t, bundle, target)
			if i < len(targets)-1 {
				service.Stop() // final round keeps running for post-tick assertions
			}
		}
	}

	t.Run("ErrorDoesNotStopLoopAndEventuallyRecovers", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)

		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			if bundle.callCount.Add(1) <= 2 {
				return nil, errors.New("keep alive failed")
			}
			return []*riverpilot.PeriodicJob{}, nil
		}

		// Three deterministic ticks via three manual starts with fixed count
		// targets; rounds one and two fail.
		runKeepAliveRounds(t, bundle, 1, 2, 3)

		// The loop survived two failures: the successful round still reaches
		// the unconditional signal at periodic_job_enqueuer.go:766.
		bundle.svc.TestSignals.PeriodicJobKeepAliveAndReap.WaitOrTimeout()
	})

	t.Run("FailedAttemptSkipsKeepAliveSignal", func(t *testing.T) {
		t.Parallel()

		// TEST_STATUS: DISPUTED
		//
		// Pins current behavior: a failed PeriodicJobKeepAliveAndReap attempt
		// logs and `continue`s (periodic_job_enqueuer.go:745-748), skipping the
		// unconditional signal at :766. From the outside this is
		// indistinguishable from a ten-minute tick that simply hasn't happened
		// yet — observers cannot tell "idle" apart from "failing".
		//
		// Adjudication options:
		//   (a) emit the signal regardless of error so observers see the tick itself;
		//   (b) introduce a dedicated failure signal/TestSignal;
		//   (c) document the omission and tell observers to poll updated_at instead.
		bundle := setup(t)

		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			bundle.callCount.Add(1)
			return nil, errors.New("keep alive failed")
		}

		service := startKeepAliveRound(t, bundle)
		t.Cleanup(service.Stop)

		awaitCallCount(t, bundle, 1)

		riversharedtest.RequireNoSignalWithin(t,
			bundle.svc.TestSignals.PeriodicJobKeepAliveAndReap.WaitC(), 300*time.Millisecond)
	})

	t.Run("KeepAliveFailureShouldStillEmitSignal", func(t *testing.T) {
		t.Parallel()

		riversharedtest.SkipUnlessDurablePeriodicJobsStrict(t)

		bundle := setup(t)

		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			bundle.callCount.Add(1)
			return nil, errors.New("keep alive failed")
		}

		service := startKeepAliveRound(t, bundle)
		t.Cleanup(service.Stop)

		awaitCallCount(t, bundle, 1)

		select {
		case <-bundle.svc.TestSignals.PeriodicJobKeepAliveAndReap.WaitC():
			// Fixed: failing attempts now emit their tick signal.
		default:
			riversharedtest.FailStrictf(t, 1,
				"failed keep alive attempt emitted no PeriodicJobKeepAliveAndReap signal, leaving failure indistinguishable from an idle tick")
		}
	})

	t.Run("SuccessAfterErrorsStillCleansReapedCache", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		now := bundle.svc.Time.StubNow(time.Now().UTC())

		// "active" must be a registered job: the reap cleanup only spares IDs
		// the enqueuer currently has registered.
		_, err := bundle.svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc("keep_alive_active_kind"),
			ID:              "active",
			ScheduleFunc:    adversarialIntervalSchedule(time.Minute),
		})
		require.NoError(t, err)

		activeNextRunAt := now.Add(time.Minute)
		bundle.svc.durablePeriodicJobs["active"] = &riverpilot.PeriodicJob{
			ID:        "active",
			NextRunAt: activeNextRunAt,
			UpdatedAt: now,
		}
		bundle.svc.durablePeriodicJobs["reaped"] = &riverpilot.PeriodicJob{
			ID:        "reaped",
			NextRunAt: now.Add(time.Hour),
			UpdatedAt: now.Add(-48 * time.Hour),
		}

		reapedResults := []*riverpilot.PeriodicJob{
			{ID: "active", NextRunAt: activeNextRunAt, UpdatedAt: now},
			{ID: "reaped", NextRunAt: now.Add(time.Hour), UpdatedAt: now.Add(-48 * time.Hour)},
		}
		bundle.pilotMock.PeriodicJobKeepAliveAndReapMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
			if bundle.callCount.Add(1) == 1 {
				return nil, errors.New("keep alive failed")
			}
			return reapedResults, nil
		}

		failedRound := startKeepAliveRound(t, bundle)
		awaitCallCount(t, bundle, 1)
		failedRound.Stop()

		// The failed round must not touch the cache.
		bundle.svc.mu.RLock()
		require.Contains(t, bundle.svc.durablePeriodicJobs, "reaped")
		require.Contains(t, bundle.svc.durablePeriodicJobs, "active")
		bundle.svc.mu.RUnlock()

		startKeepAliveRound(t, bundle)

		awaitCallCount(t, bundle, 2)
		bundle.svc.TestSignals.PeriodicJobKeepAliveAndReap.WaitOrTimeout()

		// The in-memory cleanup at periodic_job_enqueuer.go:755-763 runs on the
		// first successful tick despite the preceding errors.
		bundle.svc.mu.RLock()
		defer bundle.svc.mu.RUnlock()
		require.NotContains(t, bundle.svc.durablePeriodicJobs, "reaped")
		require.Equal(t, activeNextRunAt, bundle.svc.durablePeriodicJobs["active"].NextRunAt)
	})
}

// G5 companion. A constructor returning ErrNoJobToInsert says "nothing to do",
// yet the due-tick branch falls through to the schedule-and-upsert code, so the
// committed cursor still advances by a full interval without any work having
// been produced.
// G1 companion under the skip-history semantics: a rebased (overdue-discarded)
// cursor is not a one-shot correction — the enqueuer must keep scheduling from
// the rebased anchor, so the next tick's ScheduledAt equals the committed
// cursor and the following cursor advances exactly one interval from it.
func TestPeriodicJobEnqueuerDurableRebasedCursorKeepsAnchoredCadence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const (
		// Kept inside the 100ms ready-margin horizon so that, with the service
		// clock frozen at its seed anchor, the first post-rebase wake admits
		// the cursor deterministically instead of deferring forever.
		cadenceInterval = 50 * time.Millisecond
		cadenceJobID    = "rebased-cadence"
		cadenceKind     = "rebased_cadence_job"
	)

	var (
		dbPool   = riversharedtest.DBPool(ctx, t)
		driver   = riverpgxv5.New(dbPool)
		schema   = riverdbtest.TestSchema(ctx, t, driver, nil)
		exec     = driver.GetExecutor()
		frozenT0 = time.Now().UTC().Truncate(time.Microsecond)
		pilot    = NewPilotPeriodicJobMock()
	)

	pilot.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
		return []*riverpilot.PeriodicJob{{ID: cadenceJobID, NextRunAt: frozenT0.Add(-2 * time.Hour)}}, nil
	}
	pilot.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
		return (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobUpsertMany(ctx, exec, params)
	}

	svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
		DurablePeriodicJobsEnabled: true,
		Insert:                     makeAdversarialInsertFunc(schema),
		Pilot:                      pilot,
		Schema:                     schema,
		StartStaggerThreshold:      -1,
		StaleThreshold:             24 * time.Hour,
	}, exec)
	require.NoError(t, err)
	svc.Logger = riversharedtest.LoggerWarn(t)
	svc.StaggerStartupDisable(true)
	svc.TestSignals.Init(t)
	svc.Time.StubNow(frozenT0)

	_, err = svc.AddSafely(&PeriodicJob{
		ConstructorFunc: makeAdversarialConstructorFunc(cadenceKind),
		ID:              cadenceJobID,
		ScheduleFunc:    adversarialIntervalSchedule(cadenceInterval),
	})
	require.NoError(t, err)

	expectedRebased := frozenT0.Add(cadenceInterval) // ScheduleFunc(T0)

	require.NoError(t, svc.Start(ctx))
	svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

	periodicJobs, err := exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: schema})
	require.NoError(t, err)
	require.Len(t, periodicJobs, 1)
	rebasedCursor := periodicJobs[0].NextRunAt
	require.Equal(t, truncateMicro(expectedRebased), truncateMicro(rebasedCursor),
		"startup must commit the rebased cursor before any tick")

	// The natural next wake should fire at the rebased cursor and honor it as
	// both the job's scheduled time and the next link in the schedule chain.
	svc.TestSignals.InsertedJobs.WaitOrTimeout()
	svc.Stop()

	jobs := adversarialJobsByKind(ctx, t, exec, schema, cadenceKind)
	require.Len(t, jobs, 1)
	require.Equal(t, truncateMicro(rebasedCursor), truncateMicro(jobs[0].ScheduledAt),
		"first post-rebase tick keeps the rebased anchor as ScheduledAt")

	periodicJobs, err = exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: schema})
	require.NoError(t, err)
	require.Len(t, periodicJobs, 1)
	require.Equal(t, truncateMicro(rebasedCursor.Add(cadenceInterval)), truncateMicro(periodicJobs[0].NextRunAt),
		"cadence continues from the rebased anchor")
}

// TEST_STATUS: SEMANTIC-OPEN
//
// The skip-history policy flip changed startup restore only. A job whose run
// time falls behind while the process KEEPS RUNNING (VM pause, long GC stop,
// laptop sleep — anything shorter than a restart) is still replayed one tick
// per loop iteration by the due-tick branch plus zero-duration timer, i.e.
// runtime backlog is caught up tick-by-tick with original anchors.
//
// This test pins that existing runtime behavior unconditionally so any future
// alignment of the two paths shows up as a deliberate diff. Adjudication:
//
//	(a) treat lagging nextRunAt like restart does — rebase to now on tick;
//	(b) keep per-tick replay and document that only restart restores skip;
//	(c) defer decision; keep this pin as the observable contract either way.
func TestPeriodicJobEnqueuerDurableRuntimeBacklogStillReplaysPerTick(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const (
		backlogInterval = 200 * time.Millisecond
		backlogJobID    = "runtime-backlog"
		backlogKind     = "runtime_backlog_job"
		backlogLag      = 450 * time.Millisecond // ⇒ exactly 3 replays of 200ms each
	)

	var (
		dbPool = riversharedtest.DBPool(ctx, t)
		driver = riverpgxv5.New(dbPool)
		schema = riverdbtest.TestSchema(ctx, t, driver, nil)
		exec   = driver.GetExecutor()
		pilot  = NewPilotPeriodicJobMock() // defaults suffice: non-durable path never reads back
	)

	recorder := &periodicInsertRecorder{}
	insertBase := makeAdversarialInsertFunc(schema)
	svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
		DurablePeriodicJobsEnabled: false,
		Insert: func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			result, err := insertBase(ctx, tx, insertParams)
			if err == nil {
				recorder.record(
					sliceutil.Map(insertParams, func(params *rivertype.JobInsertParams) string { return params.Kind }))
			}
			return result, err
		},
		Pilot:          pilot,
		Schema:         schema,
		StaleThreshold: 24 * time.Hour,
	}, exec)
	require.NoError(t, err)
	svc.Logger = riversharedtest.LoggerWarn(t)
	svc.StaggerStartupDisable(true)
	svc.TestSignals.Init(t)

	handle, err := svc.AddSafely(&PeriodicJob{
		ConstructorFunc: makeAdversarialConstructorFunc(backlogKind),
		ID:              backlogJobID,
		ScheduleFunc:    adversarialIntervalSchedule(backlogInterval),
	})
	require.NoError(t, err)

	require.NoError(t, svc.Start(ctx))
	defer svc.Stop()

	// Let the schedule settle into its normal future-dated rhythm first.
	svc.TestSignals.InsertedJobs.WaitOrTimeout()
	baselineLen := len(recorder.snapshot())
	baselineJobIDs := make(map[int64]struct{})
	for _, job := range adversarialJobsByKind(ctx, t, exec, schema, backlogKind) {
		baselineJobIDs[job.ID] = struct{}{}
	}

	// Simulate a runtime stall that leaves the job multiple periods behind
	// without a restart: rewind its next run time white-box style.
	var rewoundAt time.Time
	func() {
		svc.mu.Lock()
		defer svc.mu.Unlock()

		rewoundAt = svc.Time.Now().UTC().Truncate(time.Microsecond).Add(-backlogLag)
		svc.periodicJobs[handle].nextRunAt = rewoundAt

		select {
		case svc.recalculateNextRun <- struct{}{}:
		default:
		}
	}()

	// Each catch-up wake drains exactly one period; 450ms of lag means three.
	svc.TestSignals.InsertedJobs.WaitOrTimeout()
	svc.TestSignals.InsertedJobs.WaitOrTimeout()
	svc.TestSignals.InsertedJobs.WaitOrTimeout()
	svc.Stop()

	require.Len(t, recorder.snapshot(), baselineLen+3,
		"runtime backlog replays one tick per wake until it drains")

	// The replayed jobs keep their original per-tick anchors inside a narrow
	// window that excludes both the earlier baseline row and any later runs.
	jobs := adversarialJobsByKind(ctx, t, exec, schema, backlogKind)
	windowUpper := rewoundAt.Add(2*backlogInterval + time.Millisecond)
	var replayed []time.Time
	for _, job := range jobs {
		if _, wasInsertedBeforeRewind := baselineJobIDs[job.ID]; wasInsertedBeforeRewind {
			continue
		}
		if !job.ScheduledAt.Before(rewoundAt.Add(-time.Millisecond)) && !job.ScheduledAt.After(windowUpper) {
			replayed = append(replayed, truncateMicro(job.ScheduledAt))
		}
	}

	expectedReplays := []time.Time{
		truncateMicro(rewoundAt),
		truncateMicro(rewoundAt.Add(backlogInterval)),
		truncateMicro(rewoundAt.Add(2 * backlogInterval)),
	}
	require.ElementsMatch(t, expectedReplays, replayed,
		"runtime backlog must replay consecutive original anchors: rewind base %s",
		rewoundAt.Format(time.RFC3339Nano))
}

func TestPeriodicJobEnqueuerDurableSkipAdvancesCommittedCursor(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const (
		skipInterval     = 200 * time.Millisecond
		skipJobID        = "skipping-job"
		skipWouldBeKinds = "skip_never_inserted_kind"
	)

	type skipBundle struct {
		exec      riverdriver.Executor
		pilotMock *PilotPeriodicJobMock
		recorder  *periodicUpsertRecorder
		schema    string
	}

	setup := func(t *testing.T, runOnStart bool) (*PeriodicJobEnqueuer, *skipBundle) {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		bundle := &skipBundle{
			exec:      exec,
			pilotMock: NewPilotPeriodicJobMock(),
			recorder:  &periodicUpsertRecorder{},
			schema:    schema,
		}
		bundle.pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return nil, nil
		}
		bundle.pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			bundle.recorder.record(params)
			return nil, nil
		}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      bundle.pilotMock,
			Schema:                     schema,
			StartStaggerThreshold:      -1,
			StaleThreshold:             24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		_, err = svc.AddSafely(&PeriodicJob{
			ConstructorFunc: func() (*rivertype.JobInsertParams, error) {
				return nil, ErrNoJobToInsert
			},
			ID:           skipJobID,
			RunOnStart:   runOnStart,
			ScheduleFunc: adversarialIntervalSchedule(skipInterval),
		})
		require.NoError(t, err)

		return svc, bundle
	}

	stopAndSnapshot := func(t *testing.T, svc *PeriodicJobEnqueuer, bundle *skipBundle) [][]*riverpilot.PeriodicJobUpsertParams {
		t.Helper()

		svc.Stop()

		snapshot := bundle.recorder.snapshot()
		require.NotEmpty(t, snapshot)
		return snapshot
	}

	t.Run("DueTickSkipUpsertsCursorAnyway", func(t *testing.T) {
		t.Parallel()

		// TEST_STATUS: DISPUTED
		//
		// Pins current behavior: inside the due-tick branch the constructor's
		// ErrNoJobToInsert suppresses only the INSERT (periodic_job_enqueuer.go
		// :572-574); control then falls through to :577-589, which schedules
		// the next interval AND queues a committed cursor upsert. One skipped
		// opportunity therefore costs a whole period of durable state.
		//
		// Adjudication options:
		//   (a) treat ErrNoJobToInsert as "hold position": keep next_run_at and
		//       retry sooner without advancing;
		//   (b) advance by a shorter probe interval instead of a full period;
		//   (c) keep as-is but document that skipping sacrifices the entire period.
		svc, bundle := setup(t, false /* runOnStart */)

		require.NoError(t, svc.Start(ctx))

		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout() // startup pass wrote cursor #1
		svc.TestSignals.SkippedJob.WaitOrTimeout()          // the due tick ran the constructor
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout() // the due tick wrote cursor #2

		batches := stopAndSnapshot(t, svc, bundle)
		require.GreaterOrEqual(t, len(batches), 2)
		require.Len(t, batches[0], 1)
		require.Len(t, batches[1], 1)
		require.Equal(t, skipJobID, batches[1][0].ID)

		firstCursor := batches[0][0].NextRunAt
		secondCursor := batches[1][0].NextRunAt
		require.Equal(t, truncateMicro(firstCursor.Add(skipInterval)), truncateMicro(secondCursor),
			"a skipped job still advanced the committed cursor by exactly one interval")

		adversarialRequireJobCount(ctx, t, bundle.exec, bundle.schema, skipWouldBeKinds, 0)
	})

	t.Run("RunOnStartSkipStillWritesInitialCursor", func(t *testing.T) {
		t.Parallel()

		// Pinning only: the same phenomenon at startup. Scheduling
		// (periodic_job_enqueuer.go:487-498) happens before the RunOnStart
		// continue at :500-502, so an initial skip still publishes a cursor for
		// a job that never produced work.
		svc, bundle := setup(t, true /* runOnStart */)

		beforeStartPlusInterval := time.Now().UTC().Add(skipInterval)

		require.NoError(t, svc.Start(ctx))

		svc.TestSignals.SkippedJob.WaitOrTimeout()
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

		batches := stopAndSnapshot(t, svc, bundle)
		require.Len(t, batches[0], 1)

		initial := batches[0][0]
		require.Equal(t, skipJobID, initial.ID)
		require.GreaterOrEqual(t, truncateMicro(initial.NextRunAt), truncateMicro(beforeStartPlusInterval).Add(-time.Second),
			"initial cursor should sit about one interval past startup")

		adversarialRequireJobCount(ctx, t, bundle.exec, bundle.schema, skipWouldBeKinds, 0)
	})

	t.Run("StrictSkipShouldNotAdvanceCommittedCursor", func(t *testing.T) {
		t.Parallel()

		riversharedtest.SkipUnlessDurablePeriodicJobsStrict(t)

		svc, bundle := setup(t, false /* runOnStart */)

		require.NoError(t, svc.Start(ctx))

		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()
		svc.TestSignals.SkippedJob.WaitOrTimeout()
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()

		batches := stopAndSnapshot(t, svc, bundle)
		require.GreaterOrEqual(t, len(batches), 2)

		from := batches[0][0].NextRunAt
		to := batches[1][0].NextRunAt
		if !to.Equal(from) {
			riversharedtest.FailStrictf(t, 2,
				"a job skipped with ErrNoJobToInsert nevertheless advanced the committed cursor from %s to %s",
				from.Format(time.RFC3339Nano), to.Format(time.RFC3339Nano))
		}
	})
}

// G1 flagship against the real database. An overdue durable cursor is rebased
// from the current time without inserting any of its missed ticks. The retained
// ratchet and stagger configuration fields do not alter that policy.
func TestPeriodicJobEnqueuerDurableSkipsMissedTicks(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	const (
		missedTicksInterval = 10 * time.Second
		missedTicksJobID    = "missed-ticks"
		missedTicksKind     = "missed_ticks_job"
		staleHorizon        = 2 * time.Hour
	)

	setup := func(t *testing.T) (*PeriodicJobEnqueuer, riverdriver.Executor, string, time.Time) {
		t.Helper()

		var (
			dbPool = riversharedtest.DBPool(ctx, t)
			driver = riverpgxv5.New(dbPool)
			schema = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec   = driver.GetExecutor()
		)

		seedCursor := time.Now().UTC().Add(-staleHorizon)

		pilotMock := NewPilotPeriodicJobMock()
		pilotMock.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return []*riverpilot.PeriodicJob{{ID: missedTicksJobID, NextRunAt: seedCursor}}, nil
		}
		// Persist cursor writes for real so the committed cursor is readable
		// through the executor afterwards.
		pilotMock.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			return (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobUpsertMany(ctx, exec, params)
		}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			NextRunAtRatchetFunc:       func(_, now time.Time) time.Time { return now.Add(24 * time.Hour) },
			Pilot:                      pilotMock,
			Schema:                     schema,
			StartStaggerSpread:         10 * time.Millisecond,
			StartStaggerThreshold:      1,
			StaleThreshold:             24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		_, err = svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc(missedTicksKind),
			ID:              missedTicksJobID,
			ScheduleFunc:    adversarialIntervalSchedule(missedTicksInterval),
		})
		require.NoError(t, err)

		return svc, exec, schema, seedCursor
	}

	t.Run("CursorExactlyNowIsRebased", func(t *testing.T) {
		t.Parallel()

		// The rebase predicate is `!nextRunAt.After(now)` inside the initial
		// scheduling closure, so a restored cursor exactly equal to the service
		// clock counts as due: it must be discarded rather than honored, even
		// though it superficially resembles a preservable future value. Freeze
		// the clock so the boundary is deterministic instead of racing the
		// scheduler's wake latency.
		const exactNowInterval = 10 * time.Second

		var (
			dbPool      = riversharedtest.DBPool(ctx, t)
			driver      = riverpgxv5.New(dbPool)
			schema      = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec        = driver.GetExecutor()
			frozenNow   = time.Now().UTC().Truncate(time.Microsecond)
			pilot       = NewPilotPeriodicJobMock()
			expectedAth = frozenNow.Add(exactNowInterval)
		)

		pilot.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return []*riverpilot.PeriodicJob{{ID: missedTicksJobID, NextRunAt: frozenNow}}, nil
		}
		pilot.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			return (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobUpsertMany(ctx, exec, params)
		}

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      pilot,
			Schema:                     schema,
			StartStaggerThreshold:      -1,
			StaleThreshold:             24 * time.Hour,
		}, exec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)
		svc.Time.StubNow(frozenNow)

		_, err = svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc(missedTicksKind),
			ID:              missedTicksJobID,
			ScheduleFunc:    adversarialIntervalSchedule(exactNowInterval),
		})
		require.NoError(t, err)

		require.NoError(t, svc.Start(ctx))
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()
		svc.Stop()

		require.Empty(t, adversarialJobsByKind(ctx, t, exec, schema, missedTicksKind),
			"a cursor equal to now is due and must consume nothing")

		periodicJobs, err := exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, truncateMicro(expectedAth), truncateMicro(periodicJobs[0].NextRunAt),
			"cursor equal to now must be rebased to ScheduleFunc(now)")
	})

	t.Run("RebasesFromNowWithoutInsertingHistory", func(t *testing.T) {
		t.Parallel()

		svc, exec, schema, seedCursor := setup(t)
		startedAt := time.Now().UTC()

		require.NoError(t, svc.Start(ctx))
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()
		svc.Stop()

		require.Empty(t, adversarialJobsByKind(ctx, t, exec, schema, missedTicksKind))

		periodicJobs, err := exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		committedCursor := periodicJobs[0].NextRunAt
		require.Greater(t, committedCursor, seedCursor)
		require.WithinDuration(t, startedAt.Add(missedTicksInterval), committedCursor, time.Second)

		svc.mu.RLock()
		defer svc.mu.RUnlock()
		require.Equal(t, truncateMicro(committedCursor), truncateMicro(svc.durablePeriodicJobs[missedTicksJobID].NextRunAt))
	})

	t.Run("RebasesWithFreshNowAfterFailedStartupBatch", func(t *testing.T) {
		t.Parallel()

		// A failed initial-scheduling batch retries after
		// periodicJobEnqueuerRetryInterval; the retry must re-anchor from a
		// freshly read `now` (the closure re-reads s.Time.Now() every entry),
		// not from a now captured before the failure. If someone ever hoists
		// that clock read out of the closure, this test turns red: the
		// committed cursor would lag ~one retry interval behind schedule while
		// wall time has moved on.
		var (
			dbPool  = riversharedtest.DBPool(ctx, t)
			driver  = riverpgxv5.New(dbPool)
			schema  = riverdbtest.TestSchema(ctx, t, driver, nil)
			exec    = driver.GetExecutor()
			pilot   = NewPilotPeriodicJobMock()
			failing = &testsignal.TestSignal[struct{}]{}
		)
		failing.Init(t)

		pilot.PeriodicJobGetAllMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
			return []*riverpilot.PeriodicJob{{ID: missedTicksJobID, NextRunAt: time.Now().UTC().Add(-staleHorizon)}}, nil
		}
		pilot.PeriodicJobUpsertManyMock = func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
			return (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobUpsertMany(ctx, exec, params)
		}

		beginErrorExec := newPeriodicJobBeginErrorExecutor(exec, 1, failing)

		svc, err := NewPeriodicJobEnqueuer(riversharedtest.BaseServiceArchetype(t), &PeriodicJobEnqueuerConfig{
			DurablePeriodicJobsEnabled: true,
			Insert:                     makeAdversarialInsertFunc(schema),
			Pilot:                      pilot,
			Schema:                     schema,
			StartStaggerThreshold:      -1,
			StaleThreshold:             24 * time.Hour,
		}, beginErrorExec)
		require.NoError(t, err)
		svc.Logger = riversharedtest.LoggerWarn(t)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)

		_, err = svc.AddSafely(&PeriodicJob{
			ConstructorFunc: makeAdversarialConstructorFunc(missedTicksKind),
			ID:              missedTicksJobID,
			ScheduleFunc:    adversarialIntervalSchedule(missedTicksInterval),
		})
		require.NoError(t, err)

		startedAt := time.Now().UTC()

		require.NoError(t, svc.Start(ctx))
		failing.WaitOrTimeout() // first Begin attempt failed

		// The loop backs off one retry interval and re-enters the scheduling
		// closure, which re-reads now and commits successfully.
		svc.TestSignals.PeriodicJobUpserted.WaitOrTimeout()
		doneAt := time.Now().UTC()
		svc.Stop()

		require.Empty(t, adversarialJobsByKind(ctx, t, exec, schema, missedTicksKind))

		periodicJobs, err := exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)

		committed := periodicJobs[0].NextRunAt
		require.Greater(t, committed, startedAt.Add(missedTicksInterval),
			"retry must anchor no earlier than the failed attempt could have")

		// The heart of the invariant: the committed cursor sits one full
		// interval above the retry-time now (within observation jitter), far
		// ahead of anything a stale pre-failure clock read would produce.
		require.WithinDuration(t, doneAt.Add(missedTicksInterval), committed, 750*time.Millisecond,
			"rebase after retry must use a fresh now: got cursor %s against completion %s",
			committed.Format(time.RFC3339Nano), doneAt.Format(time.RFC3339Nano))

		// Anchor and keep-alive stamp come from the same successful attempt.
		truncatedInterval := truncateMicro(committed).Sub(truncateMicro(periodicJobs[0].UpdatedAt))
		require.Equal(t, missedTicksInterval, truncatedInterval)
	})
}

//
// Adversarial-file helpers.
//

const (
	adversarialReentrancyChildTimeout  = "12s"
	adversarialReentrancyHelperEnv     = "PERIODIC_JOB_ENQUEUER_REENTRANCY_HELPER"
	adversarialReentrancyHelperName    = "TestPeriodicJobEnqueuerDurableConstructorReentrantLockHelper"
	adversarialReentrancyJobID         = "reentrant-lock-probe"
	adversarialReentrancyKind          = "reentrant_lock_probe_kind"
	adversarialReentrancyObserveWindow = 6 * time.Second
	adversarialReentrancyReadyLine     = "READY"
	adversarialReentrancySchemaEnv     = "PERIODIC_JOB_ENQUEUER_REENTRANCY_SCHEMA"
)

func adversarialReentrancyChildTimeoutDuration() time.Duration {
	duration, err := time.ParseDuration(adversarialReentrancyChildTimeout)
	if err != nil {
		panic(err)
	}
	return duration
}

// adversarialWaitOrTimeout is leeway for bounded waits in this file. Longer than
// testutil.WaitTimeout because several scenarios involve leader election with
// the default 5s elect interval and the 10-minute keep-alive cadence being
// restarted by hand.
func adversarialWaitOrTimeout() time.Duration {
	if os.Getenv("GITHUB_ACTIONS") == "true" {
		return 15 * time.Second
	}
	return 8 * time.Second
}

// adversarialIntervalSchedule schedules fixed intervals from the previous run
// time, mirroring periodicIntervalSchedule in periodic_job_enqueuer_test.go.
func adversarialIntervalSchedule(d time.Duration) func(time.Time) time.Time {
	return func(t time.Time) time.Time { return t.Add(d) }
}

// adversarialDurableCursorByIDs reads the committed periodic job cursors for a
// schema straight from the database.
func adversarialDurableCursorByIDs(ctx context.Context, tb testing.TB, exec riverdriver.Executor, schema string) map[string]time.Time {
	tb.Helper()

	periodicJobs, err := exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: schema})
	require.NoError(tb, err)

	cursorsByID := make(map[string]time.Time, len(periodicJobs))
	for _, periodicJob := range periodicJobs {
		cursorsByID[periodicJob.ID] = periodicJob.NextRunAt
	}
	return cursorsByID
}

// adversarialJobsByKind fetches committed job rows of a single kind.
func adversarialJobsByKind(ctx context.Context, tb testing.TB, exec riverdriver.Executor, schema, kind string) []*rivertype.JobRow {
	tb.Helper()

	jobs, err := exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
		Kind:   []string{kind},
		Schema: schema,
	})
	require.NoError(tb, err)
	return jobs
}

func adversarialRequireJobCount(ctx context.Context, tb testing.TB, exec riverdriver.Executor, schema, kind string, want int) {
	tb.Helper()

	jobs := adversarialJobsByKind(ctx, tb, exec, schema, kind)
	require.Len(tb, jobs, want, "expected %d job row(s) of kind %s", want, kind)
}

// truncateMicro strips sub-microsecond precision and normalizes to UTC so
// values that round tripped through Postgres (microsecond timestamptz
// precision, scanned back as UTC) compare cleanly against local-clock reads.
func truncateMicro(t time.Time) time.Time {
	return t.Truncate(time.Microsecond).In(time.UTC)
}

// durableWaitWithin waits up to timeout for one value from waitChan, failing the test
// otherwise. Unlike TestSignal.WaitOrTimeout its timeout is chosen per call
// site because scenarios above legitimately exceed testutil.WaitTimeout.
func durableWaitWithin[T any](tb testing.TB, waitChan <-chan T, timeout time.Duration) T {
	tb.Helper()

	select {
	case val := <-waitChan:
		return val
	case <-time.After(timeout):
		tb.Fatalf("timed out after %s waiting on signal", timeout)
	}

	var zero T
	return zero
}

func makeAdversarialConstructorFunc(kind string) func() (*rivertype.JobInsertParams, error) {
	return func() (*rivertype.JobInsertParams, error) {
		return &rivertype.JobInsertParams{
			Args:        noOpArgs{},
			EncodedArgs: []byte("{}"),
			Kind:        kind,
			MaxAttempts: rivercommon.MaxAttemptsDefault,
			Priority:    rivercommon.PriorityDefault,
			Queue:       rivercommon.QueueDefault,
			State:       rivertype.JobStateAvailable,
		}, nil
	}
}

func makeAdversarialInsertFunc(schema string) func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
	return func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
		_, err := tx.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
			Jobs: sliceutil.Map(insertParams, func(params *rivertype.JobInsertParams) *riverdriver.JobInsertFastParams {
				return (*riverdriver.JobInsertFastParams)(params)
			}),
			Schema: schema,
		})
		return nil, err
	}
}

// periodicInsertObservation records one successfully committed insert batch,
// the wall-clock moment it committed at, and the job kinds involved.
type periodicInsertObservation struct {
	at    time.Time
	kinds []string
}

// periodicInsertRecorder observes Config.Insert traffic from outside, recording
// only batches whose transaction actually committed (no error).
type periodicInsertRecorder struct {
	mu           sync.Mutex
	observations []periodicInsertObservation
}

func (r *periodicInsertRecorder) record(kinds []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.observations = append(r.observations, periodicInsertObservation{at: time.Now().UTC(), kinds: kinds})
}

func (r *periodicInsertRecorder) snapshot() []periodicInsertObservation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]periodicInsertObservation{}, r.observations...)
}

// periodicUpsertRecorder captures every PeriodicJobUpsertMany batch handed to a
// pilot mock. Params are immutable once the pilot call returns, so retaining
// the slices is safe; the outer slice is copied on read.
type periodicUpsertRecorder struct {
	mu      sync.Mutex
	batches [][]*riverpilot.PeriodicJobUpsertParams
}

func (r *periodicUpsertRecorder) record(params *riverpilot.PeriodicJobUpsertManyParams) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, params.Jobs)
}

func (r *periodicUpsertRecorder) snapshot() [][]*riverpilot.PeriodicJobUpsertParams {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]*riverpilot.PeriodicJobUpsertParams{}, r.batches...)
}

// cursorRegressionPilot backs TestPeriodicJobEnqueuerDurableClearRetainsMonotonicCursor:
// GetAll serves injected startup state, while all writes land in the real
// database through DurablePeriodicJobPilot so this enqueuer's own commits are
// observable alongside out-of-band writers ("another instance").
type cursorRegressionPilot struct {
	getAllJobsFunc func(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error)

	mu      sync.Mutex
	upserts [][]*riverpilot.PeriodicJobUpsertParams
}

func (p *cursorRegressionPilot) PeriodicJobGetAll(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobGetAllParams) ([]*riverpilot.PeriodicJob, error) {
	return p.getAllJobsFunc(ctx, exec, params)
}

func (p *cursorRegressionPilot) PeriodicJobKeepAliveAndReap(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobKeepAliveAndReapParams) ([]*riverpilot.PeriodicJob, error) {
	return (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobKeepAliveAndReap(ctx, exec, params)
}

func (p *cursorRegressionPilot) PeriodicJobUpsertMany(ctx context.Context, exec riverdriver.Executor, params *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, error) {
	result, err := (&riverpilot.DurablePeriodicJobPilot{}).PeriodicJobUpsertMany(ctx, exec, params)
	p.mu.Lock()
	p.upserts = append(p.upserts, params.Jobs)
	p.mu.Unlock()
	return result, err
}

func (p *cursorRegressionPilot) snapshotUpserts() [][]*riverpilot.PeriodicJobUpsertParams {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([][]*riverpilot.PeriodicJobUpsertParams{}, p.upserts...)
}
