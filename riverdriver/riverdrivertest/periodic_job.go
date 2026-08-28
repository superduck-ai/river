package riverdrivertest

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivertype"
)

func exercisePeriodicJob[TTx any](
	ctx context.Context,
	t *testing.T,
	driverWithSchema func(ctx context.Context, t *testing.T, opts *riverdbtest.TestSchemaOpts) (riverdriver.Driver[TTx], string),
	executorWithTx func(ctx context.Context, t *testing.T) (riverdriver.Executor, riverdriver.Driver[TTx]),
) {
	t.Helper()

	type testBundle struct {
		driver riverdriver.Driver[TTx]
		exec   riverdriver.Executor
		schema string
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		exec, driver := executorWithTx(ctx, t)
		return &testBundle{driver: driver, exec: exec}
	}

	setupWithSchema := func(t *testing.T) *testBundle {
		t.Helper()

		driver, schema := driverWithSchema(ctx, t, nil)
		return &testBundle{driver: driver, exec: driver.GetExecutor(), schema: schema}
	}

	requireTimesEqual := func(t *testing.T, driver riverdriver.Driver[TTx], expected, actual time.Time) {
		t.Helper()

		require.WithinDuration(t, expected, actual, driver.TimePrecision())
	}

	t.Run("PeriodicJobGetAllEmptySortedAndSchemaIsolated", func(t *testing.T) {
		t.Parallel()

		bundle := setupWithSchema(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Empty(t, periodicJobs)

		now := time.Now().UTC().Truncate(time.Microsecond)
		_, err = bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs: []*riverdriver.PeriodicJobUpsertParams{
				{ID: "periodic-b", NextRunAt: now.Add(2 * time.Hour), UpdatedAt: now},
				{ID: "periodic-a", NextRunAt: now.Add(time.Hour), UpdatedAt: now},
			},
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		periodicJobs, err = bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, []string{"periodic-a", "periodic-b"}, []string{periodicJobs[0].ID, periodicJobs[1].ID})

		otherBundle := setupWithSchema(t)
		periodicJobs, err = otherBundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: otherBundle.schema})
		require.NoError(t, err)
		require.Empty(t, periodicJobs)

		_, err = otherBundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "periodic-other", NextRunAt: now, UpdatedAt: now}},
			Schema: otherBundle.schema,
		})
		require.NoError(t, err)

		periodicJobs, err = bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, []string{"periodic-a", "periodic-b"}, []string{periodicJobs[0].ID, periodicJobs[1].ID})
	})

	t.Run("PeriodicJobKeepAliveHorizonBoundaryIsExclusive", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		horizon := now.Add(-24 * time.Hour)
		atHorizonNextRunAt := now.Add(time.Hour)
		belowHorizonNextRunAt := now.Add(2 * time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{Jobs: []*riverdriver.PeriodicJobUpsertParams{
			// Exactly on the horizon: not stale, because the reap predicate
			// compares with strict `<` (river_periodic_job.sql:23).
			{ID: "reap-at-horizon", NextRunAt: atHorizonNextRunAt, UpdatedAt: horizon},
			// A single microsecond below it: stale, expected to be reaped.
			{ID: "reap-below-horizon", NextRunAt: belowHorizonNextRunAt, UpdatedAt: horizon.Add(-time.Microsecond)},
		}})
		require.NoError(t, err)

		keptAndReaped, err := bundle.exec.PeriodicJobKeepAliveAndReap(ctx, &riverdriver.PeriodicJobKeepAliveAndReapParams{
			ID:                    []string{},
			StaleUpdatedAtHorizon: horizon,
			UpdatedAt:             now,
		})
		require.NoError(t, err)

		require.Len(t, keptAndReaped, 1)
		require.Equal(t, "reap-below-horizon", keptAndReaped[0].ID)

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, "reap-at-horizon", periodicJobs[0].ID)
		requireTimesEqual(t, bundle.driver, atHorizonNextRunAt, periodicJobs[0].NextRunAt)
		// Untouched too: an empty ID set means nothing is renewed, and the row
		// sitting exactly on the horizon must neither be reaped nor have its
		// updated_at moved.
		requireTimesEqual(t, bundle.driver, horizon, periodicJobs[0].UpdatedAt)
	})

	t.Run("PeriodicJobKeepAlivePreservesCursorAndReapsOnlyStaleInactive", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		activeNextRunAt := now.Add(time.Hour)
		freshInactiveNextRunAt := now.Add(2 * time.Hour)
		staleUpdatedAt := now.Add(-48 * time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{Jobs: []*riverdriver.PeriodicJobUpsertParams{
			{ID: "active", NextRunAt: activeNextRunAt, UpdatedAt: staleUpdatedAt},
			{ID: "fresh-inactive", NextRunAt: freshInactiveNextRunAt, UpdatedAt: now},
			{ID: "stale-inactive", NextRunAt: now.Add(3 * time.Hour), UpdatedAt: staleUpdatedAt},
		}})
		require.NoError(t, err)

		keepAliveAt := now.Add(time.Minute)
		keptAndReaped, err := bundle.exec.PeriodicJobKeepAliveAndReap(ctx, &riverdriver.PeriodicJobKeepAliveAndReapParams{
			ID:                    []string{"active"},
			StaleUpdatedAtHorizon: now.Add(-24 * time.Hour),
			UpdatedAt:             keepAliveAt,
		})
		require.NoError(t, err)
		require.Equal(t, []string{"active", "stale-inactive"}, []string{keptAndReaped[0].ID, keptAndReaped[1].ID})
		requireTimesEqual(t, bundle.driver, activeNextRunAt, keptAndReaped[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, keepAliveAt, keptAndReaped[0].UpdatedAt)

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{})
		require.NoError(t, err)
		require.Equal(t, []string{"active", "fresh-inactive"}, []string{periodicJobs[0].ID, periodicJobs[1].ID})
		requireTimesEqual(t, bundle.driver, activeNextRunAt, periodicJobs[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, freshInactiveNextRunAt, periodicJobs[1].NextRunAt)

		_, err = bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{Jobs: []*riverdriver.PeriodicJobUpsertParams{{
			ID: "stale-with-empty-active-set", NextRunAt: now.Add(4 * time.Hour), UpdatedAt: staleUpdatedAt,
		}}})
		require.NoError(t, err)
		_, err = bundle.exec.PeriodicJobKeepAliveAndReap(ctx, &riverdriver.PeriodicJobKeepAliveAndReapParams{
			ID:                    []string{},
			StaleUpdatedAtHorizon: now.Add(-24 * time.Hour),
			UpdatedAt:             keepAliveAt,
		})
		require.NoError(t, err)

		periodicJobs, err = bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{})
		require.NoError(t, err)
		require.False(t, slices.ContainsFunc(periodicJobs, func(job *rivertype.DurablePeriodicJob) bool {
			return job.ID == "stale-with-empty-active-set"
		}))
	})

	t.Run("PeriodicJobKeepAliveTouchRescuesStaleRegisteredRow", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		registeredNextRunAt := now.Add(time.Hour)
		staleUpdatedAt := now.Add(-48 * time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{Jobs: []*riverdriver.PeriodicJobUpsertParams{
			{ID: "stale-registered", NextRunAt: registeredNextRunAt, UpdatedAt: staleUpdatedAt},
		}})
		require.NoError(t, err)

		keepAliveAt := now.Add(time.Minute)
		keptAndReaped, err := bundle.exec.PeriodicJobKeepAliveAndReap(ctx, &riverdriver.PeriodicJobKeepAliveAndReapParams{
			ID:                    []string{"stale-registered"},
			StaleUpdatedAtHorizon: now.Add(-24 * time.Hour),
			UpdatedAt:             keepAliveAt,
		})
		require.NoError(t, err)

		// A row named in ID is rescued from reaping no matter how stale it is:
		// registered IDs have their lease renewed first, and the reap predicate
		// excludes them (river_periodic_job.sql:21-25). That precondition backs
		// the enqueuer-side cleanup, which treats every returned row absent from
		// its own registry as reaped
		// (internal/maintenance/periodic_job_enqueuer.go:750-763).
		require.Len(t, keptAndReaped, 1)
		require.Equal(t, "stale-registered", keptAndReaped[0].ID)
		requireTimesEqual(t, bundle.driver, registeredNextRunAt, keptAndReaped[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, keepAliveAt, keptAndReaped[0].UpdatedAt)

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, "stale-registered", periodicJobs[0].ID)
		requireTimesEqual(t, bundle.driver, keepAliveAt, periodicJobs[0].UpdatedAt)
	})

	t.Run("PeriodicJobTransactionRollbackHidesInsertsAndUpdates", func(t *testing.T) {
		t.Parallel()

		bundle := setupWithSchema(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		originalNextRunAt := now.Add(time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "existing", NextRunAt: originalNextRunAt, UpdatedAt: now}},
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		tx, err := bundle.exec.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs: []*riverdriver.PeriodicJobUpsertParams{
				{ID: "existing", NextRunAt: now.Add(2 * time.Hour), UpdatedAt: now.Add(time.Minute)},
				{ID: "new", NextRunAt: now.Add(3 * time.Hour), UpdatedAt: now.Add(time.Minute)},
			},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(ctx))

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, "existing", periodicJobs[0].ID)
		requireTimesEqual(t, bundle.driver, originalNextRunAt, periodicJobs[0].NextRunAt)
	})

	t.Run("PeriodicJobUnsupported", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		if bundle.driver.DatabaseName() != riverdriver.DatabaseNameSQLite {
			t.Skip("driver supports durable periodic jobs")
		}

		_, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{})
		require.ErrorIs(t, err, riverdriver.ErrNotImplemented)
		_, err = bundle.exec.PeriodicJobKeepAliveAndReap(ctx, &riverdriver.PeriodicJobKeepAliveAndReapParams{})
		require.ErrorIs(t, err, riverdriver.ErrNotImplemented)
		_, err = bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{})
		require.ErrorIs(t, err, riverdriver.ErrNotImplemented)
	})

	t.Run("PeriodicJobUpsertManyUpdatesConflictAndPreservesCreatedAt", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs: []*riverdriver.PeriodicJobUpsertParams{nil},
		})
		require.EqualError(t, err, "periodic job upsert params cannot contain nil jobs")

		now := time.Now().UTC().Truncate(time.Microsecond)
		periodicJobs, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{Jobs: []*riverdriver.PeriodicJobUpsertParams{
			{ID: "periodic-b", NextRunAt: now.Add(2 * time.Hour), UpdatedAt: now},
			{ID: "periodic-a", NextRunAt: now.Add(time.Hour), UpdatedAt: now},
		}})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 2)
		slices.SortFunc(periodicJobs, func(a, b *rivertype.DurablePeriodicJob) int { return cmp.Compare(a.ID, b.ID) })

		createdAtA := periodicJobs[0].CreatedAt
		require.Equal(t, "periodic-a", periodicJobs[0].ID)
		requireTimesEqual(t, bundle.driver, now.Add(time.Hour), periodicJobs[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, now, periodicJobs[0].UpdatedAt)

		updatedAt := now.Add(time.Minute)
		updatedNextRunAt := now.Add(3 * time.Hour)
		updated, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{Jobs: []*riverdriver.PeriodicJobUpsertParams{{
			ID:        "periodic-a",
			NextRunAt: updatedNextRunAt,
			UpdatedAt: updatedAt,
		}}})
		require.NoError(t, err)
		require.Len(t, updated, 1)
		requireTimesEqual(t, bundle.driver, createdAtA, updated[0].CreatedAt)
		requireTimesEqual(t, bundle.driver, updatedNextRunAt, updated[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, updatedAt, updated[0].UpdatedAt)
	})

	t.Run("PeriodicJobUpsertWaitsForKeepAliveRowLock", func(t *testing.T) {
		t.Parallel()

		bundle := setupWithSchema(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		oldNextRunAt := now.Add(time.Hour)
		newNextRunAt := now.Add(2 * time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "serialized", NextRunAt: oldNextRunAt, UpdatedAt: now}},
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		keepAliveTx, err := bundle.exec.Begin(ctx)
		require.NoError(t, err)
		defer keepAliveTx.Rollback(ctx)
		kept, err := keepAliveTx.PeriodicJobKeepAliveAndReap(ctx, &riverdriver.PeriodicJobKeepAliveAndReapParams{
			ID:                    []string{"serialized"},
			Schema:                bundle.schema,
			StaleUpdatedAtHorizon: now.Add(-24 * time.Hour),
			UpdatedAt:             now.Add(time.Minute),
		})
		require.NoError(t, err)
		require.Len(t, kept, 1)
		requireTimesEqual(t, bundle.driver, oldNextRunAt, kept[0].NextRunAt)

		upsertTx, err := bundle.exec.Begin(ctx)
		require.NoError(t, err)
		defer upsertTx.Rollback(ctx)
		applicationName := fmt.Sprintf("river-periodic-job-%d", time.Now().UnixNano())
		require.NoError(t, upsertTx.Exec(ctx, "SELECT set_config('application_name', $1, true)", applicationName))

		upsertDone := make(chan error, 1)
		go func() {
			_, err := upsertTx.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "serialized", NextRunAt: newNextRunAt, UpdatedAt: now.Add(2 * time.Minute)}},
				Schema: bundle.schema,
			})
			upsertDone <- err
		}()

		waitForLockWaiter(ctx, t, bundle.exec, applicationName)

		require.NoError(t, keepAliveTx.Commit(ctx))
		require.NoError(t, riversharedtest.WaitOrTimeout(t, upsertDone))
		require.NoError(t, upsertTx.Commit(ctx))

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		requireTimesEqual(t, bundle.driver, newNextRunAt, periodicJobs[0].NextRunAt)
	})

	t.Run("UpsertManyConcurrentStaleWriteKeepsCursorMonotonic", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC().Truncate(time.Microsecond)

		runStaleWriteRace := func(t *testing.T) (*testBundle, time.Time, time.Time) {
			t.Helper()

			bundle := setupWithSchema(t)
			if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
				t.Skip("SQLite does not support durable periodic jobs")
			}

			freshNextRunAt := now.Add(time.Hour)
			_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "cursor-race", NextRunAt: now, UpdatedAt: now}},
				Schema: bundle.schema,
			})
			require.NoError(t, err)

			// A newer writer takes the row lock and does not commit yet.
			freshTx, err := bundle.exec.Begin(ctx)
			require.NoError(t, err)
			defer freshTx.Rollback(ctx)
			_, err = freshTx.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "cursor-race", NextRunAt: freshNextRunAt, UpdatedAt: now.Add(time.Minute)}},
				Schema: bundle.schema,
			})
			require.NoError(t, err)

			// An older writer queues up behind it on a second connection.
			staleTx, err := bundle.exec.Begin(ctx)
			require.NoError(t, err)
			defer staleTx.Rollback(ctx)
			applicationName := fmt.Sprintf("river-periodic-job-%d", time.Now().UnixNano())
			require.NoError(t, staleTx.Exec(ctx, "SELECT set_config('application_name', $1, true)", applicationName))

			upsertDone := make(chan error, 1)
			go func() {
				_, err := staleTx.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
					Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "cursor-race", NextRunAt: now.Add(time.Second), UpdatedAt: now.Add(2 * time.Minute)}},
					Schema: bundle.schema,
				})
				upsertDone <- err
			}()

			waitForLockWaiter(ctx, t, bundle.exec, applicationName)

			require.NoError(t, freshTx.Commit(ctx))
			require.NoError(t, riversharedtest.WaitOrTimeout(t, upsertDone))
			require.NoError(t, staleTx.Commit(ctx))

			periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
			require.NoError(t, err)
			require.Len(t, periodicJobs, 1)

			return bundle, periodicJobs[0].NextRunAt, periodicJobs[0].UpdatedAt
		}

		t.Run("StaleWriteCannotRegressCursor", func(t *testing.T) {
			t.Parallel()

			bundle, finalNextRunAt, finalUpdatedAt := runStaleWriteRace(t)

			// The stale writer still advances updated_at, but its older cursor
			// cannot replace the value committed by the fresh writer.
			requireTimesEqual(t, bundle.driver, now.Add(time.Hour), finalNextRunAt)
			requireTimesEqual(t, bundle.driver, now.Add(2*time.Minute), finalUpdatedAt)
		})
	})

	t.Run("UpsertManyDuplicateIDInSingleBatchIsAtomic", func(t *testing.T) {
		t.Parallel()

		bundle := setupWithSchema(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		seedNextRunAt := now.Add(time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "dup-original", NextRunAt: seedNextRunAt, UpdatedAt: now}},
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		// TEST_STATUS: DISPUTED
		//
		// Pins today's behavior: a batch carrying the same ID twice fails with
		// Postgres' "ON CONFLICT DO UPDATE command cannot affect row a second
		// time", while leaving every other row in the statement unapplied.
		//
		// Why suspicious: driver params validate nil entries but say nothing
		// about duplicate IDs, so callers discover the mistake as a raw database
		// error instead of an early, descriptive validation failure; and it is
		// arguable that later entries within one batch should simply win, the
		// way they do across sequential statements.
		//
		// Implementation: arrays are built one-to-one from Jobs behind only a
		// nil check (riverdriver/riverpgxv5/river_pgx_v5_driver.go:913-927), and
		// unnested straight into INSERT ... ON CONFLICT without dedupe
		// (riverdriver/riverpgxv5/internal/dbsqlc/river_periodic_job.sql:32-50).
		//
		// Adjudication options:
		//  1. Accept and document: duplicate IDs within a batch are caller error,
		//     reported verbatim by the database.
		//  2. Validate duplicates alongside nils today and return a descriptive
		//     error before any SQL runs (statement atomicity still asserted here).
		//  3. Dedupe inside the query so the last entry per ID wins within a
		//     batch, matching cross-statement last-write-wins.

		results, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs: []*riverdriver.PeriodicJobUpsertParams{
				{ID: "dup-original", NextRunAt: now.Add(2 * time.Hour), UpdatedAt: now.Add(time.Minute)},
				{ID: "dup-other", NextRunAt: now.Add(3 * time.Hour), UpdatedAt: now.Add(time.Minute)},
				{ID: "dup-original", NextRunAt: now.Add(4 * time.Hour), UpdatedAt: now.Add(2 * time.Minute)},
			},
			Schema: bundle.schema,
		})
		require.Error(t, err)
		require.ErrorContains(t, err, "ON CONFLICT DO UPDATE")
		require.Empty(t, results)

		// Statement-level atomicity: neither the conflict update, nor the other
		// IDs in the same failed statement, left anything behind.
		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, "dup-original", periodicJobs[0].ID)
		requireTimesEqual(t, bundle.driver, seedNextRunAt, periodicJobs[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, now, periodicJobs[0].UpdatedAt)
	})

	t.Run("UpsertManyEmptyJobsBatchIsNoOp", func(t *testing.T) {
		t.Parallel()

		bundle := setupWithSchema(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		now := time.Now().UTC().Truncate(time.Microsecond)
		untouchedNextRunAt := now.Add(time.Hour)
		_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: "untouched", NextRunAt: untouchedNextRunAt, UpdatedAt: now}},
			Schema: bundle.schema,
		})
		require.NoError(t, err)

		results, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   nil,
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Empty(t, results)

		results, err = bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs:   []*riverdriver.PeriodicJobUpsertParams{},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Empty(t, results)

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Len(t, periodicJobs, 1)
		require.Equal(t, "untouched", periodicJobs[0].ID)
		requireTimesEqual(t, bundle.driver, untouchedNextRunAt, periodicJobs[0].NextRunAt)
		requireTimesEqual(t, bundle.driver, now, periodicJobs[0].UpdatedAt)
	})

	t.Run("UpsertManyRuntimeIDLengthBoundaryBehavior", func(t *testing.T) {
		t.Parallel()

		bundle := setupWithSchema(t)
		if bundle.driver.DatabaseName() == riverdriver.DatabaseNameSQLite {
			t.Skip("SQLite does not support durable periodic jobs")
		}

		// Two different standards apply to periodic job IDs. Client-side, the
		// enqueuer rejects configured IDs of 128 bytes or more (plus a character
		// class regex) before anything reaches the database
		// (internal/maintenance/periodic_job_enqueuer.go:68-76). Database-side,
		// the CHECK constraint accepts any non-empty id under 512 characters
		// (riverdriver/riverpgxv5/internal/dbsqlc/river_periodic_job.sql:6-8),
		// so lengths 128..511 are writable through the driver yet unreachable
		// through normal client configuration. Postgres also counts characters
		// where Go counts bytes, so multi-byte IDs diverge further than these
		// fixed lengths suggest.

		now := time.Now().UTC().Truncate(time.Microsecond)

		idLength1 := strings.Repeat("x", 1)
		idLength129 := strings.Repeat("x", 129)
		idLength511 := strings.Repeat("x", 511)
		validNextRunAtByID := map[string]time.Time{
			idLength1:   now.Add(time.Hour),
			idLength129: now.Add(2 * time.Hour),
			idLength511: now.Add(3 * time.Hour),
		}

		inserted, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
			Jobs: []*riverdriver.PeriodicJobUpsertParams{
				{ID: idLength1, NextRunAt: validNextRunAtByID[idLength1], UpdatedAt: now},
				{ID: idLength129, NextRunAt: validNextRunAtByID[idLength129], UpdatedAt: now},
				{ID: idLength511, NextRunAt: validNextRunAtByID[idLength511], UpdatedAt: now},
			},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, inserted, 3)
		for _, periodicJob := range inserted {
			requireTimesEqual(t, bundle.driver, validNextRunAtByID[periodicJob.ID], periodicJob.NextRunAt)
		}

		for _, id := range []string{strings.Repeat("x", 512), ""} {
			_, err := bundle.exec.PeriodicJobUpsertMany(ctx, &riverdriver.PeriodicJobUpsertManyParams{
				Jobs:   []*riverdriver.PeriodicJobUpsertParams{{ID: id, NextRunAt: now.Add(4 * time.Hour), UpdatedAt: now}},
				Schema: bundle.schema,
			})
			require.Error(t, err, "expected CHECK violation for ID %q", id)
			require.ErrorContains(t, err, "river_periodic_job_id_length")
		}

		periodicJobs, err := bundle.exec.PeriodicJobGetAll(ctx, &riverdriver.PeriodicJobGetAllParams{Schema: bundle.schema})
		require.NoError(t, err)
		ids := make([]string, len(periodicJobs))
		for i, periodicJob := range periodicJobs {
			ids[i] = periodicJob.ID
		}
		require.Equal(t, []string{idLength1, idLength129, idLength511}, ids)
	})
}

// waitForLockWaiter waits until the session tagged with applicationName shows
// up in pg_stat_activity waiting on a lock, proving genuine contention between
// independent transactions rather than a fast-path race. Only meaningful on
// Postgres-backed drivers; callers skip SQLite beforehand.
func waitForLockWaiter(ctx context.Context, t *testing.T, exec riverdriver.Executor, applicationName string) {
	t.Helper()

	require.Eventually(t, func() bool {
		var blockedSessions int
		err := exec.QueryRow(ctx, `
SELECT count(*)
FROM pg_stat_activity
WHERE application_name = $1
    AND wait_event_type = 'Lock'`, applicationName).Scan(&blockedSessions)
		return err == nil && blockedSessions == 1
	}, riversharedtest.WaitTimeout(), 10*time.Millisecond)
}
