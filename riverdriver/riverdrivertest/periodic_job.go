package riverdrivertest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivertype"
)

func exercisePeriodicJob[TTx any](ctx context.Context, t *testing.T, executorWithTx func(ctx context.Context, t *testing.T) (riverdriver.Executor, riverdriver.Driver[TTx])) {
	t.Helper()

	type testBundle struct {
		driver riverdriver.Driver[TTx]
		exec   riverdriver.Executor
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		exec, driver := executorWithTx(ctx, t)
		return &testBundle{driver: driver, exec: exec}
	}

	upsert := func(t *testing.T, bundle *testBundle, id string, nextRunAt time.Time, paused bool) *rivertype.DurablePeriodicJob {
		t.Helper()

		cronExpression := "*/5 * * * *"
		job, err := bundle.exec.PeriodicJobUpsert(ctx, &riverdriver.PeriodicJobUpsertParams{
			Args:              []byte(`{"message":"hello"}`),
			CronExpression:    &cronExpression,
			CronTimezone:      "UTC",
			ID:                id,
			Kind:              "periodic_test",
			MaxAttempts:       7,
			NextRunAt:         nextRunAt,
			NotificationTopic: "river_periodic",
			Now:               nextRunAt.Add(-time.Hour),
			Paused:            paused,
			Priority:          2,
			Queue:             "periodic_queue",
			Tags:              []string{"periodic-tag"},
		})
		require.NoError(t, err)
		return job
	}

	t.Run("PeriodicJobCommitDue", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		now := time.Now().UTC().Truncate(bundle.driver.TimePrecision())
		deleted := upsert(t, bundle, "commit_delete", now, false)
		paused := upsert(t, bundle, "commit_pause", now, false)
		updated := upsert(t, bundle, "commit_update", now, false)
		nextRunAt := now.Add(time.Hour)
		updatedAt := now.Add(time.Minute)

		result, err := bundle.exec.PeriodicJobCommitDue(ctx, &riverdriver.PeriodicJobCommitDueParams{
			DeleteIDs: []string{deleted.ID},
			PauseIDs:  []string{paused.ID},
			UpdatedAt: updatedAt,
			Updates: []riverdriver.PeriodicJobCommitDueUpdate{
				{ID: updated.ID, NextRunAt: nextRunAt},
			},
		})
		require.NoError(t, err)
		require.Equal(t, &riverdriver.PeriodicJobCommitDueResult{
			NumDeleted: 1,
			NumPaused:  1,
			NumUpdated: 1,
		}, result)

		_, err = bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: deleted.ID})
		require.ErrorIs(t, err, rivertype.ErrNotFound)

		pausedAfterCommit, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: paused.ID})
		require.NoError(t, err)
		require.NotNil(t, pausedAfterCommit.PausedAt)
		require.WithinDuration(t, updatedAt, *pausedAfterCommit.PausedAt, bundle.driver.TimePrecision())

		updatedAfterCommit, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: updated.ID})
		require.NoError(t, err)
		require.WithinDuration(t, nextRunAt, updatedAfterCommit.NextRunAt, bundle.driver.TimePrecision())

		deleteOnly := upsert(t, bundle, "commit_delete_only", now, false)
		result, err = bundle.exec.PeriodicJobCommitDue(ctx, &riverdriver.PeriodicJobCommitDueParams{
			DeleteIDs: []string{deleteOnly.ID},
			UpdatedAt: updatedAt,
		})
		require.NoError(t, err)
		require.Equal(t, &riverdriver.PeriodicJobCommitDueResult{NumDeleted: 1}, result)

		result, err = bundle.exec.PeriodicJobCommitDue(ctx, &riverdriver.PeriodicJobCommitDueParams{UpdatedAt: updatedAt})
		require.NoError(t, err)
		require.Equal(t, &riverdriver.PeriodicJobCommitDueResult{}, result)
	})

	t.Run("PeriodicJobDelete", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		job := upsert(t, bundle, "delete_me", time.Now().UTC(), false)

		deleted, err := bundle.exec.PeriodicJobDelete(ctx, &riverdriver.PeriodicJobDeleteParams{
			ID:                job.ID,
			NotificationTopic: "river_periodic",
		})
		require.NoError(t, err)
		require.Equal(t, job.ID, deleted.ID)

		_, err = bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: job.ID})
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("PeriodicJobGetDue", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		now := time.Now().UTC()
		_ = upsert(t, bundle, "due_b", now.Add(-time.Minute), false)
		_ = upsert(t, bundle, "due_a", now.Add(-time.Minute), false)
		_ = upsert(t, bundle, "future", now.Add(time.Hour), false)
		_ = upsert(t, bundle, "paused", now.Add(-time.Hour), true)

		jobs, err := bundle.exec.PeriodicJobGetDue(ctx, &riverdriver.PeriodicJobGetDueParams{Max: 1, Now: now})
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		require.Equal(t, "due_a", jobs[0].ID)
	})

	t.Run("PeriodicJobListAndGet", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		now := time.Now().UTC().Truncate(bundle.driver.TimePrecision())
		inserted := upsert(t, bundle, "list_b", now.Add(time.Minute), false)
		_ = upsert(t, bundle, "list_a", now.Add(2*time.Minute), true)

		require.JSONEq(t, `{"message":"hello"}`, string(inserted.Args))
		require.NotNil(t, inserted.CronExpression)
		require.Equal(t, "*/5 * * * *", *inserted.CronExpression)
		require.Equal(t, "UTC", inserted.CronTimezone)
		require.Equal(t, "periodic_test", inserted.Kind)
		require.Equal(t, 7, inserted.MaxAttempts)
		require.WithinDuration(t, now.Add(time.Minute), inserted.NextRunAt, bundle.driver.TimePrecision())
		require.Nil(t, inserted.PausedAt)
		require.Equal(t, 2, inserted.Priority)
		require.Equal(t, "periodic_queue", inserted.Queue)
		require.Equal(t, []string{"periodic-tag"}, inserted.Tags)

		fetched, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: inserted.ID})
		require.NoError(t, err)
		require.Equal(t, inserted.ID, fetched.ID)

		jobs, err := bundle.exec.PeriodicJobList(ctx, &riverdriver.PeriodicJobListParams{Max: 1})
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		require.Equal(t, "list_a", jobs[0].ID)
		require.NotNil(t, jobs[0].PausedAt)
	})

	t.Run("PeriodicJobUpsertPreservesCreatedAtAndChangesPauseState", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		now := time.Now().UTC().Truncate(bundle.driver.TimePrecision())
		inserted := upsert(t, bundle, "upsert_pause", now, false)
		paused := upsert(t, bundle, inserted.ID, now.Add(time.Hour), true)
		require.Equal(t, inserted.CreatedAt, paused.CreatedAt)
		require.NotNil(t, paused.PausedAt)

		resumed := upsert(t, bundle, inserted.ID, now.Add(2*time.Hour), false)
		require.Nil(t, resumed.PausedAt)
	})
}
