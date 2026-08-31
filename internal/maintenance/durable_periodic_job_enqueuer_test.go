package maintenance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/durableperiodic"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivertype"
)

func TestDurablePeriodicJobEnqueuer(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		exec   riverdriver.Executor
		now    time.Time
		schema string
	}

	setup := func(t *testing.T) (*DurablePeriodicJobEnqueuer, *testBundle) {
		t.Helper()

		var (
			archetype = riversharedtest.BaseServiceArchetype(t)
			dbPool    = riversharedtest.DBPool(ctx, t)
			driver    = riverpgxv5.New(dbPool)
			exec      = driver.GetExecutor()
			now       = archetype.Time.StubNow(time.Now().UTC())
			schema    = riverdbtest.TestSchema(ctx, t, driver, nil)
		)

		bundle := &testBundle{exec: exec, now: now, schema: schema}
		svc := NewDurablePeriodicJobEnqueuer(archetype, &DurablePeriodicJobEnqueuerConfig{
			Insert: func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
				_, err := tx.JobInsertFastMany(ctx, &riverdriver.JobInsertFastManyParams{
					Jobs: sliceutil.Map(insertParams, func(params *rivertype.JobInsertParams) *riverdriver.JobInsertFastParams {
						return (*riverdriver.JobInsertFastParams)(params)
					}),
					Schema: schema,
				})
				return nil, err
			},
			PollInterval: time.Minute,
			Schema:       schema,
		}, exec)
		svc.StaggerStartupDisable(true)
		svc.TestSignals.Init(t)
		t.Cleanup(svc.Stop)

		return svc, bundle
	}

	upsert := func(t *testing.T, bundle *testBundle, id string, cronExpression *string, cronTimezone string, nextRunAt time.Time) *rivertype.DurablePeriodicJob {
		t.Helper()

		job, err := bundle.exec.PeriodicJobUpsert(ctx, &riverdriver.PeriodicJobUpsertParams{
			Args:              []byte("{}"),
			CronExpression:    cronExpression,
			CronTimezone:      cronTimezone,
			ID:                id,
			Kind:              "durable_periodic_test",
			MaxAttempts:       5,
			NextRunAt:         nextRunAt,
			NotificationTopic: "river_periodic",
			Now:               bundle.now.Add(-2 * time.Hour),
			Priority:          1,
			Queue:             "default",
			Schema:            bundle.schema,
			Tags:              []string{},
		})
		require.NoError(t, err)
		return job
	}

	t.Run("ContinuesPastInvalidFullBatch", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		svc.Logger = slog.New(slog.DiscardHandler)
		invalidCronExpression := "* * * * *"
		for i := range durablePeriodicJobBatchSize {
			upsert(t, bundle, fmt.Sprintf("invalid_%03d", i), &invalidCronExpression, "Mars/Olympus", bundle.now.Add(-2*time.Hour))
		}
		valid := upsert(t, bundle, "valid_after_invalid", nil, "UTC", bundle.now.Add(-time.Hour))

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, numInserted)

		for i := range durablePeriodicJobBatchSize {
			invalid, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{
				ID:     fmt.Sprintf("invalid_%03d", i),
				Schema: bundle.schema,
			})
			require.NoError(t, err)
			require.NotNil(t, invalid.PausedAt)
		}
		_, err = bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: valid.ID, Schema: bundle.schema})
		require.ErrorIs(t, err, rivertype.ErrNotFound)

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, 1)
	})

	t.Run("DrainsMoreThanOneBatchBeforePolling", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		for i := range 250 {
			upsert(t, bundle, fmt.Sprintf("batch_%03d", i), nil, "UTC", bundle.now.Add(-time.Hour))
		}

		require.NoError(t, svc.Start(ctx))
		require.Equal(t, durablePeriodicJobBatchSize, svc.TestSignals.InsertedBatch.WaitOrTimeout())
		require.Equal(t, durablePeriodicJobBatchSize, svc.TestSignals.InsertedBatch.WaitOrTimeout())
		require.Equal(t, 50, svc.TestSignals.InsertedBatch.WaitOrTimeout())

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, 250)
	})

	t.Run("InsertFailureRollsBackBatch", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		insertFunc := svc.Config.Insert
		insertErr := errors.New("insert failed after write")
		svc.Config.Insert = func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			if _, err := insertFunc(ctx, tx, insertParams); err != nil {
				return nil, err
			}
			return nil, insertErr
		}
		periodicJob := upsert(t, bundle, "rollback", nil, "UTC", bundle.now.Add(-time.Hour))

		_, err := svc.runOnce(ctx)
		require.ErrorIs(t, err, insertErr)

		persistedPeriodicJob, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{
			ID:     periodicJob.ID,
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Equal(t, periodicJob.NextRunAt, persistedPeriodicJob.NextRunAt)

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Empty(t, jobs)
	})

	t.Run("RunBatchUsesTimeout", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		var hasDeadline bool
		svc.Config.Insert = func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			_, hasDeadline = ctx.Deadline()
			return nil, nil
		}
		upsert(t, bundle, "timeout", nil, "UTC", bundle.now.Add(-time.Hour))

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, numInserted)
		require.True(t, hasDeadline)
	})

	t.Run("SchedulesRecurringJobAndAdvancesNextRunAt", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		cronExpression := "0 * * * *"
		periodicJob := upsert(t, bundle, "recurring", &cronExpression, "Asia/Shanghai", bundle.now.Add(-time.Hour))
		expectedNextRunAt, err := durableperiodic.Next(cronExpression, periodicJob.CronTimezone, bundle.now)
		require.NoError(t, err)

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, numInserted)

		updatedPeriodicJob, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{
			ID:     periodicJob.ID,
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Equal(t, expectedNextRunAt.UTC(), updatedPeriodicJob.NextRunAt)
	})
}
