package maintenance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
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

	t.Run("ConcurrentEnqueuersDoNotDuplicateCronOccurrence", func(t *testing.T) {
		t.Parallel()

		firstSvc, bundle := setup(t)
		secondSvc := NewDurablePeriodicJobEnqueuer(&firstSvc.Archetype, firstSvc.Config, bundle.exec)
		cronExpression := "0 * * * *"
		periodicJob := upsert(t, bundle, "concurrent_recurring", &cronExpression, "UTC", bundle.now.Add(-time.Hour))

		type runResult struct {
			err         error
			numInserted int
		}
		resultChan := make(chan runResult, 2)
		var wg sync.WaitGroup
		for _, svc := range []*DurablePeriodicJobEnqueuer{firstSvc, secondSvc} {
			wg.Go(func() {
				numInserted, err := svc.runOnce(ctx)
				resultChan <- runResult{err: err, numInserted: numInserted}
			})
		}
		wg.Wait()
		close(resultChan)

		var totalInserted int
		for result := range resultChan {
			require.NoError(t, result.err)
			totalInserted += result.numInserted
		}
		require.Equal(t, 1, totalInserted)

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, 1)

		updated, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: periodicJob.ID, Schema: bundle.schema})
		require.NoError(t, err)
		require.True(t, updated.NextRunAt.After(bundle.now))
	})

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

	t.Run("ContinuesPastUndecodableFullBatch", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		svc.Logger = slog.New(slog.DiscardHandler)
		svc.Config.JobArgsDecodeFunc = func(kind string, _ []byte) (rivertype.JobArgs, bool, error) {
			if kind == "durable_periodic_test" {
				return nil, false, errors.New("incompatible args")
			}
			return nil, false, nil
		}
		for i := range durablePeriodicJobBatchSize {
			upsert(t, bundle, fmt.Sprintf("undecodable_%03d", i), nil, "UTC", bundle.now.Add(-2*time.Hour))
		}
		valid, err := bundle.exec.PeriodicJobUpsert(ctx, &riverdriver.PeriodicJobUpsertParams{
			Args:              []byte(`{"name":"valid"}`),
			CronTimezone:      "UTC",
			ID:                "valid_after_undecodable",
			Kind:              "unregistered_kind",
			MaxAttempts:       5,
			NextRunAt:         bundle.now.Add(-time.Hour),
			NotificationTopic: "river_periodic",
			Now:               bundle.now,
			Priority:          1,
			Queue:             "default",
			Schema:            bundle.schema,
			Tags:              []string{},
		})
		require.NoError(t, err)

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, numInserted)

		for i := range durablePeriodicJobBatchSize {
			invalid, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{
				ID:     fmt.Sprintf("undecodable_%03d", i),
				Schema: bundle.schema,
			})
			require.NoError(t, err)
			require.NotNil(t, invalid.PausedAt)
		}
		_, err = bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: valid.ID, Schema: bundle.schema})
		require.ErrorIs(t, err, rivertype.ErrNotFound)

		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test", "unregistered_kind"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		require.Equal(t, valid.Kind, jobs[0].Kind)
		require.JSONEq(t, string(valid.Args), string(jobs[0].EncodedArgs))
	})

	t.Run("DecodeFailurePausesAndCanBeResumed", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		decodeErr := errors.New("decode failed")
		svc.Config.JobArgsDecodeFunc = func(string, []byte) (rivertype.JobArgs, bool, error) {
			return nil, false, decodeErr
		}
		first := upsert(t, bundle, "decode_failure_a", nil, "UTC", bundle.now.Add(-time.Hour))
		cronExpression := "* * * * *"
		second := upsert(t, bundle, "decode_failure_b", &cronExpression, "UTC", bundle.now.Add(-time.Hour))

		res, err := svc.runBatch(ctx)
		require.NoError(t, err)
		require.Equal(t, 2, res.numFetched)
		require.Zero(t, res.numInserted)
		require.Len(t, res.invalidSchedules, 2)
		for _, invalidSchedule := range res.invalidSchedules {
			require.ErrorIs(t, invalidSchedule.err, decodeErr)
		}

		for _, periodicJob := range []*rivertype.DurablePeriodicJob{first, second} {
			paused, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: periodicJob.ID, Schema: bundle.schema})
			require.NoError(t, err)
			require.NotNil(t, paused.PausedAt)
			require.Equal(t, periodicJob.NextRunAt, paused.NextRunAt)
			require.JSONEq(t, string(periodicJob.Args), string(paused.Args))
		}
		jobs, err := bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Empty(t, jobs)

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Zero(t, numInserted)

		// A compatible decoder alone does not resume paused schedules.
		svc.Config.JobArgsDecodeFunc = nil
		numInserted, err = svc.runOnce(ctx)
		require.NoError(t, err)
		require.Zero(t, numInserted)

		for _, periodicJob := range []*rivertype.DurablePeriodicJob{first, second} {
			upsert(t, bundle, periodicJob.ID, periodicJob.CronExpression, periodicJob.CronTimezone, periodicJob.NextRunAt)
		}
		numInserted, err = svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 2, numInserted)

		jobs, err = bundle.exec.JobGetByKindMany(ctx, &riverdriver.JobGetByKindManyParams{
			Kind:   []string{"durable_periodic_test"},
			Schema: bundle.schema,
		})
		require.NoError(t, err)
		require.Len(t, jobs, 2)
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

	t.Run("InvalidScheduleVariantsArePausedWithoutBlockingValidJobs", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		svc.Logger = slog.New(slog.DiscardHandler)
		invalidExpressions := []string{"bad cron", "0 0 31 2 *", "*/0 * * * *"}
		for i, expression := range invalidExpressions {
			upsert(t, bundle, fmt.Sprintf("invalid_variant_%02d", i), &expression, "UTC", bundle.now.Add(-time.Hour))
		}
		invalidTimezoneExpression := "* * * * *"
		upsert(t, bundle, "invalid_variant_timezone", &invalidTimezoneExpression, "Mars/Olympus", bundle.now.Add(-time.Hour))
		valid := upsert(t, bundle, "valid_with_invalid_variants", nil, "UTC", bundle.now.Add(-time.Hour))

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, numInserted)

		for _, id := range []string{"invalid_variant_00", "invalid_variant_01", "invalid_variant_02", "invalid_variant_timezone"} {
			periodicJob, err := bundle.exec.PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: id, Schema: bundle.schema})
			require.NoError(t, err)
			require.NotNil(t, periodicJob.PausedAt)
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

	t.Run("PreservesEveryInsertedJobField", func(t *testing.T) {
		t.Parallel()

		svc, bundle := setup(t)
		var captured []*rivertype.JobInsertParams
		svc.Config.Insert = func(_ context.Context, _ riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			captured = insertParams
			return nil, nil
		}
		_, err := bundle.exec.PeriodicJobUpsert(ctx, &riverdriver.PeriodicJobUpsertParams{
			Args:              []byte(`{"name":"preserved"}`),
			CronTimezone:      "UTC",
			ID:                "preserve_fields",
			Kind:              "preserve_kind",
			MaxAttempts:       13,
			NextRunAt:         bundle.now.Add(-time.Hour),
			NotificationTopic: "river_periodic",
			Now:               bundle.now.Add(-2 * time.Hour),
			Priority:          4,
			Queue:             "preserve_queue",
			Schema:            bundle.schema,
			Tags:              []string{"preserve", "all"},
		})
		require.NoError(t, err)

		numInserted, err := svc.runOnce(ctx)
		require.NoError(t, err)
		require.Equal(t, 1, numInserted)
		require.Len(t, captured, 1)
		insertParams := captured[0]
		require.JSONEq(t, `{"name":"preserved"}`, string(insertParams.EncodedArgs))
		require.Equal(t, "preserve_kind", insertParams.Args.Kind())
		require.Equal(t, "preserve_kind", insertParams.Kind)
		require.Equal(t, 13, insertParams.MaxAttempts)
		require.JSONEq(t, `{"periodic":true,"river:periodic_job_id":"preserve_fields"}`, string(insertParams.Metadata))
		require.Equal(t, 4, insertParams.Priority)
		require.Equal(t, "preserve_queue", insertParams.Queue)
		require.Equal(t, bundle.now.Add(-time.Hour), *insertParams.ScheduledAt)
		require.Equal(t, rivertype.JobStateAvailable, insertParams.State)
		require.Equal(t, []string{"preserve", "all"}, insertParams.Tags)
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
