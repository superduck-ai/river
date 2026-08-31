package river

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivertype"
)

func TestClient_DurablePeriodicJob(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	type testBundle struct {
		client *Client[pgx.Tx]
		driver *riverpgxv5.Driver
		schema string
	}

	setup := func(t *testing.T, enabled bool) *testBundle {
		t.Helper()

		dbPool := riversharedtest.DBPool(ctx, t)
		driver := riverpgxv5.New(dbPool)
		schema := riverdbtest.TestSchema(ctx, t, driver, nil)
		client, err := NewClient(driver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: enabled},
			Schema:              schema,
		})
		require.NoError(t, err)
		return &testBundle{client: client, driver: driver, schema: schema}
	}

	t.Run("AllFieldsRoundTripAndUpsertReplacesSpecification", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		firstRunAt := time.Now().UTC().Add(time.Hour).Truncate(time.Microsecond)
		inserted, err := bundle.client.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			Args:        []byte(`{"name":"first"}`),
			ID:          "all_fields",
			Kind:        "first_kind",
			MaxAttempts: 17,
			Priority:    4,
			Queue:       "durable_queue",
			Schedule: &DurablePeriodicJobSchedule{
				CronExpression: "15 * * * *",
				CronTimezone:   "Asia/Kathmandu",
				NextRunAt:      firstRunAt,
			},
			Tags: []string{"alpha", "beta"},
		})
		require.NoError(t, err)
		require.JSONEq(t, `{"name":"first"}`, string(inserted.Args))
		require.NotNil(t, inserted.CronExpression)
		require.Equal(t, "15 * * * *", *inserted.CronExpression)
		require.Equal(t, "Asia/Kathmandu", inserted.CronTimezone)
		require.Equal(t, "first_kind", inserted.Kind)
		require.Equal(t, 17, inserted.MaxAttempts)
		require.Equal(t, firstRunAt, inserted.NextRunAt)
		require.Nil(t, inserted.PausedAt)
		require.Equal(t, 4, inserted.Priority)
		require.Equal(t, "durable_queue", inserted.Queue)
		require.Equal(t, []string{"alpha", "beta"}, inserted.Tags)

		secondRunAt := firstRunAt.Add(time.Hour)
		updated, err := bundle.client.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			Args:   []byte(`{"name":"second"}`),
			ID:     inserted.ID,
			Kind:   "second_kind",
			Paused: true,
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: secondRunAt,
			},
		})
		require.NoError(t, err)
		require.Equal(t, inserted.CreatedAt, updated.CreatedAt)
		require.True(t, updated.UpdatedAt.Equal(inserted.UpdatedAt) || updated.UpdatedAt.After(inserted.UpdatedAt))
		require.JSONEq(t, `{"name":"second"}`, string(updated.Args))
		require.Nil(t, updated.CronExpression)
		require.Equal(t, "UTC", updated.CronTimezone)
		require.Equal(t, "second_kind", updated.Kind)
		require.Equal(t, MaxAttemptsDefault, updated.MaxAttempts)
		require.Equal(t, secondRunAt, updated.NextRunAt)
		require.NotNil(t, updated.PausedAt)
		require.Equal(t, PriorityDefault, updated.Priority)
		require.Equal(t, QueueDefault, updated.Queue)
		require.Empty(t, updated.Tags)
	})

	t.Run("CRUDAndDefaults", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		nextRunAt := time.Now().UTC().Add(time.Hour)
		inserted, err := bundle.client.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:       "durable_crud",
			Kind:     "durable_kind",
			Schedule: &DurablePeriodicJobSchedule{NextRunAt: nextRunAt},
		})
		require.NoError(t, err)
		require.JSONEq(t, `{}`, string(inserted.Args))
		require.Nil(t, inserted.CronExpression)
		require.Equal(t, "UTC", inserted.CronTimezone)
		require.Equal(t, MaxAttemptsDefault, inserted.MaxAttempts)
		require.Equal(t, PriorityDefault, inserted.Priority)
		require.Equal(t, QueueDefault, inserted.Queue)

		fetched, err := bundle.client.DurablePeriodicJobGet(ctx, inserted.ID)
		require.NoError(t, err)
		require.Equal(t, inserted.ID, fetched.ID)

		listed, err := bundle.client.DurablePeriodicJobList(ctx, nil)
		require.NoError(t, err)
		require.Len(t, listed, 1)

		deleted, err := bundle.client.DurablePeriodicJobDelete(ctx, inserted.ID)
		require.NoError(t, err)
		require.Equal(t, inserted.ID, deleted.ID)
		_, err = bundle.client.DurablePeriodicJobGet(ctx, inserted.ID)
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("CronComputesNextOccurrence", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		before := time.Now().UTC()
		job, err := bundle.client.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:   "durable_cron",
			Kind: "durable_kind",
			Schedule: &DurablePeriodicJobSchedule{
				CronExpression: "*/5 * * * *",
				CronTimezone:   "Asia/Shanghai",
			},
		})
		require.NoError(t, err)
		require.True(t, job.NextRunAt.After(before))
		require.Equal(t, 0, job.NextRunAt.Minute()%5)
		require.Equal(t, "Asia/Shanghai", job.CronTimezone)
	})

	t.Run("Disabled", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, false)
		_, err := bundle.client.DurablePeriodicJobDelete(ctx, "disabled")
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobDeleteTx(ctx, nil, "disabled")
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobGet(ctx, "disabled")
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobGetTx(ctx, nil, "disabled")
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobList(ctx, nil)
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobListTx(ctx, nil, nil)
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobUpsert(ctx, nil)
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
		_, err = bundle.client.DurablePeriodicJobUpsertTx(ctx, nil, nil)
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)

		var nilClient *Client[pgx.Tx]
		_, err = nilClient.DurablePeriodicJobList(ctx, nil)
		require.ErrorIs(t, err, ErrDurablePeriodicJobsDisabled)
	})

	t.Run("ListMaxOrderingAndValidation", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		for _, id := range []string{"list_c", "list_a", "list_b"} {
			_, err := bundle.client.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
				ID:       id,
				Kind:     "list_kind",
				Paused:   id == "list_b",
				Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(time.Hour)},
			})
			require.NoError(t, err)
		}

		listed, err := bundle.client.DurablePeriodicJobList(ctx, &DurablePeriodicJobListOpts{Max: 2})
		require.NoError(t, err)
		require.Len(t, listed, 2)
		require.Equal(t, "list_a", listed[0].ID)
		require.Equal(t, "list_b", listed[1].ID)
		require.NotNil(t, listed[1].PausedAt)

		_, err = bundle.client.DurablePeriodicJobList(ctx, &DurablePeriodicJobListOpts{Max: -1})
		require.EqualError(t, err, "DurablePeriodicJobListOpts.Max cannot be negative")
	})

	t.Run("MutationsNotify", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		listener := bundle.driver.GetListener(&riverdriver.GetListenenerParams{Schema: bundle.schema})
		require.NoError(t, listener.Connect(ctx))
		t.Cleanup(func() { require.NoError(t, listener.Close(ctx)) })
		require.NoError(t, listener.Listen(ctx, string(notifier.NotificationTopicPeriodicJob)))

		waitForNotification := func() {
			t.Helper()

			notificationCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()

			notification, err := listener.WaitForNotification(notificationCtx)
			require.NoError(t, err)
			require.Equal(t, string(notifier.NotificationTopicPeriodicJob), notification.Topic)
		}
		requireNoNotification := func() {
			t.Helper()

			notificationCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()

			_, err := listener.WaitForNotification(notificationCtx)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}

		_, err := bundle.client.DurablePeriodicJobDelete(ctx, "does_not_exist")
		require.ErrorIs(t, err, rivertype.ErrNotFound)
		requireNoNotification()

		opts := &DurablePeriodicJobUpsertOpts{
			ID:       "durable_notify",
			Kind:     "durable_kind",
			Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(time.Hour)},
		}
		_, err = bundle.client.DurablePeriodicJobUpsert(ctx, opts)
		require.NoError(t, err)
		waitForNotification()

		opts.Paused = true
		opts.Schedule.NextRunAt = opts.Schedule.NextRunAt.Add(time.Hour)
		_, err = bundle.client.DurablePeriodicJobUpsert(ctx, opts)
		require.NoError(t, err)
		waitForNotification()

		_, err = bundle.client.DurablePeriodicJobDelete(ctx, opts.ID)
		require.NoError(t, err)
		waitForNotification()

		opts.ID = "durable_internal_commit_no_notify"
		opts.Paused = false
		_, err = bundle.client.DurablePeriodicJobUpsert(ctx, opts)
		require.NoError(t, err)
		waitForNotification()

		commitResult, err := bundle.client.driver.GetExecutor().PeriodicJobCommitDue(ctx, &riverdriver.PeriodicJobCommitDueParams{
			DeleteIDs: []string{opts.ID},
			Schema:    bundle.schema,
			UpdatedAt: time.Now().UTC(),
		})
		require.NoError(t, err)
		require.Equal(t, 1, commitResult.NumDeleted)
		requireNoNotification()
	})

	t.Run("NoDatabasePool", func(t *testing.T) {
		t.Parallel()

		client, err := NewClient(riverpgxv5.New(nil), &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
		})
		require.NoError(t, err)
		_, err = client.DurablePeriodicJobDelete(ctx, "no_pool")
		require.ErrorIs(t, err, errNoDriverDBPool)
		_, err = client.DurablePeriodicJobGet(ctx, "no_pool")
		require.ErrorIs(t, err, errNoDriverDBPool)
		_, err = client.DurablePeriodicJobList(ctx, nil)
		require.ErrorIs(t, err, errNoDriverDBPool)
		_, err = client.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{})
		require.ErrorIs(t, err, errNoDriverDBPool)
	})

	t.Run("NotFound", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		_, err := bundle.client.DurablePeriodicJobDelete(ctx, "not_found")
		require.ErrorIs(t, err, rivertype.ErrNotFound)
		_, err = bundle.client.DurablePeriodicJobGet(ctx, "not_found")
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("TransactionCommitAndRollbackVisibility", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		dbPool := riversharedtest.DBPool(ctx, t)
		tx, err := dbPool.Begin(ctx)
		require.NoError(t, err)
		inserted, err := bundle.client.DurablePeriodicJobUpsertTx(ctx, tx, &DurablePeriodicJobUpsertOpts{
			ID:       "tx_visibility",
			Kind:     "tx_kind",
			Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(time.Hour)},
		})
		require.NoError(t, err)

		fetchedInTx, err := bundle.client.DurablePeriodicJobGetTx(ctx, tx, inserted.ID)
		require.NoError(t, err)
		require.Equal(t, inserted.ID, fetchedInTx.ID)
		_, err = bundle.client.DurablePeriodicJobGet(ctx, inserted.ID)
		require.ErrorIs(t, err, rivertype.ErrNotFound)
		require.NoError(t, tx.Commit(ctx))

		_, err = bundle.client.DurablePeriodicJobGet(ctx, inserted.ID)
		require.NoError(t, err)

		tx, err = dbPool.Begin(ctx)
		require.NoError(t, err)
		_, err = bundle.client.DurablePeriodicJobDeleteTx(ctx, tx, inserted.ID)
		require.NoError(t, err)
		_, err = bundle.client.DurablePeriodicJobGetTx(ctx, tx, inserted.ID)
		require.ErrorIs(t, err, rivertype.ErrNotFound)
		_, err = bundle.client.DurablePeriodicJobGet(ctx, inserted.ID)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(ctx))

		_, err = bundle.client.DurablePeriodicJobGet(ctx, inserted.ID)
		require.NoError(t, err)
	})

	t.Run("Validation", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t, true)
		testCases := []struct {
			name string
			opts *DurablePeriodicJobUpsertOpts
		}{
			{name: "IDInvalidCharacters", opts: &DurablePeriodicJobUpsertOpts{ID: "invalid id", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "IDTooLong", opts: &DurablePeriodicJobUpsertOpts{ID: strings.Repeat("a", 512), Kind: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "ImpossibleCron", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{CronExpression: "0 0 31 2 *"}}},
			{name: "InvalidArgs", opts: &DurablePeriodicJobUpsertOpts{Args: []byte("{"), ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "InvalidCron", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{CronExpression: "bad cron"}}},
			{name: "InvalidCronFieldCount", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{CronExpression: "* * * * * *"}}},
			{name: "InvalidCronRange", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{CronExpression: "61 * * * *"}}},
			{name: "InvalidCronStep", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{CronExpression: "*/0 * * * *"}}},
			{name: "InvalidKindCharacters", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "invalid kind", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "InvalidMaxAttempts", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", MaxAttempts: -1, Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "InvalidPriorityHigh", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Priority: 5, Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "InvalidPriorityLow", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Priority: -1, Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "InvalidQueue", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Queue: "invalid queue", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "InvalidTag", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}, Tags: []string{"invalid tag"}}},
			{name: "InvalidTimezone", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{CronExpression: "* * * * *", CronTimezone: "Mars/Olympus"}}},
			{name: "KindTooLong", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: strings.Repeat("a", 128), Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "MissingID", opts: &DurablePeriodicJobUpsertOpts{Kind: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "MissingKind", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "MissingSchedule", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid"}},
			{name: "MissingOneShotTime", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{}}},
			{name: "NilOpts", opts: nil},
			{name: "QueueTooLong", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Queue: strings.Repeat("a", 128), Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}}},
			{name: "TagTooLong", opts: &DurablePeriodicJobUpsertOpts{ID: "valid", Kind: "valid", Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now()}, Tags: []string{strings.Repeat("a", 256)}}},
		}
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				t.Parallel()

				_, err := bundle.client.DurablePeriodicJobUpsert(ctx, testCase.opts)
				require.Error(t, err)
			})
		}
	})
}

func TestClient_DurablePeriodicJobCreatedOnAnotherNode(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	var (
		dbPool = riversharedtest.DBPool(ctx, t)
		driver = riverpgxv5.New(dbPool)
		schema = riverdbtest.TestSchema(ctx, t, driver, nil)
	)

	workerConfig := newTestConfig(t, schema)
	workerConfig.DurablePeriodicJobs = DurablePeriodicJobsConfig{
		Enabled:      true,
		PollInterval: DurablePeriodicJobsPollIntervalMin,
	}
	insertArgsChan := make(chan JobArgs, 1)
	workerConfig.Hooks = []rivertype.Hook{HookInsertBeginFunc(func(ctx context.Context, params *rivertype.JobInsertParams) error {
		insertArgsChan <- params.Args
		return nil
	})}
	workerClient := newTestClient(t, dbPool, workerConfig)
	workerClient.testSignals.Init(t)
	startClient(ctx, t, workerClient)
	workerClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()

	writerClient, err := NewClient(driver, &Config{
		DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
		ID:                  "durable-periodic-writer",
		Schema:              schema,
	})
	require.NoError(t, err)

	created, err := writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
		Args: []byte(`{"name":"from another node"}`),
		ID:   "cross_node_one_shot",
		Kind: noOpArgs{}.Kind(),
		Schedule: &DurablePeriodicJobSchedule{
			NextRunAt: time.Now().UTC().Add(-time.Second),
		},
	})
	require.NoError(t, err)
	require.Equal(t, "cross_node_one_shot", created.ID)

	numInserted := workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout()
	require.Equal(t, 1, numInserted)
	require.Equal(t, noOpArgs{Name: "from another node"}, riversharedtest.WaitOrTimeout(t, insertArgsChan))

	jobList, err := workerClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
	require.NoError(t, err)
	require.Len(t, jobList.Jobs, 1)
	require.JSONEq(t, `{"name":"from another node"}`, string(jobList.Jobs[0].EncodedArgs))
	require.Contains(t, string(jobList.Jobs[0].Metadata), "cross_node_one_shot")

	_, err = writerClient.DurablePeriodicJobGet(ctx, created.ID)
	require.ErrorIs(t, err, rivertype.ErrNotFound)
}

func TestClient_DurablePeriodicJobDoesNotReplayMissedCronOccurrences(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	var (
		dbPool = riversharedtest.DBPool(ctx, t)
		driver = riverpgxv5.New(dbPool)
		schema = riverdbtest.TestSchema(ctx, t, driver, nil)
	)

	workerConfig := newTestConfig(t, schema)
	workerConfig.DurablePeriodicJobs = DurablePeriodicJobsConfig{
		Enabled:      true,
		PollInterval: DurablePeriodicJobsPollIntervalMin,
	}
	workerClient := newTestClient(t, dbPool, workerConfig)
	workerClient.testSignals.Init(t)
	startClient(ctx, t, workerClient)
	workerClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()

	writerClient, err := NewClient(driver, &Config{
		DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
		ID:                  "durable-periodic-history-writer",
		Schema:              schema,
	})
	require.NoError(t, err)

	_, err = writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
		ID:   "missed_cron_occurrences",
		Kind: noOpArgs{}.Kind(),
		Schedule: &DurablePeriodicJobSchedule{
			CronExpression: "* * * * *",
			NextRunAt:      time.Now().UTC().Add(-24 * time.Hour),
		},
	})
	require.NoError(t, err)

	numInserted := workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout()
	require.Equal(t, 1, numInserted)

	jobList, err := workerClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
	require.NoError(t, err)
	require.Len(t, jobList.Jobs, 1)

	periodicJob, err := writerClient.DurablePeriodicJobGet(ctx, "missed_cron_occurrences")
	require.NoError(t, err)
	require.True(t, periodicJob.NextRunAt.After(time.Now()))
}
