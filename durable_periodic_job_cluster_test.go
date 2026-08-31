package river

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/internal/maintenance"
	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdbtest"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/riverdriver/riverdatabasesql"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivershared/riversharedtest"
	"github.com/riverqueue/river/rivertype"
)

func TestClient_DurablePeriodicJobMultiNode(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	type testBundle struct {
		driver       *riverpgxv5.Driver
		schema       string
		writerClient *Client[pgx.Tx]
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		dbPool := riversharedtest.DBPool(ctx, t)
		driver := riverpgxv5.New(dbPool)
		schema := riverdbtest.TestSchema(ctx, t, driver, nil)
		writerClient, err := NewClient(driver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
			ID:                  "durable-periodic-writer",
			Schema:              schema,
		})
		require.NoError(t, err)

		return &testBundle{driver: driver, schema: schema, writerClient: writerClient}
	}

	startWorker := func(t *testing.T, bundle *testBundle, id string) *Client[pgx.Tx] {
		t.Helper()

		config := newTestConfig(t, bundle.schema)
		config.DurablePeriodicJobs = DurablePeriodicJobsConfig{
			Enabled:      true,
			PollInterval: time.Hour,
		}
		config.FetchPollInterval = time.Hour
		config.ID = id

		client := newTestClient(t, riversharedtest.DBPool(ctx, t), config)
		client.testSignals.Init(t)
		startClient(ctx, t, client)
		return client
	}

	waitForEnqueuerStarted := func(t *testing.T, client *Client[pgx.Tx]) {
		t.Helper()

		enqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](client.queueMaintainer)
		riversharedtest.WaitOrTimeout(t, enqueuer.Started())
	}

	t.Run("ConcurrentSameIDUpsertsDoNotTearFields", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		secondWriter, err := NewClient(bundle.driver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
			ID:                  "durable-periodic-writer-two",
			Schema:              bundle.schema,
		})
		require.NoError(t, err)

		const numIDs = 20
		errChan := make(chan error, numIDs*2)
		var wg sync.WaitGroup
		for i := range numIDs {
			id := fmt.Sprintf("atomic_upsert_%02d", i)
			for writerIndex, writerClient := range []*Client[pgx.Tx]{bundle.writerClient, secondWriter} {
				wg.Go(func() {
					if writerIndex == 0 {
						_, err := writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
							Args:        []byte(`{"source":"a"}`),
							ID:          id,
							Kind:        "atomic_kind_a",
							MaxAttempts: 7,
							Priority:    2,
							Queue:       "atomic_queue_a",
							Schedule: &DurablePeriodicJobSchedule{
								CronExpression: "15 * * * *",
								CronTimezone:   "Asia/Shanghai",
								NextRunAt:      time.Now().UTC().Add(time.Hour),
							},
							Tags: []string{"source_a"},
						})
						errChan <- err
						return
					}

					_, err := writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
						Args:        []byte(`{"source":"b"}`),
						ID:          id,
						Kind:        "atomic_kind_b",
						MaxAttempts: 19,
						Paused:      true,
						Priority:    4,
						Queue:       "atomic_queue_b",
						Schedule:    &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(2 * time.Hour)},
						Tags:        []string{"source_b"},
					})
					errChan <- err
				})
			}
		}
		wg.Wait()
		close(errChan)
		for err := range errChan {
			require.NoError(t, err)
		}

		for i := range numIDs {
			job, err := bundle.writerClient.DurablePeriodicJobGet(ctx, fmt.Sprintf("atomic_upsert_%02d", i))
			require.NoError(t, err)
			source, ok := jobMetadataString(job.Args, "source")
			require.True(t, ok)
			switch source {
			case "a":
				require.NotNil(t, job.CronExpression)
				require.Equal(t, "15 * * * *", *job.CronExpression)
				require.Equal(t, "Asia/Shanghai", job.CronTimezone)
				require.Equal(t, "atomic_kind_a", job.Kind)
				require.Equal(t, 7, job.MaxAttempts)
				require.Nil(t, job.PausedAt)
				require.Equal(t, 2, job.Priority)
				require.Equal(t, "atomic_queue_a", job.Queue)
				require.Equal(t, []string{"source_a"}, job.Tags)
			case "b":
				require.Nil(t, job.CronExpression)
				require.Equal(t, "UTC", job.CronTimezone)
				require.Equal(t, "atomic_kind_b", job.Kind)
				require.Equal(t, 19, job.MaxAttempts)
				require.NotNil(t, job.PausedAt)
				require.Equal(t, 4, job.Priority)
				require.Equal(t, "atomic_queue_b", job.Queue)
				require.Equal(t, []string{"source_b"}, job.Tags)
			default:
				t.Fatalf("unexpected args for %q: %s", job.ID, job.Args)
			}
		}
	})

	t.Run("ConcurrentWritersAreEnqueuedExactlyOnce", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		leader := startWorker(t, bundle, "durable-concurrent-leader")
		leader.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, leader)

		const numPeriodicJobs = 32
		errChan := make(chan error, numPeriodicJobs)
		var wg sync.WaitGroup
		for i := range numPeriodicJobs {
			wg.Go(func() {
				_, err := bundle.writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
					Args: []byte(fmt.Sprintf(`{"name":"concurrent-%02d"}`, i)),
					ID:   fmt.Sprintf("concurrent_%02d", i),
					Kind: noOpArgs{}.Kind(),
					Schedule: &DurablePeriodicJobSchedule{
						NextRunAt: time.Now().UTC().Add(-time.Minute),
					},
				})
				errChan <- err
			})
		}
		wg.Wait()
		close(errChan)
		for err := range errChan {
			require.NoError(t, err)
		}

		require.Eventually(t, func() bool {
			jobList, err := leader.JobList(ctx, NewJobListParams().First(numPeriodicJobs).Kinds(noOpArgs{}.Kind()))
			return err == nil && len(jobList.Jobs) == numPeriodicJobs
		}, 5*time.Second, 20*time.Millisecond)

		jobList, err := leader.JobList(ctx, NewJobListParams().First(numPeriodicJobs).Kinds(noOpArgs{}.Kind()))
		require.NoError(t, err)
		require.Len(t, jobList.Jobs, numPeriodicJobs)
		periodicIDs := make(map[string]struct{}, numPeriodicJobs)
		for _, job := range jobList.Jobs {
			periodicID, ok := jobMetadataString(job.Metadata, rivercommon.MetadataKeyPeriodicJobID)
			require.True(t, ok)
			_, duplicate := periodicIDs[periodicID]
			require.False(t, duplicate, "durable periodic job %q was inserted more than once", periodicID)
			periodicIDs[periodicID] = struct{}{}
		}
		require.Len(t, periodicIDs, numPeriodicJobs)

		periodicJobs, err := bundle.writerClient.DurablePeriodicJobList(ctx, nil)
		require.NoError(t, err)
		require.Empty(t, periodicJobs)
	})

	t.Run("CronIsNotReplayedAfterLeaderFailover", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		firstClient := startWorker(t, bundle, "durable-cron-leader-first")
		firstClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, firstClient)
		secondClient := startWorker(t, bundle, "durable-cron-leader-second")

		_, err := bundle.writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:   "cron_across_failover",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				CronExpression: "0 * * * *",
				NextRunAt:      time.Now().UTC().Add(-24 * time.Hour),
			},
		})
		require.NoError(t, err)
		require.Equal(t, 1, firstClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		advanced, err := bundle.writerClient.DurablePeriodicJobGet(ctx, "cron_across_failover")
		require.NoError(t, err)
		require.True(t, advanced.NextRunAt.After(time.Now()))

		require.NoError(t, firstClient.Stop(ctx))
		secondClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, secondClient)

		select {
		case numInserted := <-secondClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitC():
			t.Fatalf("new leader replayed %d cron occurrence(s)", numInserted)
		case <-time.After(300 * time.Millisecond):
		}

		jobList, err := secondClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
		require.NoError(t, err)
		require.Len(t, jobList.Jobs, 1)
		persisted, err := bundle.writerClient.DurablePeriodicJobGet(ctx, "cron_across_failover")
		require.NoError(t, err)
		require.Equal(t, advanced.NextRunAt, persisted.NextRunAt)
	})

	t.Run("LeaderExitDuringBatchRollsBackForNewLeader", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		firstClient := startWorker(t, bundle, "durable-batch-leader-first")
		firstClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, firstClient)
		secondClient := startWorker(t, bundle, "durable-batch-leader-second")

		firstEnqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](firstClient.queueMaintainer)
		insertFunc := firstEnqueuer.Config.Insert
		insertStarted := make(chan struct{})
		firstEnqueuer.Config.Insert = func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error) {
			result, err := insertFunc(ctx, tx, insertParams)
			if err != nil {
				return nil, err
			}
			close(insertStarted)
			<-ctx.Done()
			return result, context.Cause(ctx)
		}

		_, err := bundle.writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:       "interrupted_leader_batch",
			Kind:     noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(-time.Minute)},
		})
		require.NoError(t, err)
		riversharedtest.WaitOrTimeout(t, insertStarted)

		stopErrChan := make(chan error, 1)
		go func() { stopErrChan <- firstClient.Stop(ctx) }()
		require.NoError(t, riversharedtest.WaitOrTimeout(t, stopErrChan))

		secondClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, secondClient)
		require.Equal(t, 1, secondClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		jobList, err := secondClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
		require.NoError(t, err)
		require.Len(t, jobList.Jobs, 1)
		periodicID, ok := jobMetadataString(jobList.Jobs[0].Metadata, rivercommon.MetadataKeyPeriodicJobID)
		require.True(t, ok)
		require.Equal(t, "interrupted_leader_batch", periodicID)
		_, err = bundle.writerClient.DurablePeriodicJobGet(ctx, "interrupted_leader_batch")
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("LeaderExitReelectsAndProcessesJobCreatedDuringGap", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		firstClient := startWorker(t, bundle, "durable-leader-first")
		firstClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, firstClient)

		secondClient := startWorker(t, bundle, "durable-leader-second")

		leader, err := bundle.driver.GetExecutor().LeaderGetElectedLeader(ctx, &riverdriver.LeaderGetElectedLeaderParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, "durable-leader-first", leader.LeaderID)

		require.NoError(t, firstClient.Stop(ctx))

		_, err = bundle.writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			Args: []byte(`{"name":"during election gap"}`),
			ID:   "created_during_election_gap",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		})
		require.NoError(t, err)

		secondClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		waitForEnqueuerStarted(t, secondClient)
		require.Equal(t, 1, secondClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		leader, err = bundle.driver.GetExecutor().LeaderGetElectedLeader(ctx, &riverdriver.LeaderGetElectedLeaderParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, "durable-leader-second", leader.LeaderID)

		jobList, err := secondClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
		require.NoError(t, err)
		require.Len(t, jobList.Jobs, 1)
		require.JSONEq(t, `{"name":"during election gap"}`, string(jobList.Jobs[0].EncodedArgs))
		periodicID, ok := jobMetadataString(jobList.Jobs[0].Metadata, rivercommon.MetadataKeyPeriodicJobID)
		require.True(t, ok)
		require.Equal(t, "created_during_election_gap", periodicID)

		_, err = bundle.writerClient.DurablePeriodicJobGet(ctx, "created_during_election_gap")
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})
}

func TestClient_DurablePeriodicJobEnqueuesAllFields(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	var (
		dbPool = riversharedtest.DBPool(ctx, t)
		driver = riverpgxv5.New(dbPool)
		schema = riverdbtest.TestSchema(ctx, t, driver, nil)
	)

	config := newTestConfig(t, schema)
	config.DurablePeriodicJobs = DurablePeriodicJobsConfig{
		Enabled:      true,
		PollInterval: time.Hour,
	}
	config.FetchPollInterval = time.Hour
	config.ID = "durable-fields-leader"
	workerClient := newTestClient(t, dbPool, config)
	workerClient.testSignals.Init(t)
	startClient(ctx, t, workerClient)
	workerClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
	enqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](workerClient.queueMaintainer)
	riversharedtest.WaitOrTimeout(t, enqueuer.Started())

	writerClient, err := NewClient(driver, &Config{
		DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
		ID:                  "durable-fields-writer",
		Schema:              schema,
	})
	require.NoError(t, err)

	nextRunAt := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	_, err = writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
		Args:        []byte(`{"message":"all fields"}`),
		ID:          "all_enqueued_fields",
		Kind:        "durable_fields_kind",
		MaxAttempts: 9,
		Priority:    3,
		Queue:       "durable_fields_queue",
		Schedule:    &DurablePeriodicJobSchedule{NextRunAt: nextRunAt},
		Tags:        []string{"durable", "fields"},
	})
	require.NoError(t, err)
	require.Equal(t, 1, workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

	jobList, err := workerClient.JobList(ctx, NewJobListParams().Kinds("durable_fields_kind").Queues("durable_fields_queue"))
	require.NoError(t, err)
	require.Len(t, jobList.Jobs, 1)
	job := jobList.Jobs[0]
	require.JSONEq(t, `{"message":"all fields"}`, string(job.EncodedArgs))
	require.Equal(t, "durable_fields_kind", job.Kind)
	require.Equal(t, 9, job.MaxAttempts)
	require.JSONEq(t, `{"periodic":true,"river:periodic_job_id":"all_enqueued_fields"}`, string(job.Metadata))
	require.Equal(t, 3, job.Priority)
	require.Equal(t, "durable_fields_queue", job.Queue)
	require.Equal(t, nextRunAt, job.ScheduledAt)
	require.Equal(t, rivertype.JobStateAvailable, job.State)
	require.Equal(t, []string{"durable", "fields"}, job.Tags)

	_, err = writerClient.DurablePeriodicJobGet(ctx, "all_enqueued_fields")
	require.ErrorIs(t, err, rivertype.ErrNotFound)
}

func TestClient_DurablePeriodicJobInvalidArgsDoNotBlockOtherSchedules(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	var (
		dbPool = riversharedtest.DBPool(ctx, t)
		driver = riverpgxv5.New(dbPool)
		schema = riverdbtest.TestSchema(ctx, t, driver, nil)
	)

	config := newTestConfig(t, schema)
	config.DurablePeriodicJobs = DurablePeriodicJobsConfig{
		Enabled:      true,
		PollInterval: time.Hour,
	}
	config.FetchPollInterval = time.Hour
	config.ID = "durable-invalid-args-leader"
	workerClient := newTestClient(t, dbPool, config)
	workerClient.testSignals.Init(t)
	startClient(ctx, t, workerClient)
	workerClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
	enqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](workerClient.queueMaintainer)
	riversharedtest.WaitOrTimeout(t, enqueuer.Started())

	writerClient, err := NewClient(driver, &Config{
		DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
		ID:                  "durable-invalid-args-writer",
		Schema:              schema,
	})
	require.NoError(t, err)

	tx, err := dbPool.Begin(ctx)
	require.NoError(t, err)
	_, err = writerClient.DurablePeriodicJobUpsertTx(ctx, tx, &DurablePeriodicJobUpsertOpts{
		Args:     []byte(`{"name":123}`),
		ID:       "a_invalid_typed_args",
		Kind:     noOpArgs{}.Kind(),
		Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(-time.Minute)},
	})
	require.NoError(t, err)
	_, err = writerClient.DurablePeriodicJobUpsertTx(ctx, tx, &DurablePeriodicJobUpsertOpts{
		Args:     []byte(`{"name":"valid"}`),
		ID:       "z_valid_typed_args",
		Kind:     noOpArgs{}.Kind(),
		Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(-time.Minute)},
	})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	require.Eventually(t, func() bool {
		jobList, err := workerClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
		if err != nil {
			return false
		}
		for _, job := range jobList.Jobs {
			periodicID, ok := jobMetadataString(job.Metadata, rivercommon.MetadataKeyPeriodicJobID)
			if ok && periodicID == "z_valid_typed_args" {
				return true
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond, "one malformed schedule must not poison the batch and block valid schedules")

	invalid, err := writerClient.DurablePeriodicJobGet(ctx, "a_invalid_typed_args")
	require.NoError(t, err)
	require.NotNil(t, invalid.PausedAt)
	require.JSONEq(t, `{"name":123}`, string(invalid.Args))

	_, err = writerClient.DurablePeriodicJobGet(ctx, "z_valid_typed_args")
	require.ErrorIs(t, err, rivertype.ErrNotFound)
	jobList, err := workerClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
	require.NoError(t, err)
	require.Len(t, jobList.Jobs, 1)
	require.JSONEq(t, `{"name":"valid"}`, string(jobList.Jobs[0].EncodedArgs))
}

func TestClient_DurablePeriodicJobNewWithPgxListener(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	type testBundle struct {
		dbPool       *pgxpool.Pool
		pgxDriver    *riverpgxv5.Driver
		schema       string
		sqlClient    *Client[*sql.Tx]
		sqlDriver    *riverdatabasesql.Driver
		stdPool      *sql.DB
		workerClient *Client[*sql.Tx]
	}

	setup := func(t *testing.T) *testBundle {
		t.Helper()

		dbPool := riversharedtest.DBPool(ctx, t)
		pgxDriver := riverpgxv5.New(dbPool)
		schema := riverdbtest.TestSchema(ctx, t, pgxDriver, nil)
		stdPool := stdlib.OpenDBFromPool(dbPool)
		t.Cleanup(func() { require.NoError(t, stdPool.Close()) })
		sqlDriver := riverdatabasesql.NewWithPgxListener(stdPool, dbPool)

		workerConfig := newTestConfig(t, schema)
		workerConfig.DurablePeriodicJobs = DurablePeriodicJobsConfig{
			Enabled:      true,
			PollInterval: time.Hour,
		}
		workerConfig.FetchPollInterval = time.Hour
		workerConfig.ID = "durable-database-sql-worker"
		workerClient, err := NewClient(sqlDriver, workerConfig)
		require.NoError(t, err)
		workerClient.testSignals.Init(t)
		startClient(ctx, t, workerClient)
		workerClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		enqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](workerClient.queueMaintainer)
		riversharedtest.WaitOrTimeout(t, enqueuer.Started())

		sqlClient, err := NewClient(sqlDriver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
			ID:                  "durable-database-sql-writer",
			Schema:              schema,
		})
		require.NoError(t, err)

		return &testBundle{
			dbPool:       dbPool,
			pgxDriver:    pgxDriver,
			schema:       schema,
			sqlClient:    sqlClient,
			sqlDriver:    sqlDriver,
			stdPool:      stdPool,
			workerClient: workerClient,
		}
	}

	waitForNoInsert := func(t *testing.T, client *Client[*sql.Tx]) {
		t.Helper()

		select {
		case numInserted := <-client.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitC():
			t.Fatalf("unexpected durable periodic insert batch of %d", numInserted)
		case <-time.After(250 * time.Millisecond):
		}
	}

	t.Run("CrossNodePgNotifyWakesSchedulerWithoutPolling", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		writerClient, err := NewClient(bundle.pgxDriver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
			ID:                  "durable-pgx-writer",
			Schema:              bundle.schema,
		})
		require.NoError(t, err)

		startedAt := time.Now()
		_, err = writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			Args: []byte(`{"name":"pg notify"}`),
			ID:   "pg_notify_cross_node",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		})
		require.NoError(t, err)
		require.Equal(t, 1, bundle.workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())
		require.Less(t, time.Since(startedAt), 5*time.Second)

		jobList, err := bundle.workerClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
		require.NoError(t, err)
		require.Len(t, jobList.Jobs, 1)
		require.JSONEq(t, `{"name":"pg notify"}`, string(jobList.Jobs[0].EncodedArgs))
	})

	t.Run("PausedRemoteJobRunsImmediatelyWhenResumed", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		opts := &DurablePeriodicJobUpsertOpts{
			Args:   []byte(`{"name":"resumed"}`),
			ID:     "remote_resume",
			Kind:   noOpArgs{}.Kind(),
			Paused: true,
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		}
		_, err := bundle.sqlClient.DurablePeriodicJobUpsert(ctx, opts)
		require.NoError(t, err)
		waitForNoInsert(t, bundle.workerClient)

		opts.Paused = false
		_, err = bundle.sqlClient.DurablePeriodicJobUpsert(ctx, opts)
		require.NoError(t, err)
		require.Equal(t, 1, bundle.workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		_, err = bundle.sqlClient.DurablePeriodicJobGet(ctx, opts.ID)
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("PollOnlyFallsBackToDatabasePolling", func(t *testing.T) {
		t.Parallel()

		dbPool := riversharedtest.DBPool(ctx, t)
		pgxDriver := riverpgxv5.New(dbPool)
		schema := riverdbtest.TestSchema(ctx, t, pgxDriver, nil)
		stdPool := stdlib.OpenDBFromPool(dbPool)
		t.Cleanup(func() { require.NoError(t, stdPool.Close()) })
		sqlDriver := riverdatabasesql.NewWithPgxListener(stdPool, dbPool)

		config := newTestConfig(t, schema)
		config.DurablePeriodicJobs = DurablePeriodicJobsConfig{
			Enabled:      true,
			PollInterval: DurablePeriodicJobsPollIntervalMin,
			PollOnly:     true,
		}
		config.FetchPollInterval = time.Hour
		config.ID = "durable-poll-only-worker"
		workerClient, err := NewClient(sqlDriver, config)
		require.NoError(t, err)
		workerClient.testSignals.Init(t)
		startClient(ctx, t, workerClient)
		workerClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		enqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](workerClient.queueMaintainer)
		riversharedtest.WaitOrTimeout(t, enqueuer.Started())
		require.Nil(t, enqueuer.Config.Notifier)

		writerClient, err := NewClient(pgxDriver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
			ID:                  "durable-poll-only-writer",
			Schema:              schema,
		})
		require.NoError(t, err)
		_, err = writerClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:       "poll_only_due",
			Kind:     noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(-time.Minute)},
		})
		require.NoError(t, err)
		require.Equal(t, 1, workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())
	})

	t.Run("RemoteUpsertAndDeleteNotificationsAreDelivered", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		notifications := make(chan notifier.NotificationTopic, 2)
		subscription, err := bundle.workerClient.notifier.Listen(ctx, notifier.NotificationTopicPeriodicJob, func(topic notifier.NotificationTopic, _ string) {
			notifications <- topic
		})
		require.NoError(t, err)
		t.Cleanup(func() { subscription.Unlisten(ctx) })

		_, err = bundle.sqlClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:   "remote_mutation_notifications",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(time.Hour),
			},
		})
		require.NoError(t, err)
		require.Equal(t, notifier.NotificationTopicPeriodicJob, riversharedtest.WaitOrTimeout(t, notifications))

		_, err = bundle.sqlClient.DurablePeriodicJobDelete(ctx, "remote_mutation_notifications")
		require.NoError(t, err)
		require.Equal(t, notifier.NotificationTopicPeriodicJob, riversharedtest.WaitOrTimeout(t, notifications))
	})

	t.Run("SchemaNotificationIsIsolated", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		otherSchema := riverdbtest.TestSchema(ctx, t, bundle.pgxDriver, nil)
		otherWriter, err := NewClient(bundle.pgxDriver, &Config{
			DurablePeriodicJobs: DurablePeriodicJobsConfig{Enabled: true},
			ID:                  "durable-other-schema-writer",
			Schema:              otherSchema,
		})
		require.NoError(t, err)

		_, err = otherWriter.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:   "same_id",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		})
		require.NoError(t, err)
		waitForNoInsert(t, bundle.workerClient)

		_, err = bundle.sqlClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:   "same_id",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		})
		require.NoError(t, err)
		require.Equal(t, 1, bundle.workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		otherJob, err := otherWriter.DurablePeriodicJobGet(ctx, "same_id")
		require.NoError(t, err)
		require.Equal(t, "same_id", otherJob.ID)
	})

	t.Run("TransactionalNotifyIsDeliveredOnlyAfterCommit", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		tx, err := bundle.stdPool.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = bundle.sqlClient.DurablePeriodicJobUpsertTx(ctx, tx, &DurablePeriodicJobUpsertOpts{
			ID:   "tx_commit_notification",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		})
		require.NoError(t, err)
		waitForNoInsert(t, bundle.workerClient)
		require.NoError(t, tx.Commit())
		require.Equal(t, 1, bundle.workerClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		tx, err = bundle.stdPool.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = bundle.sqlClient.DurablePeriodicJobUpsertTx(ctx, tx, &DurablePeriodicJobUpsertOpts{
			ID:   "tx_rollback_notification",
			Kind: noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{
				NextRunAt: time.Now().UTC().Add(-time.Minute),
			},
		})
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
		waitForNoInsert(t, bundle.workerClient)

		_, err = bundle.sqlClient.DurablePeriodicJobGet(ctx, "tx_rollback_notification")
		require.ErrorIs(t, err, rivertype.ErrNotFound)
	})

	t.Run("TwoDatabaseSQLNodesFailOverWithSeparateListeners", func(t *testing.T) {
		t.Parallel()

		bundle := setup(t)
		secondConfig := newTestConfig(t, bundle.schema)
		secondConfig.DurablePeriodicJobs = DurablePeriodicJobsConfig{
			Enabled:      true,
			PollInterval: time.Hour,
		}
		secondConfig.FetchPollInterval = time.Hour
		secondConfig.ID = "durable-database-sql-worker-two"
		secondClient, err := NewClient(bundle.sqlDriver, secondConfig)
		require.NoError(t, err)
		secondClient.testSignals.Init(t)
		startClient(ctx, t, secondClient)

		leader, err := bundle.pgxDriver.GetExecutor().LeaderGetElectedLeader(ctx, &riverdriver.LeaderGetElectedLeaderParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, "durable-database-sql-worker", leader.LeaderID)
		require.NoError(t, bundle.workerClient.Stop(ctx))

		_, err = bundle.sqlClient.DurablePeriodicJobUpsert(ctx, &DurablePeriodicJobUpsertOpts{
			ID:       "database_sql_failover",
			Kind:     noOpArgs{}.Kind(),
			Schedule: &DurablePeriodicJobSchedule{NextRunAt: time.Now().UTC().Add(-time.Minute)},
		})
		require.NoError(t, err)

		secondClient.testSignals.queueMaintainerLeader.ElectedLeader.WaitOrTimeout()
		secondEnqueuer := maintenance.GetService[*maintenance.DurablePeriodicJobEnqueuer](secondClient.queueMaintainer)
		riversharedtest.WaitOrTimeout(t, secondEnqueuer.Started())
		require.Equal(t, 1, secondClient.testSignals.durablePeriodicJobEnqueuer.InsertedBatch.WaitOrTimeout())

		leader, err = bundle.pgxDriver.GetExecutor().LeaderGetElectedLeader(ctx, &riverdriver.LeaderGetElectedLeaderParams{Schema: bundle.schema})
		require.NoError(t, err)
		require.Equal(t, "durable-database-sql-worker-two", leader.LeaderID)
		jobList, err := secondClient.JobList(ctx, NewJobListParams().Kinds(noOpArgs{}.Kind()))
		require.NoError(t, err)
		require.Len(t, jobList.Jobs, 1)
	})
}

func jobMetadataString(metadata []byte, key string) (string, bool) {
	var decoded map[string]any
	if err := json.Unmarshal(metadata, &decoded); err != nil {
		return "", false
	}
	value, ok := decoded[key].(string)
	return value, ok
}
