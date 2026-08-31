package maintenance

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/tidwall/sjson"

	"github.com/riverqueue/river/internal/durableperiodic"
	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riversharedmaintenance"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/dbutil"
	"github.com/riverqueue/river/rivershared/util/randutil"
	"github.com/riverqueue/river/rivershared/util/serviceutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivershared/util/timeoututil"
	"github.com/riverqueue/river/rivertype"
)

const (
	durablePeriodicJobBatchSize           = 100
	durablePeriodicJobPollIntervalDefault = time.Second
)

// DurablePeriodicJobEnqueuerTestSignals are internal signals used exclusively
// in tests.
type DurablePeriodicJobEnqueuerTestSignals struct {
	InsertedBatch testsignal.TestSignal[int]
}

func (ts *DurablePeriodicJobEnqueuerTestSignals) Init(tb testutil.TestingTB) {
	ts.InsertedBatch.Init(tb)
}

// DurablePeriodicJobEnqueuerConfig configures a durable periodic-job enqueuer.
type DurablePeriodicJobEnqueuerConfig struct {
	// Insert inserts generated jobs using the client's standard insertion path.
	Insert InsertFunc

	// JobArgsDecodeFunc restores persisted JSON to the concrete JobArgs type
	// registered on this client. Its boolean result is false for kinds
	// registered only on other cluster nodes. A decode error pauses that
	// schedule without blocking other schedules in the batch.
	JobArgsDecodeFunc func(kind string, encodedArgs []byte) (rivertype.JobArgs, bool, error)

	// Notifier wakes the enqueuer when any cluster node changes a schedule. It
	// may be nil, in which case the enqueuer relies on polling.
	Notifier *notifier.Notifier

	// PollInterval is the safety interval between database checks.
	PollInterval time.Duration

	// Schema is where River tables are located.
	Schema string
}

func (c *DurablePeriodicJobEnqueuerConfig) mustValidate() *DurablePeriodicJobEnqueuerConfig {
	if c.Insert == nil {
		panic("DurablePeriodicJobEnqueuerConfig.Insert must be set")
	}
	if c.PollInterval <= 0 {
		panic("DurablePeriodicJobEnqueuerConfig.PollInterval must be above zero")
	}
	return c
}

// DurablePeriodicJobEnqueuer transactionally turns due durable schedules into
// jobs. It runs only on the elected cluster leader.
type DurablePeriodicJobEnqueuer struct {
	riversharedmaintenance.QueueMaintainerServiceBase
	startstop.BaseStartStop

	// Exported for test purposes.
	Config      *DurablePeriodicJobEnqueuerConfig
	TestSignals DurablePeriodicJobEnqueuerTestSignals

	exec riverdriver.Executor
	wake chan struct{}
}

// NewDurablePeriodicJobEnqueuer returns a new durable periodic-job enqueuer.
func NewDurablePeriodicJobEnqueuer(archetype *baseservice.Archetype, config *DurablePeriodicJobEnqueuerConfig, exec riverdriver.Executor) *DurablePeriodicJobEnqueuer {
	return baseservice.Init(archetype, &DurablePeriodicJobEnqueuer{
		Config: (&DurablePeriodicJobEnqueuerConfig{
			Insert:            config.Insert,
			JobArgsDecodeFunc: config.JobArgsDecodeFunc,
			Notifier:          config.Notifier,
			PollInterval:      cmp.Or(config.PollInterval, durablePeriodicJobPollIntervalDefault),
			Schema:            config.Schema,
		}).mustValidate(),
		exec: exec,
		wake: make(chan struct{}, 1),
	})
}

// Start starts the enqueuer loop.
func (s *DurablePeriodicJobEnqueuer) Start(ctx context.Context) error {
	ctx, shouldStart, started, stopped := s.StartInit(ctx)
	if !shouldStart {
		return nil
	}

	s.StaggerStart(ctx)

	var subscription *notifier.Subscription
	if s.Config.Notifier != nil {
		var err error
		subscription, err = s.Config.Notifier.Listen(ctx, notifier.NotificationTopicPeriodicJob, func(notifier.NotificationTopic, string) {
			select {
			case s.wake <- struct{}{}:
			default:
			}
		})
		if err != nil {
			s.Logger.WarnContext(ctx, s.Name+": Unable to listen for periodic job changes; polling instead", slog.String("error", err.Error()))
		}
	}

	go func() {
		started()
		defer stopped()
		if subscription != nil {
			defer subscription.Unlisten(ctx)
		}

		s.Logger.DebugContext(ctx, s.Name+riversharedmaintenance.LogPrefixRunLoopStarted)
		defer s.Logger.DebugContext(ctx, s.Name+riversharedmaintenance.LogPrefixRunLoopStopped)

		ticker := time.NewTicker(s.Config.PollInterval)
		defer ticker.Stop()

		for {
			if _, err := s.runOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
				s.Logger.ErrorContext(ctx, s.Name+": Error enqueueing durable periodic jobs", slog.String("error", err.Error()))
			}

			select {
			case <-ctx.Done():
				return
			case <-s.wake:
			case <-ticker.C:
			}
		}
	}()

	return nil
}

type durablePeriodicJobArgs struct {
	kind string
}

func (a durablePeriodicJobArgs) Kind() string { return a.kind }

type durablePeriodicJobBatchResult struct {
	invalidSchedules []durablePeriodicJobInvalidSchedule
	numFetched       int
	numInserted      int
}

type durablePeriodicJobInvalidSchedule struct {
	err error
	id  string
}

func (s *DurablePeriodicJobEnqueuer) runBatch(ctx context.Context) (*durablePeriodicJobBatchResult, error) {
	res, err := timeoututil.WithTimeoutV(ctx, riversharedmaintenance.TimeoutDefault, s.Name+".runBatch", func(ctx context.Context) (*durablePeriodicJobBatchResult, error) {
		return dbutil.WithTxV(ctx, s.exec, func(ctx context.Context, tx riverdriver.ExecutorTx) (*durablePeriodicJobBatchResult, error) {
			now := s.Time.Now()
			periodicJobs, err := tx.PeriodicJobGetDue(ctx, &riverdriver.PeriodicJobGetDueParams{
				Max:    durablePeriodicJobBatchSize,
				Now:    now,
				Schema: s.Config.Schema,
			})
			if err != nil {
				return nil, fmt.Errorf("get due periodic jobs: %w", err)
			}

			res := &durablePeriodicJobBatchResult{numFetched: len(periodicJobs)}
			if len(periodicJobs) == 0 {
				return res, nil
			}

			commitParams := &riverdriver.PeriodicJobCommitDueParams{
				DeleteIDs: make([]string, 0, len(periodicJobs)),
				PauseIDs:  make([]string, 0, len(periodicJobs)),
				Schema:    s.Config.Schema,
				UpdatedAt: now,
				Updates:   make([]riverdriver.PeriodicJobCommitDueUpdate, 0, len(periodicJobs)),
			}
			insertParams := make([]*rivertype.JobInsertParams, 0, len(periodicJobs))
			for _, periodicJob := range periodicJobs {
				var nextRunAt time.Time
				if periodicJob.CronExpression != nil {
					nextRunAt, err = durableperiodic.Next(*periodicJob.CronExpression, periodicJob.CronTimezone, now)
					if err != nil {
						commitParams.PauseIDs = append(commitParams.PauseIDs, periodicJob.ID)
						res.invalidSchedules = append(res.invalidSchedules, durablePeriodicJobInvalidSchedule{err: err, id: periodicJob.ID})
						continue
					}
				}

				args := rivertype.JobArgs(durablePeriodicJobArgs{kind: periodicJob.Kind})
				if s.Config.JobArgsDecodeFunc != nil {
					decodedArgs, found, err := s.Config.JobArgsDecodeFunc(periodicJob.Kind, periodicJob.Args)
					if err != nil {
						commitParams.PauseIDs = append(commitParams.PauseIDs, periodicJob.ID)
						res.invalidSchedules = append(res.invalidSchedules, durablePeriodicJobInvalidSchedule{
							err: fmt.Errorf("decode args: %w", err),
							id:  periodicJob.ID,
						})
						continue
					}
					if found {
						args = decodedArgs
					}
				}

				metadata, err := sjson.SetBytes([]byte("{}"), rivercommon.MetadataKeyPeriodicJobID, periodicJob.ID)
				if err != nil {
					return nil, fmt.Errorf("set periodic job ID metadata: %w", err)
				}
				metadata, err = sjson.SetBytes(metadata, "periodic", true)
				if err != nil {
					return nil, fmt.Errorf("set periodic metadata: %w", err)
				}

				insertParams = append(insertParams, &rivertype.JobInsertParams{
					Args:        args,
					EncodedArgs: periodicJob.Args,
					Kind:        periodicJob.Kind,
					MaxAttempts: periodicJob.MaxAttempts,
					Metadata:    metadata,
					Priority:    periodicJob.Priority,
					Queue:       periodicJob.Queue,
					ScheduledAt: new(periodicJob.NextRunAt),
					State:       rivertype.JobStateAvailable,
					Tags:        periodicJob.Tags,
				})
				if periodicJob.CronExpression == nil {
					commitParams.DeleteIDs = append(commitParams.DeleteIDs, periodicJob.ID)
				} else {
					commitParams.Updates = append(commitParams.Updates, riverdriver.PeriodicJobCommitDueUpdate{
						ID:        periodicJob.ID,
						NextRunAt: nextRunAt,
					})
				}
			}

			if len(insertParams) > 0 {
				if _, err := s.Config.Insert(ctx, tx, insertParams); err != nil {
					return nil, fmt.Errorf("insert periodic jobs: %w", err)
				}
			}

			commitResult, err := tx.PeriodicJobCommitDue(ctx, commitParams)
			if err != nil {
				return nil, fmt.Errorf("commit due periodic jobs: %w", err)
			}
			if commitResult.NumDeleted != len(commitParams.DeleteIDs) ||
				commitResult.NumPaused != len(commitParams.PauseIDs) ||
				commitResult.NumUpdated != len(commitParams.Updates) {
				return nil, fmt.Errorf(
					"commit due periodic jobs affected unexpected row counts: deleted %d/%d, paused %d/%d, updated %d/%d",
					commitResult.NumDeleted, len(commitParams.DeleteIDs),
					commitResult.NumPaused, len(commitParams.PauseIDs),
					commitResult.NumUpdated, len(commitParams.Updates),
				)
			}

			res.numInserted = len(insertParams)
			return res, nil
		})
	})
	if err != nil {
		return nil, err
	}
	for _, invalidSchedule := range res.invalidSchedules {
		s.Logger.ErrorContext(ctx, s.Name+": Invalid durable periodic job schedule",
			slog.String("action", "paused"),
			slog.String("error", invalidSchedule.err.Error()),
			slog.String("periodic_job_id", invalidSchedule.id),
		)
	}
	if res.numInserted > 0 {
		s.TestSignals.InsertedBatch.Signal(res.numInserted)
	}
	return res, nil
}

func (s *DurablePeriodicJobEnqueuer) runOnce(ctx context.Context) (int, error) {
	var numInserted int
	for {
		res, err := s.runBatch(ctx)
		if err != nil {
			return 0, err
		}

		numInserted += res.numInserted
		if res.numFetched < durablePeriodicJobBatchSize {
			return numInserted, nil
		}

		serviceutil.CancellableSleep(ctx, randutil.DurationBetween(riversharedmaintenance.BatchBackoffMin, riversharedmaintenance.BatchBackoffMax))
	}
}
