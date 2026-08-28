package maintenance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/tidwall/sjson"

	"github.com/riverqueue/river/internal/pluginlookup"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivershared/baseservice"
	"github.com/riverqueue/river/rivershared/riverpilot"
	"github.com/riverqueue/river/rivershared/riversharedmaintenance"
	"github.com/riverqueue/river/rivershared/startstop"
	"github.com/riverqueue/river/rivershared/testsignal"
	"github.com/riverqueue/river/rivershared/util/maputil"
	"github.com/riverqueue/river/rivershared/util/sliceutil"
	"github.com/riverqueue/river/rivershared/util/testutil"
	"github.com/riverqueue/river/rivershared/util/timeutil"
	"github.com/riverqueue/river/rivertype"
)

// ErrNoJobToInsert can be returned by a PeriodicJob's JobToInsertFunc to
// signal that there's no job to insert at this time.
var ErrNoJobToInsert = errors.New("a nil job was returned, nothing to insert")

// PeriodicJobEnqueuerTestSignals are internal signals used exclusively in tests.
type PeriodicJobEnqueuerTestSignals struct {
	EnteredLoop                 testsignal.TestSignal[struct{}] // notifies when the enqueuer finishes start up and enters its initial run loop
	InsertedJobs                testsignal.TestSignal[struct{}] // notifies when a batch of jobs is inserted
	PeriodicJobKeepAliveAndReap testsignal.TestSignal[struct{}] // notifies when the background services that runs keep alive and reap on periodic jobs ticks
	PeriodicJobUpserted         testsignal.TestSignal[struct{}] // notifies when a batch of periodic job records are upserted to pilot
	SkippedJob                  testsignal.TestSignal[struct{}] // notifies when a job is skipped because of nil JobInsertParams
}

func (ts *PeriodicJobEnqueuerTestSignals) Init(tb testutil.TestingTB) {
	ts.EnteredLoop.Init(tb)
	ts.InsertedJobs.Init(tb)
	ts.PeriodicJobKeepAliveAndReap.Init(tb)
	ts.PeriodicJobUpserted.Init(tb)
	ts.SkippedJob.Init(tb)
}

// PeriodicJob is a periodic job to be run. It's similar to the top-level
// river.PeriodicJobArgs, but needs a separate type because the enqueuer is in a
// subpackage.
type PeriodicJob struct {
	ID              string
	ConstructorFunc func() (*rivertype.JobInsertParams, error)
	RunOnStart      bool
	ScheduleFunc    func(time.Time) time.Time

	nextRunAt time.Time // set on service start
}

func (j *PeriodicJob) mustValidate() *PeriodicJob {
	if err := j.validate(); err != nil {
		panic(err)
	}
	return j
}

func (j *PeriodicJob) validate() error {
	if j.ID != "" {
		if len(j.ID) >= 128 {
			return errors.New("PeriodicJob.ID must be less than 128 characters")
		}
		if !rivercommon.UserSpecifiedIDOrKindRE.MatchString(j.ID) {
			return fmt.Errorf("PeriodicJob.ID %q should match regex %s", j.ID, rivercommon.UserSpecifiedIDOrKindRE.String())
		}
	}
	if j.ConstructorFunc == nil {
		return errors.New("PeriodicJob.ConstructorFunc must be set")
	}
	if j.ScheduleFunc == nil {
		return errors.New("PeriodicJob.ScheduleFunc must be set")
	}

	return nil
}

type InsertFunc func(ctx context.Context, tx riverdriver.ExecutorTx, insertParams []*rivertype.JobInsertParams) ([]*rivertype.JobInsertResult, error)

type PeriodicJobEnqueuerConfig struct {
	AdvisoryLockPrefix         int32
	DurablePeriodicJobsEnabled bool

	PluginLookupGlobal *pluginlookup.PluginLookup

	// Insert is the function to call to insert jobs into the database.
	Insert InsertFunc

	// PeriodicJobs are the periodic jobs with which to configure the enqueuer.
	PeriodicJobs []*PeriodicJob

	// Pilot is a plugin module providing additional non-standard functionality.
	Pilot riverpilot.PilotPeriodicJob

	// Schema where River tables are located. Empty string omits schema, causing
	// Postgres to default to `search_path`.
	Schema string

	NextRunAtRatchetFunc  func(nextRunAt, now time.Time) time.Time
	StaleThreshold        time.Duration
	StartStaggerSpread    time.Duration
	StartStaggerThreshold int
}

func (c *PeriodicJobEnqueuerConfig) mustValidate() *PeriodicJobEnqueuerConfig {
	// no validations currently
	return c
}

// PeriodicJobEnqueuer inserts jobs configured to run periodically as unique
// jobs to make sure they'll run as frequently as their period dictates.
type PeriodicJobEnqueuer struct {
	riversharedmaintenance.QueueMaintainerServiceBase
	startstop.BaseStartStop

	// exported for test purposes
	Config      *PeriodicJobEnqueuerConfig
	TestSignals PeriodicJobEnqueuerTestSignals

	exec                riverdriver.Executor
	durablePeriodicJobs map[string]*riverpilot.PeriodicJob
	mu                  sync.RWMutex
	nextHandle          rivertype.PeriodicJobHandle
	periodicJobIDs      map[string]rivertype.PeriodicJobHandle
	periodicJobs        map[rivertype.PeriodicJobHandle]*PeriodicJob
	recalculateNextRun  chan struct{}
}

func NewPeriodicJobEnqueuer(archetype *baseservice.Archetype, config *PeriodicJobEnqueuerConfig, exec riverdriver.Executor) (*PeriodicJobEnqueuer, error) {
	var (
		nextHandle     rivertype.PeriodicJobHandle
		periodicJobIDs = make(map[string]rivertype.PeriodicJobHandle)
		periodicJobs   = make(map[rivertype.PeriodicJobHandle]*PeriodicJob, len(config.PeriodicJobs))
	)

	for _, periodicJob := range config.PeriodicJobs {
		if err := periodicJob.validate(); err != nil {
			return nil, err
		}

		handle := nextHandle

		if err := addUniqueID(periodicJobIDs, periodicJob.ID, handle); err != nil {
			return nil, err
		}

		periodicJobs[handle] = periodicJob
		nextHandle++
	}

	pluginLookupGlobal := config.PluginLookupGlobal
	if pluginLookupGlobal == nil {
		pluginLookupGlobal = pluginlookup.NewPluginLookup(nil)
	}

	pilot := config.Pilot
	if pilot == nil {
		pilot = &riverpilot.StandardPilot{}
	}

	svc := baseservice.Init(archetype, &PeriodicJobEnqueuer{
		Config: (&PeriodicJobEnqueuerConfig{
			AdvisoryLockPrefix:         config.AdvisoryLockPrefix,
			DurablePeriodicJobsEnabled: config.DurablePeriodicJobsEnabled,
			Insert:                     config.Insert,
			NextRunAtRatchetFunc:       config.NextRunAtRatchetFunc,
			PeriodicJobs:               config.PeriodicJobs,
			Pilot:                      pilot,
			PluginLookupGlobal:         pluginLookupGlobal,
			Schema:                     config.Schema,
			StaleThreshold:             config.StaleThreshold,
			StartStaggerSpread:         config.StartStaggerSpread,
			StartStaggerThreshold:      config.StartStaggerThreshold,
		}).mustValidate(),

		exec:                exec,
		durablePeriodicJobs: make(map[string]*riverpilot.PeriodicJob),
		nextHandle:          nextHandle,
		periodicJobIDs:      periodicJobIDs,
		periodicJobs:        periodicJobs,
		recalculateNextRun:  make(chan struct{}, 1),
	})

	return svc, nil
}

// AddSafely adds a new periodic job to the enqueuer. The service's run loop is
// woken immediately so that the job is scheduled appropriately, and inserted if
// its RunOnStart flag is set to true.
func (s *PeriodicJobEnqueuer) AddSafely(periodicJob *PeriodicJob) (rivertype.PeriodicJobHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := periodicJob.validate(); err != nil {
		return 0, err
	}

	handle := s.nextHandle

	if err := addUniqueID(s.periodicJobIDs, periodicJob.ID, handle); err != nil {
		return 0, err
	}

	s.periodicJobs[handle] = periodicJob
	s.nextHandle++

	select {
	case s.recalculateNextRun <- struct{}{}:
	default:
	}

	return handle, nil
}

// AddManySafely adds many new periodic job to the enqueuer. The service's run loop is
// woken immediately so that the job is scheduled appropriately, and inserted if
// any RunOnStart flags are set to true.
func (s *PeriodicJobEnqueuer) AddManySafely(periodicJobs []*PeriodicJob) ([]rivertype.PeriodicJobHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	handles := make([]rivertype.PeriodicJobHandle, len(periodicJobs))

	for i, periodicJob := range periodicJobs {
		if err := periodicJob.validate(); err != nil {
			return nil, err
		}

		handles[i] = s.nextHandle

		if err := addUniqueID(s.periodicJobIDs, periodicJob.ID, handles[i]); err != nil {
			return nil, err
		}

		s.periodicJobs[handles[i]] = periodicJob
		s.nextHandle++
	}

	select {
	case s.recalculateNextRun <- struct{}{}:
	default:
	}

	return handles, nil
}

// Clear clears all periodic jobs from the enqueuer.
func (s *PeriodicJobEnqueuer) Clear() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.periodicJobIDs = make(map[string]rivertype.PeriodicJobHandle)
	if !s.Config.DurablePeriodicJobsEnabled {
		clear(s.durablePeriodicJobs)
	}

	// `nextHandle` is _not_ reset so that even across multiple generations of
	// jobs, handles aren't reused.
	s.periodicJobs = make(map[rivertype.PeriodicJobHandle]*PeriodicJob)
}

// Remove removes a periodic job from the enqueuer. Its current target run time
// and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) Remove(periodicJobHandle rivertype.PeriodicJobHandle) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if periodicJob, ok := s.periodicJobs[periodicJobHandle]; ok {
		s.removeJobLockFree(periodicJob, periodicJobHandle)
	}
}

// RemoveByID removes a periodic job from the enqueuer by ID. Its current target run
// time and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) RemoveByID(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if handle, ok := s.periodicJobIDs[id]; ok {
		delete(s.periodicJobIDs, id)
		delete(s.periodicJobs, handle)
		if !s.Config.DurablePeriodicJobsEnabled {
			delete(s.durablePeriodicJobs, id)
		}
		return true
	}

	return false
}

// RemoveMany removes many periodic jobs from the enqueuer. Their current target
// run time and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) RemoveMany(periodicJobHandles []rivertype.PeriodicJobHandle) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, periodicJobHandle := range periodicJobHandles {
		if periodicJob, ok := s.periodicJobs[periodicJobHandle]; ok {
			s.removeJobLockFree(periodicJob, periodicJobHandle)
		}
	}
}

// RemoveManyByID removes many periodic jobs from the enqueuer by ID. Their
// current target run time and all future runs are cancelled.
func (s *PeriodicJobEnqueuer) RemoveManyByID(ids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range ids {
		if handle, ok := s.periodicJobIDs[id]; ok {
			delete(s.periodicJobIDs, id)
			delete(s.periodicJobs, handle)
			if !s.Config.DurablePeriodicJobsEnabled {
				delete(s.durablePeriodicJobs, id)
			}
		}
	}
}

func (s *PeriodicJobEnqueuer) removeJobLockFree(periodicJob *PeriodicJob, periodicJobHandle rivertype.PeriodicJobHandle) {
	delete(s.periodicJobs, periodicJobHandle)
	delete(s.periodicJobIDs, periodicJob.ID)
	if !s.Config.DurablePeriodicJobsEnabled {
		delete(s.durablePeriodicJobs, periodicJob.ID)
	}
}

func (s *PeriodicJobEnqueuer) Start(ctx context.Context) error {
	ctx, shouldStart, started, stopped := s.StartInit(ctx)
	if !shouldStart {
		return nil
	}

	s.StaggerStart(ctx)

	var (
		initialPeriodicJobs []*riverpilot.PeriodicJob
		subServices         []startstop.Service
	)
	if err := func() error {
		var err error
		initialPeriodicJobs, err = s.Config.Pilot.PeriodicJobGetAll(ctx, s.exec, &riverpilot.PeriodicJobGetAllParams{
			Schema: s.Config.Schema,
		})
		if err != nil {
			return err
		}

		s.mu.Lock()
		if s.Config.DurablePeriodicJobsEnabled {
			for _, periodicJob := range initialPeriodicJobs {
				s.durablePeriodicJobs[periodicJob.ID] = periodicJob
			}
		}
		s.mu.Unlock()

		for _, hook := range s.Config.PluginLookupGlobal.ByKind(pluginlookup.PluginKindHookPeriodicJobsStart) {
			if err := hook.(rivertype.HookPeriodicJobsStart).Start(ctx, &rivertype.HookPeriodicJobsStartParams{ //nolint:forcetypeassert
				DurableJobs: initialPeriodicJobs,
			}); err != nil {
				return err
			}
		}

		subServices = []startstop.Service{
			startstop.StartStopFunc(s.periodicJobKeepAliveAndReapPeriodically),
		}
		stopServicesOnError := func() {
			startstop.StopAllParallel(subServices...)
		}
		if err := startstop.StartAll(ctx, subServices...); err != nil {
			stopServicesOnError()
			return err
		}

		return nil
	}(); err != nil {
		stopped()
		return err
	}

	go func() {
		started()
		defer stopped() // this defer should come first so it's last out

		s.Logger.DebugContext(ctx, s.Name+riversharedmaintenance.LogPrefixRunLoopStarted)
		defer s.Logger.DebugContext(ctx, s.Name+riversharedmaintenance.LogPrefixRunLoopStopped)

		defer startstop.StopAllParallel(subServices...)

		// Drain the signal to recalculate next run if it's been sent (i.e. Add
		// or AddMany called before Start). We're about to schedule jobs from
		// scratch, and therefore don't need to immediately do so again.
		select {
		case <-s.recalculateNextRun:
		default:
		}

		var lastHandleSeen rivertype.PeriodicJobHandle = -1 // so handle 0 is considered

		validateInsertRunOnStartAndScheduleNewlyAdded := func() bool {
			var (
				insertParamsMany        []*rivertype.JobInsertParams
				nextRunAtUpdates        = make(map[*PeriodicJob]time.Time)
				now                     = s.Time.Now()
				periodicJobUpsertParams = &riverpilot.PeriodicJobUpsertManyParams{Schema: s.Config.Schema}
			)

			s.mu.RLock()

			// Handle periodic jobs in sorted order so we can correctly account
			// for the most recently added one that we've seen.
			sortedPeriodicJobHandles := maputil.Keys(s.periodicJobs)
			slices.Sort(sortedPeriodicJobHandles)
			lastHandleInBatch := lastHandleSeen

			for _, handle := range sortedPeriodicJobHandles {
				if handle <= lastHandleSeen {
					continue
				}

				lastHandleInBatch = handle

				periodicJob := s.periodicJobs[handle].mustValidate()

				var (
					nextRunAt         time.Time
					restoredNextRunAt bool
				)
				if s.Config.DurablePeriodicJobsEnabled && periodicJob.ID != "" {
					if durablePeriodicJob, ok := s.durablePeriodicJobs[periodicJob.ID]; ok {
						nextRunAt = durablePeriodicJob.NextRunAt
						restoredNextRunAt = true
					}
				}
				// A durable cursor only preserves a future run. Once it is due,
				// discard missed ticks and rebase the schedule from now.
				if !restoredNextRunAt || !nextRunAt.After(now) {
					nextRunAt = periodicJob.ScheduleFunc(now)
				}
				nextRunAtUpdates[periodicJob] = nextRunAt

				if periodicJob.ID != "" {
					periodicJobUpsertParams.Jobs = append(periodicJobUpsertParams.Jobs, &riverpilot.PeriodicJobUpsertParams{
						ID:        periodicJob.ID,
						NextRunAt: nextRunAt,
						UpdatedAt: now,
					})
				}

				if !periodicJob.RunOnStart {
					continue
				}

				if insertParams, ok := s.insertParamsFromConstructor(ctx, periodicJob.ID, periodicJob.ConstructorFunc, now); ok {
					insertParamsMany = append(insertParamsMany, insertParams)
				}
			}
			s.mu.RUnlock()

			persistedPeriodicJobs, succeeded := s.insertBatch(ctx, insertParamsMany, periodicJobUpsertParams)
			if !succeeded {
				return false
			}

			s.applyNextRunAtUpdates(nextRunAtUpdates, persistedPeriodicJobs, now)

			lastHandleSeen = lastHandleInBatch

			if len(insertParamsMany) > 0 {
				s.Logger.DebugContext(ctx, s.Name+": Inserted RunOnStart jobs", "num_jobs", len(insertParamsMany))
			}

			return true
		}

		// Run any jobs that need to run on start and calculate initial runs.
		initialSchedulingSucceeded := validateInsertRunOnStartAndScheduleNewlyAdded()

		s.TestSignals.EnteredLoop.Signal(struct{}{})

		timeUntilNextRun := s.timeUntilNextRun()
		if !initialSchedulingSucceeded {
			timeUntilNextRun = periodicJobEnqueuerRetryInterval
		}
		timerUntilNextRun := time.NewTimer(timeUntilNextRun)

		for {
			batchSucceeded := true

			select {
			case <-timerUntilNextRun.C:
				var (
					insertParamsMany        []*rivertype.JobInsertParams
					nextRunAtUpdates        = make(map[*PeriodicJob]time.Time)
					periodicJobUpsertParams = &riverpilot.PeriodicJobUpsertManyParams{Schema: s.Config.Schema}
				)

				now := s.Time.Now()

				// Add a small margin to the current time so we're not only
				// running jobs that are already ready, but also ones ready at
				// this exact moment or ready in the very near future.
				nowWithMargin := now.Add(100 * time.Millisecond)

				s.mu.RLock()

				for _, periodicJob := range s.periodicJobs {
					if periodicJob.nextRunAt.IsZero() || !periodicJob.nextRunAt.Before(nowWithMargin) {
						continue
					}
					if insertParams, ok := s.insertParamsFromConstructor(ctx, periodicJob.ID, periodicJob.ConstructorFunc, periodicJob.nextRunAt); ok {
						insertParamsMany = append(insertParamsMany, insertParams)
					}

					// Although we may insert a new job a little preemptively due
					// to the margin applied above, stay as true as possible to the
					// original schedule by calculating from the original run time.
					nextRunAt := periodicJob.ScheduleFunc(periodicJob.nextRunAt)
					nextRunAtUpdates[periodicJob] = nextRunAt

					if periodicJob.ID != "" {
						periodicJobUpsertParams.Jobs = append(periodicJobUpsertParams.Jobs, &riverpilot.PeriodicJobUpsertParams{
							ID:        periodicJob.ID,
							NextRunAt: nextRunAt,
							UpdatedAt: now,
						})
					}
				}
				s.mu.RUnlock()

				persistedPeriodicJobs, succeeded := s.insertBatch(ctx, insertParamsMany, periodicJobUpsertParams)
				batchSucceeded = succeeded
				if batchSucceeded {
					s.applyNextRunAtUpdates(nextRunAtUpdates, persistedPeriodicJobs, now)
				}

			case <-s.recalculateNextRun:
				if !timerUntilNextRun.Stop() {
					<-timerUntilNextRun.C
				}

			case <-ctx.Done():
				// Clean up timer resources. We know it has _not_ received from the
				// timer since its last reset because that would have led us to the case
				// above instead of here.
				if !timerUntilNextRun.Stop() {
					<-timerUntilNextRun.C
				}
				return
			}

			// Insert any RunOnStart initial runs for new jobs that've been
			// added since the last run loop.
			newSchedulingSucceeded := validateInsertRunOnStartAndScheduleNewlyAdded()

			// Reset the timer after the insert loop has finished so it's
			// paused during work. Makes its firing more deterministic.
			timeUntilNextRun := s.timeUntilNextRun()
			if !batchSucceeded || !newSchedulingSucceeded {
				timeUntilNextRun = periodicJobEnqueuerRetryInterval
			}
			timerUntilNextRun.Reset(timeUntilNextRun)
		}
	}()

	return nil
}

func (s *PeriodicJobEnqueuer) applyNextRunAtUpdates(nextRunAtUpdates map[*PeriodicJob]time.Time, persistedPeriodicJobs []*riverpilot.PeriodicJob, now time.Time) {
	persistedPeriodicJobsByID := sliceutil.KeyBy(persistedPeriodicJobs, func(periodicJob *riverpilot.PeriodicJob) (string, *riverpilot.PeriodicJob) {
		return periodicJob.ID, periodicJob
	})

	s.mu.Lock()
	defer s.mu.Unlock()

	for periodicJob, candidateNextRunAt := range nextRunAtUpdates {
		persistedPeriodicJob, wasPersisted := persistedPeriodicJobsByID[periodicJob.ID]
		if wasPersisted {
			periodicJob.nextRunAt = persistedPeriodicJob.NextRunAt
		} else {
			periodicJob.nextRunAt = candidateNextRunAt
		}

		if !s.Config.DurablePeriodicJobsEnabled || periodicJob.ID == "" {
			continue
		}

		if wasPersisted {
			s.durablePeriodicJobs[periodicJob.ID] = persistedPeriodicJob
		} else {
			s.durablePeriodicJobs[periodicJob.ID] = &riverpilot.PeriodicJob{
				ID:        periodicJob.ID,
				NextRunAt: candidateNextRunAt,
				UpdatedAt: now,
			}
		}
	}
}

func (s *PeriodicJobEnqueuer) insertBatch(ctx context.Context, insertParamsMany []*rivertype.JobInsertParams, periodicJobUpsertParams *riverpilot.PeriodicJobUpsertManyParams) ([]*riverpilot.PeriodicJob, bool) {
	if len(insertParamsMany) < 1 && len(periodicJobUpsertParams.Jobs) < 1 {
		return nil, true
	}

	ctx, cancel := context.WithTimeout(ctx, riversharedmaintenance.TimeoutDefault)
	defer cancel()

	tx, err := s.exec.Begin(ctx)
	if err != nil {
		s.Logger.ErrorContext(ctx, s.Name+": Error starting transaction", "error", err.Error())
		return nil, false
	}
	defer tx.Rollback(ctx)

	if len(insertParamsMany) > 0 {
		if _, err := s.Config.Insert(ctx, tx, insertParamsMany); err != nil {
			s.Logger.ErrorContext(ctx, s.Name+": Error inserting periodic jobs",
				"error", err.Error(), "num_jobs", len(insertParamsMany))
			return nil, false
		}
	}

	var persistedPeriodicJobs []*riverpilot.PeriodicJob
	if len(periodicJobUpsertParams.Jobs) > 0 {
		if persistedPeriodicJobs, err = s.Config.Pilot.PeriodicJobUpsertMany(ctx, tx, periodicJobUpsertParams); err != nil {
			s.Logger.ErrorContext(ctx, s.Name+": Error upserting periodic job next run times",
				"error", err.Error(), "num_jobs", len(insertParamsMany), "num_next_run_at_upserts", len(periodicJobUpsertParams.Jobs))
			return nil, false
		}
	}

	if err := tx.Commit(ctx); err != nil {
		s.Logger.ErrorContext(ctx, s.Name+": Error committing transaction", "error", err.Error())
		return nil, false
	}

	if len(insertParamsMany) > 0 {
		s.TestSignals.InsertedJobs.Signal(struct{}{})
	}
	if len(periodicJobUpsertParams.Jobs) > 0 {
		s.TestSignals.PeriodicJobUpserted.Signal(struct{}{})
	}

	return persistedPeriodicJobs, true
}

func (s *PeriodicJobEnqueuer) insertParamsFromConstructor(ctx context.Context, periodicJobID string, constructorFunc func() (*rivertype.JobInsertParams, error), scheduledAt time.Time) (*rivertype.JobInsertParams, bool) {
	insertParams, err := constructorFunc()
	if err != nil {
		if errors.Is(err, ErrNoJobToInsert) {
			s.Logger.InfoContext(ctx, s.Name+": nil returned from periodic job constructor, skipping")
			s.TestSignals.SkippedJob.Signal(struct{}{})
			return nil, false
		}
		s.Logger.ErrorContext(ctx, s.Name+": Internal error generating periodic job", "error", err.Error())
		return nil, false
	}

	if insertParams.ScheduledAt == nil {
		insertParams.ScheduledAt = &scheduledAt
	}

	if periodicJobID != "" {
		var err error
		if insertParams.Metadata, err = sjson.SetBytes(insertParams.Metadata, rivercommon.MetadataKeyPeriodicJobID, periodicJobID); err != nil {
			s.Logger.ErrorContext(ctx, s.Name+": Error setting periodic metadata", "error", err.Error())
		}
	}

	if insertParams.Metadata, err = sjson.SetBytes(insertParams.Metadata, "periodic", true); err != nil {
		s.Logger.ErrorContext(ctx, s.Name+": Error setting periodic metadata", "error", err.Error())
		return nil, false
	}

	return insertParams, true
}

func (s *PeriodicJobEnqueuer) periodicJobKeepAliveAndReapPeriodically(ctx context.Context, shouldStart bool, started, stopped func()) error {
	if !shouldStart {
		return nil
	}

	go func() {
		started()
		defer stopped() // this defer should come first so it's last out

		ticker := timeutil.NewTickerWithInitialTick(ctx, 10*time.Minute)
		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				s.mu.RLock()
				periodicJobIDs := maputil.Keys(s.periodicJobIDs)
				s.mu.RUnlock()

				if len(periodicJobIDs) > 0 || s.Config.DurablePeriodicJobsEnabled {
					now := s.Time.Now()
					periodicJobs, err := s.Config.Pilot.PeriodicJobKeepAliveAndReap(ctx, s.exec, &riverpilot.PeriodicJobKeepAliveAndReapParams{
						ID:                    periodicJobIDs,
						Schema:                s.Config.Schema,
						StaleUpdatedAtHorizon: now.Add(-s.Config.StaleThreshold),
						UpdatedAt:             now,
					})
					if err != nil {
						s.Logger.ErrorContext(ctx, s.Name+": Error executing periodic job keep alive and reap", "error", err.Error())
						continue
					}

					keptIDs := make(map[string]struct{}, len(periodicJobIDs))
					for _, id := range periodicJobIDs {
						keptIDs[id] = struct{}{}
					}

					if s.Config.DurablePeriodicJobsEnabled {
						s.mu.Lock()
						for _, periodicJob := range periodicJobs {
							if _, ok := keptIDs[periodicJob.ID]; !ok {
								delete(s.durablePeriodicJobs, periodicJob.ID)
							}
						}
						s.mu.Unlock()
					}
				}

				s.TestSignals.PeriodicJobKeepAliveAndReap.Signal(struct{}{})
			}
		}
	}()

	return nil
}

const (
	periodicJobEnqueuerRetryInterval    = 1 * time.Second
	periodicJobEnqueuerVeryLongDuration = 24 * time.Hour
)

func (s *PeriodicJobEnqueuer) timeUntilNextRun() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// With no configured jobs, just return a big duration for the loop to block
	// on.
	if len(s.periodicJobs) < 1 {
		return periodicJobEnqueuerVeryLongDuration
	}

	var (
		firstNextRunAt time.Time
		now            = s.Time.Now()
	)

	for _, periodicJob := range s.periodicJobs {
		// Jobs may have been added after service start, but before this
		// function runs for the first time. They're not scheduled properly yet,
		// but they will be soon, at which point this function will run again.
		// Skip them for now.
		if periodicJob.nextRunAt.IsZero() {
			continue
		}

		// In case we detect a job that should've run before now, immediately short
		// circuit with a 0 duration. This avoids needlessly iterating through the
		// rest of the loop when we already know we're overdue for the next job.
		if periodicJob.nextRunAt.Before(now) {
			return 0
		}

		if firstNextRunAt.IsZero() || periodicJob.nextRunAt.Before(firstNextRunAt) {
			firstNextRunAt = periodicJob.nextRunAt
		}
	}

	// Only encountered unscheduled jobs (see comment above). Don't schedule
	// anything for now.
	if firstNextRunAt.IsZero() {
		return periodicJobEnqueuerVeryLongDuration
	}

	return firstNextRunAt.Sub(now)
}

// Adds a unique ID to known periodic job IDs, erroring in case of a duplicate.
func addUniqueID(periodicJobIDs map[string]rivertype.PeriodicJobHandle, id string, handle rivertype.PeriodicJobHandle) error {
	if id == "" {
		return nil
	}

	if _, ok := periodicJobIDs[id]; ok {
		return errors.New("periodic job with ID already registered: " + id)
	}

	periodicJobIDs[id] = handle
	return nil
}
