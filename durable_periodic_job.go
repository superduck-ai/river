package river

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/riverqueue/river/internal/durableperiodic"
	"github.com/riverqueue/river/internal/notifier"
	"github.com/riverqueue/river/internal/rivercommon"
	"github.com/riverqueue/river/riverdriver"
	"github.com/riverqueue/river/rivertype"
)

// DurablePeriodicJobListOpts controls durable periodic-job listing.
type DurablePeriodicJobListOpts struct {
	// Max is the maximum number of rows to return. Zero returns all rows.
	Max int
}

// DurablePeriodicJobSchedule describes when a durable periodic job runs.
type DurablePeriodicJobSchedule struct {
	// CronExpression is a standard five-field cron expression. When set, the
	// durable record remains after each occurrence and its next run is advanced.
	// If multiple occurrences were missed, River inserts at most one job and
	// advances directly to the first occurrence after the current time.
	CronExpression string

	// CronTimezone is an IANA timezone name. It defaults to UTC.
	CronTimezone string

	// NextRunAt is the first occurrence. It is required for a one-shot job. For
	// a cron job, leaving it zero schedules the next matching cron occurrence.
	NextRunAt time.Time
}

// DurablePeriodicJobUpsertOpts describes a durable periodic job to insert or update.
// Set Paused to true to pause it and false to make it active.
type DurablePeriodicJobUpsertOpts struct {
	// Args contains JSON-encoded job arguments. If the leader has the kind
	// registered but cannot decode these arguments, the schedule is paused.
	// Fix the arguments and upsert with Paused false to resume it.
	Args        []byte
	ID          string
	Kind        string
	MaxAttempts int
	Paused      bool
	Priority    int
	Queue       string
	Schedule    *DurablePeriodicJobSchedule
	Tags        []string
}

// DurablePeriodicJobDelete deletes a durable periodic job by ID.
func (c *Client[TTx]) DurablePeriodicJobDelete(ctx context.Context, id string) (*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	if !c.driver.PoolIsSet() {
		return nil, errNoDriverDBPool
	}

	return c.driver.GetExecutor().PeriodicJobDelete(ctx, &riverdriver.PeriodicJobDeleteParams{
		ID:                id,
		NotificationTopic: string(notifier.NotificationTopicPeriodicJob),
		Schema:            c.config.Schema,
	})
}

// DurablePeriodicJobDeleteTx is the transaction variant of DurablePeriodicJobDelete.
func (c *Client[TTx]) DurablePeriodicJobDeleteTx(ctx context.Context, tx TTx, id string) (*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	return c.driver.UnwrapExecutor(tx).PeriodicJobDelete(ctx, &riverdriver.PeriodicJobDeleteParams{
		ID:                id,
		NotificationTopic: string(notifier.NotificationTopicPeriodicJob),
		Schema:            c.config.Schema,
	})
}

// DurablePeriodicJobGet returns a durable periodic job by ID.
func (c *Client[TTx]) DurablePeriodicJobGet(ctx context.Context, id string) (*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	if !c.driver.PoolIsSet() {
		return nil, errNoDriverDBPool
	}
	return c.driver.GetExecutor().PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: id, Schema: c.config.Schema})
}

// DurablePeriodicJobGetTx is the transaction variant of DurablePeriodicJobGet.
func (c *Client[TTx]) DurablePeriodicJobGetTx(ctx context.Context, tx TTx, id string) (*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	return c.driver.UnwrapExecutor(tx).PeriodicJobGetByID(ctx, &riverdriver.PeriodicJobGetByIDParams{ID: id, Schema: c.config.Schema})
}

// DurablePeriodicJobList lists durable periodic jobs, including paused jobs.
func (c *Client[TTx]) DurablePeriodicJobList(ctx context.Context, opts *DurablePeriodicJobListOpts) ([]*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	if !c.driver.PoolIsSet() {
		return nil, errNoDriverDBPool
	}
	params, err := c.durablePeriodicJobListParams(opts)
	if err != nil {
		return nil, err
	}
	return c.driver.GetExecutor().PeriodicJobList(ctx, params)
}

// DurablePeriodicJobListTx is the transaction variant of DurablePeriodicJobList.
func (c *Client[TTx]) DurablePeriodicJobListTx(ctx context.Context, tx TTx, opts *DurablePeriodicJobListOpts) ([]*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	params, err := c.durablePeriodicJobListParams(opts)
	if err != nil {
		return nil, err
	}
	return c.driver.UnwrapExecutor(tx).PeriodicJobList(ctx, params)
}

func (c *Client[TTx]) durablePeriodicJobListParams(opts *DurablePeriodicJobListOpts) (*riverdriver.PeriodicJobListParams, error) {
	var maxRows int
	if opts != nil {
		maxRows = opts.Max
	}
	if maxRows < 0 {
		return nil, errors.New("DurablePeriodicJobListOpts.Max cannot be negative")
	}
	return &riverdriver.PeriodicJobListParams{Max: maxRows, Schema: c.config.Schema}, nil
}

// DurablePeriodicJobUpsert inserts or replaces the full specification for a durable
// periodic job. Calling it again with the same ID changes the schedule, job
// options, and pause state atomically.
func (c *Client[TTx]) DurablePeriodicJobUpsert(ctx context.Context, opts *DurablePeriodicJobUpsertOpts) (*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	if !c.driver.PoolIsSet() {
		return nil, errNoDriverDBPool
	}

	params, err := c.durablePeriodicJobUpsertParams(opts)
	if err != nil {
		return nil, err
	}
	return c.driver.GetExecutor().PeriodicJobUpsert(ctx, params)
}

// DurablePeriodicJobUpsertTx is the transaction variant of DurablePeriodicJobUpsert.
func (c *Client[TTx]) DurablePeriodicJobUpsertTx(ctx context.Context, tx TTx, opts *DurablePeriodicJobUpsertOpts) (*rivertype.DurablePeriodicJob, error) {
	if err := c.requireDurablePeriodicJobsEnabled(); err != nil {
		return nil, err
	}
	params, err := c.durablePeriodicJobUpsertParams(opts)
	if err != nil {
		return nil, err
	}
	return c.driver.UnwrapExecutor(tx).PeriodicJobUpsert(ctx, params)
}

func (c *Client[TTx]) durablePeriodicJobUpsertParams(opts *DurablePeriodicJobUpsertOpts) (*riverdriver.PeriodicJobUpsertParams, error) {
	if opts == nil {
		return nil, errors.New("DurablePeriodicJobUpsertOpts cannot be nil")
	}
	if opts.ID == "" {
		return nil, errors.New("periodic job ID cannot be empty")
	}
	if len(opts.ID) >= 512 {
		return nil, errors.New("periodic job ID must be less than 512 characters")
	}
	if !rivercommon.UserSpecifiedIDOrKindRE.MatchString(opts.ID) {
		return nil, fmt.Errorf("periodic job ID %q should match regex %s", opts.ID, rivercommon.UserSpecifiedIDOrKindRE.String())
	}
	if opts.Kind == "" {
		return nil, errors.New("periodic job kind cannot be empty")
	}
	if len(opts.Kind) >= 128 {
		return nil, errors.New("periodic job kind must be less than 128 characters")
	}
	if !c.config.SkipJobKindValidation && !rivercommon.UserSpecifiedIDOrKindRE.MatchString(opts.Kind) {
		return nil, fmt.Errorf("periodic job kind %q should match regex %s", opts.Kind, rivercommon.UserSpecifiedIDOrKindRE.String())
	}
	if opts.Schedule == nil {
		return nil, errors.New("periodic job schedule cannot be nil")
	}

	args := opts.Args
	if len(args) == 0 {
		args = []byte("{}")
	}
	if !json.Valid(args) {
		return nil, errors.New("periodic job args must be valid JSON")
	}

	maxAttempts := cmp.Or(opts.MaxAttempts, c.config.MaxAttempts)
	if maxAttempts < 1 {
		return nil, errors.New("periodic job max attempts must be greater than zero")
	}
	priority := cmp.Or(opts.Priority, PriorityDefault)
	if err := validatePriority(priority); err != nil {
		return nil, fmt.Errorf("periodic job %w", err)
	}
	queue := cmp.Or(opts.Queue, QueueDefault)
	if err := validateQueueName(queue); err != nil {
		return nil, err
	}

	tags := opts.Tags
	if tags == nil {
		tags = []string{}
	}
	if err := validateTags(tags); err != nil {
		return nil, err
	}

	now := c.baseService.Time.Now()
	cronExpression := strings.TrimSpace(opts.Schedule.CronExpression)
	cronTimezone := cmp.Or(opts.Schedule.CronTimezone, "UTC")
	nextRunAt := opts.Schedule.NextRunAt
	var cronExpressionPtr *string
	if cronExpression == "" {
		if nextRunAt.IsZero() {
			return nil, errors.New("one-shot periodic job schedule must set NextRunAt")
		}
	} else {
		cronExpressionPtr = new(cronExpression)
		cronNext, err := durableperiodic.Next(cronExpression, cronTimezone, now)
		if err != nil {
			return nil, err
		}
		if nextRunAt.IsZero() {
			nextRunAt = cronNext
		}
	}

	return &riverdriver.PeriodicJobUpsertParams{
		Args:              args,
		CronExpression:    cronExpressionPtr,
		CronTimezone:      cronTimezone,
		ID:                opts.ID,
		Kind:              opts.Kind,
		MaxAttempts:       maxAttempts,
		NextRunAt:         nextRunAt,
		NotificationTopic: string(notifier.NotificationTopicPeriodicJob),
		Now:               now,
		Paused:            opts.Paused,
		Priority:          priority,
		Queue:             queue,
		Schema:            c.config.Schema,
		Tags:              tags,
	}, nil
}

func (c *Client[TTx]) requireDurablePeriodicJobsEnabled() error {
	if c == nil || c.config == nil || !c.config.DurablePeriodicJobs.Enabled {
		return ErrDurablePeriodicJobsDisabled
	}
	return nil
}
