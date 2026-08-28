package riverpilot

import (
	"context"

	"github.com/riverqueue/river/riverdriver"
)

// DurablePeriodicJobPilot persists periodic job scheduling state through a
// driver's periodic job operations.
//
// API is not stable. DO NOT USE.
type DurablePeriodicJobPilot struct{}

func (p *DurablePeriodicJobPilot) PeriodicJobGetAll(ctx context.Context, exec riverdriver.Executor, params *PeriodicJobGetAllParams) ([]*PeriodicJob, error) {
	return exec.PeriodicJobGetAll(ctx, params)
}

func (p *DurablePeriodicJobPilot) PeriodicJobKeepAliveAndReap(ctx context.Context, exec riverdriver.Executor, params *PeriodicJobKeepAliveAndReapParams) ([]*PeriodicJob, error) {
	return exec.PeriodicJobKeepAliveAndReap(ctx, params)
}

func (p *DurablePeriodicJobPilot) PeriodicJobUpsertMany(ctx context.Context, exec riverdriver.Executor, params *PeriodicJobUpsertManyParams) ([]*PeriodicJob, error) {
	return exec.PeriodicJobUpsertMany(ctx, params)
}
