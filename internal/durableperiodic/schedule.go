// Package durableperiodic contains shared scheduling helpers for durable
// periodic jobs.
package durableperiodic

import (
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// Next returns the first cron occurrence after the supplied time.
func Next(expression, timezone string, after time.Time) (time.Time, error) {
	if strings.TrimSpace(expression) == "" {
		return time.Time{}, nil
	}

	location := time.UTC
	if timezone != "" {
		var err error
		location, err = time.LoadLocation(timezone)
		if err != nil {
			return time.Time{}, fmt.Errorf("load cron timezone %q: %w", timezone, err)
		}
	}

	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)
	schedule, err := parser.Parse(expression)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse cron expression %q: %w", expression, err)
	}

	nextRunAt := schedule.Next(after.In(location))
	if nextRunAt.IsZero() {
		return time.Time{}, fmt.Errorf("cron expression %q has no future occurrence", expression)
	}

	return nextRunAt, nil
}
