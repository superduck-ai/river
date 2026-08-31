package durableperiodic

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNext(t *testing.T) {
	t.Parallel()

	after := time.Date(2026, time.January, 1, 8, 30, 0, 0, time.UTC)

	t.Run("EmptyExpression", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("", "UTC", after)
		require.NoError(t, err)
		require.Zero(t, nextRunAt)
	})

	t.Run("ImpossibleExpression", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 0 31 2 *", "UTC", after)
		require.EqualError(t, err, `cron expression "0 0 31 2 *" has no future occurrence`)
		require.Zero(t, nextRunAt)
	})

	t.Run("InvalidExpression", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("bad cron", "UTC", after)
		require.ErrorContains(t, err, `parse cron expression "bad cron"`)
		require.Zero(t, nextRunAt)
	})

	t.Run("InvalidTimezone", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 9 * * *", "Mars/Olympus", after)
		require.ErrorContains(t, err, `load cron timezone "Mars/Olympus"`)
		require.Zero(t, nextRunAt)
	})

	t.Run("ValidExpression", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 9 * * *", "UTC", after)
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.January, 1, 9, 0, 0, 0, time.UTC), nextRunAt)
	})
}
