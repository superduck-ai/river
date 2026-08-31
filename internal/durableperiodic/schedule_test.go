package durableperiodic

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNext(t *testing.T) {
	t.Parallel()

	after := time.Date(2026, time.January, 1, 8, 30, 0, 0, time.UTC)

	t.Run("DSTFallBackReturnsBothRepeatedOccurrences", func(t *testing.T) {
		t.Parallel()

		first, err := Next("30 1 * * *", "America/New_York", time.Date(2026, time.November, 1, 4, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.November, 1, 5, 30, 0, 0, time.UTC), first.UTC())

		second, err := Next("30 1 * * *", "America/New_York", first)
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.November, 1, 6, 30, 0, 0, time.UTC), second.UTC())
	})

	t.Run("DSTSpringForwardSkipsNonexistentLocalTime", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 2 * * *", "America/New_York", time.Date(2026, time.March, 8, 4, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.March, 9, 6, 0, 0, 0, time.UTC), nextRunAt.UTC())
	})

	t.Run("EmptyExpression", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("", "UTC", after)
		require.NoError(t, err)
		require.Zero(t, nextRunAt)
	})

	t.Run("EmptyTimezoneDefaultsToUTC", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 9 * * *", "", after)
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.January, 1, 9, 0, 0, 0, time.UTC), nextRunAt)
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

	t.Run("InvalidExpressionVariants", func(t *testing.T) {
		t.Parallel()

		for _, expression := range []string{
			"* * * *",
			"* * * * * *",
			"*/0 * * * *",
			"0 24 * * *",
			"0 0 0 * *",
			"0 0 * 13 *",
			"0 0 * * 8",
		} {
			t.Run(expression, func(t *testing.T) {
				t.Parallel()

				nextRunAt, err := Next(expression, "UTC", after)
				require.Error(t, err)
				require.Zero(t, nextRunAt)
			})
		}
	})

	t.Run("InvalidTimezone", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 9 * * *", "Mars/Olympus", after)
		require.ErrorContains(t, err, `load cron timezone "Mars/Olympus"`)
		require.Zero(t, nextRunAt)
	})

	t.Run("LeapDay", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 0 29 2 *", "UTC", time.Date(2025, time.March, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		require.Equal(t, time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC), nextRunAt)
	})

	t.Run("NonWholeHourTimezone", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 9 * * *", "Asia/Kathmandu", time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.January, 1, 3, 15, 0, 0, time.UTC), nextRunAt.UTC())
	})

	t.Run("ValidExpression", func(t *testing.T) {
		t.Parallel()

		nextRunAt, err := Next("0 9 * * *", "UTC", after)
		require.NoError(t, err)
		require.Equal(t, time.Date(2026, time.January, 1, 9, 0, 0, 0, time.UTC), nextRunAt)
	})
}
