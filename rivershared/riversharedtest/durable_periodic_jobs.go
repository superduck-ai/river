package riversharedtest

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/riverqueue/river/rivershared/util/testutil"
)

const (
	// EnvDurablePeriodicJobsStrict activates "strict" semantic assertions in
	// the DurablePeriodicJobs adversarial test suite.
	//
	// Behavior that's promised by documentation or code comments is always
	// asserted unconditionally and is expected to pass. Behavior that looks
	// questionable but has no documented contract is pinned by one subtest
	// asserting the current implementation behavior (expected green), with a
	// sibling "strict" subtest asserting what the semantics arguably should be
	// instead. Strict subtests skip unless this environment variable is set to
	// "1", so `make test` stays green while a single run of the suite with the
	// variable set produces a reproducible list of disputed behaviors, each
	// tagged with a stable [R#] identifier suitable for reporting.
	EnvDurablePeriodicJobsStrict = "RIVER_TEST_DURABLE_PERIODIC_JOBS_STRICT"

	// durablePeriodicJobsRedTagPrefix prefixes every strict assertion failure.
	// Its presence in test output marks an expected red; the bracketed number
	// keys the failure back to its entry in the adversarial RED report.
	durablePeriodicJobsRedTagPrefix = "DURABLE_PERIODIC_JOBS_RED"
)

// DurablePeriodicJobsStrict returns true if strict DurablePeriodicJobs
// assertions are activated via EnvDurablePeriodicJobsStrict.
func DurablePeriodicJobsStrict(tb testutil.TestingTB) bool {
	tb.Helper()

	return os.Getenv(EnvDurablePeriodicJobsStrict) == "1"
}

// SkipUnlessDurablePeriodicJobsStrict skips the current test unless strict
// DurablePeriodicJobs assertions are activated via EnvDurablePeriodicJobsStrict.
//
// Use it as the first statement of any subtest whose failure output is expected
// under a strict run (each such failure must go through FailStrictf so that it
// carries a stable red tag).
func SkipUnlessDurablePeriodicJobsStrict(tb testing.TB) {
	tb.Helper()

	if !DurablePeriodicJobsStrict(tb) {
		tb.Skipf("Skipping because %s != 1 (strict DurablePeriodicJobs assertions disabled)", EnvDurablePeriodicJobsStrict)
	}
}

// FailStrictf fails the current test with a stable tag identifying the disputed
// behavior, so that red runs can be collected mechanically:
//
//	DURABLE_PERIODIC_JOBS_RED[R7]: next_run_at regressed on database ...
//
// Only call it from tests gated by SkipUnlessDurablePeriodicJobsStrict.
func FailStrictf(tb testing.TB, redID int, format string, args ...any) {
	tb.Helper()

	require.Failf(tb, "strict semantic assertion failed",
		durablePeriodicJobsRedTagPrefix+"[R%d]: "+format, append([]any{redID}, args...)...)
}

// RequireNoSignalWithin requires that the given signal channel stays empty for
// at least the provided window. It passes immediately if no value arrives;
// otherwise it fails naming the window.
//
// Negative assertions need a bounded observation window rather than
// WaitOrTimeout-style waiting: receiving nothing is the success condition, so
// choose a window comfortably above worst-case scheduling jitter while staying
// inside the test's overall budget.
func RequireNoSignalWithin(tb testing.TB, waitC <-chan struct{}, window time.Duration) {
	tb.Helper()

	select {
	case <-waitC:
		require.Failf(tb, "signal received", "expected no signal within %s", window)
	case <-time.After(window):
	}
}
