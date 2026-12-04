package host

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestLimits(idle time.Duration, endAt time.Time) (*limitsState, *fakeJoinClock) {
	c := newFakeJoinClock()
	return newLimitsState(idle, endAt, c.clockWithNow()), c
}

func idleHasFired(s *limitsState) bool {
	select {
	case <-s.IdleFired():
		return true
	default:
		return false
	}
}

func endHasFired(s *limitsState) bool {
	select {
	case <-s.EndFired():
		return true
	default:
		return false
	}
}

func durationPtr(d time.Duration) *time.Duration { return &d }
func timePtr(t time.Time) *time.Time             { return &t }

// The idle timeout is for a session whose guests have gone: before any guest
// has joined, nobody being connected is the join timeout's business.
func TestLimitsIdleDoesNotCountBeforeAGuestJoins(t *testing.T) {
	s, clock := newTestLimits(time.Minute, time.Time{})
	require.False(t, s.connected(0))
	require.Empty(t, clock.timers(), "nothing counts before a guest has joined")
	require.True(t, s.snapshot().IdleDeadline.IsZero())
}

// Once a guest has joined, the idle timeout counts while nobody is connected
// and stops the moment someone is.
func TestLimitsIdleCountsWhileNobodyIsConnected(t *testing.T) {
	s, clock := newTestLimits(time.Minute, time.Time{})
	s.connected(1)
	require.False(t, s.guestJoined(), "a guest joining while connected arms nothing")
	require.Empty(t, clock.timers())

	require.True(t, s.connected(0), "everyone leaving starts the idle timeout")
	first := clock.timer(t)
	require.Equal(t, time.Minute, first.duration())
	require.Equal(t, clock.now().Add(time.Minute), s.snapshot().IdleDeadline)

	require.True(t, s.connected(1), "someone connecting stops it")
	require.True(t, first.stopped())
	require.True(t, s.snapshot().IdleDeadline.IsZero())

	s.connected(0)
	second := clock.timer(t)
	require.NotSame(t, first, second, "a fresh window each time everyone leaves")
	second.fire()
	require.True(t, idleHasFired(s))
}

// A fire already on its way when someone connected is stale.
func TestLimitsStaleIdleFireIsNoOp(t *testing.T) {
	s, clock := newTestLimits(time.Minute, time.Time{})
	s.guestJoined()
	armed := clock.timer(t)
	s.connected(1)
	armed.fire()
	require.False(t, idleHasFired(s))
}

// Setting the idle timeout to zero claims the session: nothing counts again,
// however often everyone leaves, and a fire already on its way is stale.
func TestLimitsClaimTurnsIdleOffForGood(t *testing.T) {
	s, clock := newTestLimits(time.Minute, time.Time{})
	s.guestJoined()
	armed := clock.timer(t)

	got := s.set(durationPtr(0), nil)
	require.Equal(t, limitDisabled, got.IdleOutcome)
	require.Equal(t, limitUnchanged, got.EndOutcome)
	require.True(t, armed.stopped())

	s.connected(1)
	s.connected(0)
	require.Len(t, clock.timers(), 1, "a claimed session never counts again")
	armed.fire()
	require.False(t, idleHasFired(s))
}

// set says whether the idle timeout is counting or waiting for its moment.
func TestLimitsSetIdleOutcomes(t *testing.T) {
	s, _ := newTestLimits(0, time.Time{})
	require.Equal(t, limitWaiting, s.set(durationPtr(time.Minute), nil).IdleOutcome, "no guest has joined yet")

	s.connected(1)
	s.guestJoined()
	require.Equal(t, limitWaiting, s.set(durationPtr(time.Minute), nil).IdleOutcome, "someone is connected")

	s.connected(0)
	got := s.set(durationPtr(2*time.Minute), nil)
	require.Equal(t, limitCounting, got.IdleOutcome)
	require.Equal(t, 2*time.Minute, got.IdleTimeout)
	require.False(t, got.IdleDeadline.IsZero())
}

// The end time ends the session whoever is connected.
func TestLimitsEndAtFiresWhoeverIsConnected(t *testing.T) {
	c := newFakeJoinClock()
	endAt := c.now().Add(time.Hour)
	s := newLimitsState(0, endAt, c.clockWithNow())
	armed := c.timer(t)
	require.Equal(t, time.Hour, armed.duration())
	require.Equal(t, endAt, s.snapshot().EndAt)

	s.connected(3)
	s.guestJoined()
	armed.fire()
	require.True(t, endHasFired(s))
	require.False(t, idleHasFired(s))
}

// A new end time replaces the old one, whose fire is then stale; a zero one
// clears it.
func TestLimitsSetEndAtReplacesAndClears(t *testing.T) {
	c := newFakeJoinClock()
	s := newLimitsState(0, c.now().Add(time.Hour), c.clockWithNow())
	old := c.timer(t)

	got := s.set(nil, timePtr(c.now().Add(2*time.Hour)))
	require.Equal(t, limitCounting, got.EndOutcome)
	require.Equal(t, limitUnchanged, got.IdleOutcome)
	require.True(t, old.stopped())
	old.fire()
	require.False(t, endHasFired(s), "the replaced end time's fire is stale")
	replacement := c.timer(t)
	require.Equal(t, 2*time.Hour, replacement.duration())

	got = s.set(nil, timePtr(time.Time{}))
	require.Equal(t, limitDisabled, got.EndOutcome)
	require.True(t, got.EndAt.IsZero())
	require.True(t, replacement.stopped())
}

// An end time already past fires at once.
func TestLimitsPastEndAtFiresAtOnce(t *testing.T) {
	c := newFakeJoinClock()
	newLimitsState(0, c.now().Add(-time.Minute), c.clockWithNow())
	require.Equal(t, time.Duration(0), c.timer(t).duration())
}

// Once a limit has fired, or the session is tearing down, nothing changes.
func TestLimitsAfterAFireOrCloseAreEnding(t *testing.T) {
	s, clock := newTestLimits(time.Minute, time.Time{})
	s.guestJoined()
	clock.timer(t).fire()
	got := s.set(durationPtr(0), timePtr(clock.now().Add(time.Hour)))
	require.Equal(t, limitEnding, got.IdleOutcome)
	require.Equal(t, limitEnding, got.EndOutcome)
	require.False(t, s.connected(1))

	closed, c2 := newTestLimits(time.Minute, time.Time{})
	closed.close()
	require.Equal(t, limitEnding, closed.set(durationPtr(time.Minute), nil).IdleOutcome)
	closed.guestJoined()
	require.Empty(t, c2.timers(), "a closed state arms nothing")
}

// The admin API leaves a zero field absent.
func TestAPISessionLimitsLeavesZerosAbsent(t *testing.T) {
	require.Zero(t, apiSessionLimits(limitsSnapshot{}).GetIdleDeadlineUnixNano())
	require.Zero(t, apiSessionLimits(limitsSnapshot{}).GetEndAtUnixNano())
	at := time.Date(2026, 12, 4, 18, 30, 0, 0, time.UTC)
	l := apiSessionLimits(limitsSnapshot{IdleTimeout: time.Minute, IdleDeadline: at, EndAt: at})
	require.Equal(t, int64(time.Minute), l.GetIdleTimeoutNanos())
	require.Equal(t, at.UnixNano(), l.GetIdleDeadlineUnixNano())
	require.Equal(t, at.UnixNano(), l.GetEndAtUnixNano())
}
