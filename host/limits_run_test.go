package host

import (
	"errors"
	"testing"
	"time"

	"github.com/owenthereal/upterm/host/sessiondir"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
)

// A session a guest joined and left, without ending it, ends once nobody has
// been connected for the idle timeout -- a successful end, as a join
// timeout's is.
func TestIdleTimeoutEndsAJoinedSessionOnceEveryoneHasLeft(t *testing.T) {
	f := newJoinTimeoutHost(t)
	clock := newFakeJoinClock()
	f.h.joinClock = clock.clock()
	f.h.IdleTimeout = 300 * time.Millisecond
	f.start(t)
	awaitJoinTimeoutSignal(t, f.ready, "readiness")
	require.Empty(t, clock.live(), "nothing counts before a guest joins")

	f.join(t)
	awaitJoinTimeoutSignal(t, f.left, "guest left")
	require.Eventually(t, func() bool { return len(clock.live()) == 1 }, 5*time.Second, 10*time.Millisecond,
		"everyone leaving starts the idle timeout")
	clock.only(t, 300*time.Millisecond).fire()

	require.NoError(t, f.result(t), "an idle timeout is not a failure")
	rec := f.record(t)
	require.Equal(t, sessiondir.ReasonIdleTimeout, rec.Reason)
	require.Equal(t, 300*time.Millisecond, rec.IdleTimeout)
	require.False(t, rec.FirstGuestJoinedAt.IsZero())
}

// A guest that is still connected keeps the idle timeout from counting, and
// the session ends as its command does.
func TestIdleTimeoutDoesNotEndASessionWithAGuestConnected(t *testing.T) {
	f := newJoinTimeoutHost(t)
	clock := newFakeJoinClock()
	f.h.joinClock = clock.clock()
	f.h.IdleTimeout = 300 * time.Millisecond
	f.start(t)
	awaitJoinTimeoutSignal(t, f.ready, "readiness")

	f.connectGuest(t)
	require.Never(t, func() bool { return len(clock.live()) > 0 }, 300*time.Millisecond, 10*time.Millisecond,
		"a connected guest keeps it from counting")

	f.finish(t, "0")
	require.NoError(t, f.result(t))
	require.Equal(t, sessiondir.ReasonExited, f.record(t).Reason)
}

// The end time ends the session whoever is connected, and a connected guest
// is told 1, as for a stop: what its terminal's command returned while it was
// cut off is not the session's outcome.
func TestEndAtEndsASessionWithAGuestConnected(t *testing.T) {
	f := newJoinTimeoutHost(t)
	clock := newFakeJoinClock()
	f.h.joinClock = clock.clock()
	f.h.EndAt = time.Now().Add(time.Hour)
	f.start(t)
	awaitJoinTimeoutSignal(t, f.ready, "readiness")

	sess := f.connectGuest(t)

	live := clock.live()
	require.Len(t, live, 1, "only the end time is counting")
	live[0].fire()

	require.True(t, errors.Is(f.result(t), errDeadline), "Run reports the end time")
	require.Equal(t, sessiondir.ReasonDeadline, f.record(t).Reason)
	var exit *ssh.ExitError
	require.ErrorAs(t, sess.Wait(), &exit, "the guest was sent a status")
	require.Equal(t, 1, exit.ExitStatus())
}

// connectGuest joins a terminal guest that stays connected: its input stays
// open, as a person's terminal's does. A guest whose input ends has left.
func (f *joinTimeoutHost) connectGuest(t *testing.T) *ssh.Session {
	t.Helper()
	sess, err := f.guestClient(t).NewSession()
	require.NoError(t, err)
	stdin, err := sess.StdinPipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = stdin.Close() })
	require.NoError(t, sess.RequestPty("xterm", 24, 80, ssh.TerminalModes{}))
	require.NoError(t, sess.Shell())
	awaitJoinTimeoutSignal(t, f.joined, "guest join")
	return sess
}
