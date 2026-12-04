package host

import (
	"sync"
	"time"

	"github.com/owenthereal/upterm/host/api"
)

// limitOutcome is what a request to change one of a session's limits found.
type limitOutcome int

const (
	// limitUnchanged: the request didn't name this limit.
	limitUnchanged limitOutcome = iota + 1
	// limitCounting: the limit is counting; the snapshot says when it fires.
	limitCounting
	// limitWaiting: idle only. Set, but not counting: no guest has joined
	// yet, or someone is connected.
	limitWaiting
	// limitDisabled: the limit is off.
	limitDisabled
	// limitEnding: a limit already fired, or the session is tearing down.
	limitEnding
)

// limitsSnapshot is the limits at one instant. The outcomes are only set on
// what set returns.
type limitsSnapshot struct {
	IdleOutcome  limitOutcome
	EndOutcome   limitOutcome
	IdleTimeout  time.Duration // set and not turned off; zero otherwise
	IdleDeadline time.Time     // counting, or the deadline that fired; zero otherwise
	EndAt        time.Time     // the end time; zero for none
}

// limitsState is the single owner of a session's idle timeout and end time,
// the two limits besides the join timeout that end a session.
//
// The idle timeout is for a session whose guests have gone and not come back:
// a guest that joined, did its work and left without ending the session --
// typically a program, which never reads a message telling it to. It counts
// only once a guest has joined (before that, the join timeout is the limit),
// and only while nobody is connected: every client in the session's repo
// counts, so a guest's exec command counts while it runs, and the host's own
// terminal counts too. Turning it off (setting zero) is how a caller claims
// the session: from then on, ending it is the caller's to do.
//
// The end time ends the session whoever is connected: it is for a launcher
// that must have the session gone before something else, such as a CI job's
// own time limit, ends it less gracefully.
//
// Everything that bears on either -- a guest joining, the connected count
// changing, a caller setting one, a timer firing, teardown -- takes one
// mutex, as joinState's events do, and for the same reason. The commit point
// for both is expired; a set or a change in who is connected bumps the
// limit's generation, which turns any expiry already on its way for an older
// deadline into a no-op.
type limitsState struct {
	joinClock

	mu sync.Mutex

	idleTimeout  time.Duration
	idleDeadline time.Time
	idleGen      uint64
	stopIdle     func() bool
	joined       bool
	present      int

	endAt   time.Time
	endGen  uint64
	stopEnd func() bool

	expired   bool
	closed    bool
	idleFired chan struct{}
	endFired  chan struct{}
}

// newLimitsState returns the limits for a session launched with idleTimeout
// (zero sets none) and endAt (zero sets none). The end time counts from now.
func newLimitsState(idleTimeout time.Duration, endAt time.Time, clock joinClock) *limitsState {
	s := &limitsState{
		joinClock:   clock.orReal(),
		idleTimeout: idleTimeout,
		idleFired:   make(chan struct{}),
		endFired:    make(chan struct{}),
	}
	if !endAt.IsZero() {
		s.mu.Lock()
		s.armEndLocked(endAt)
		s.mu.Unlock()
	}
	return s
}

// IdleFired is closed once the idle timeout has committed.
func (s *limitsState) IdleFired() <-chan struct{} { return s.idleFired }

// EndFired is closed once the end time has committed.
func (s *limitsState) EndFired() <-chan struct{} { return s.endFired }

// guestJoined records that a guest has joined. From now on, the idle timeout
// counts whenever nobody is connected. It reports whether that changed what
// is published.
func (s *limitsState) guestJoined() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.joined || s.expired || s.closed {
		return false
	}
	s.joined = true
	return s.reconcileIdleLocked()
}

// connected records how many clients are connected now. It reports whether
// that changed what is published.
func (s *limitsState) connected(n int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expired || s.closed {
		return false
	}
	s.present = n
	return s.reconcileIdleLocked()
}

// set changes the idle timeout, the end time, or both; a nil leaves that one
// as it is. A zero idle timeout turns it off; a zero end time clears it.
func (s *limitsState) set(idleTimeout *time.Duration, endAt *time.Time) limitsSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expired || s.closed {
		snap := s.snapshotLocked()
		snap.IdleOutcome, snap.EndOutcome = limitEnding, limitEnding
		return snap
	}
	idleOutcome, endOutcome := limitUnchanged, limitUnchanged
	if idleTimeout != nil {
		s.idleTimeout = *idleTimeout
		s.disarmIdleLocked()
		s.reconcileIdleLocked()
		switch {
		case s.idleTimeout == 0:
			idleOutcome = limitDisabled
		case s.idleDeadline.IsZero():
			idleOutcome = limitWaiting
		default:
			idleOutcome = limitCounting
		}
	}
	if endAt != nil {
		s.disarmEndLocked()
		if endAt.IsZero() {
			endOutcome = limitDisabled
		} else {
			s.armEndLocked(*endAt)
			endOutcome = limitCounting
		}
	}
	snap := s.snapshotLocked()
	snap.IdleOutcome, snap.EndOutcome = idleOutcome, endOutcome
	return snap
}

// close marks teardown: the timers stop and later sets answer limitEnding.
// The state itself is kept, so the final record shows what was current.
func (s *limitsState) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.stopIdle != nil {
		s.stopIdle()
		s.stopIdle = nil
	}
	if s.stopEnd != nil {
		s.stopEnd()
		s.stopEnd = nil
	}
}

// snapshot is the limits as they stand, for publication.
func (s *limitsState) snapshot() limitsSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapshotLocked()
}

func (s *limitsState) snapshotLocked() limitsSnapshot {
	return limitsSnapshot{IdleTimeout: s.idleTimeout, IdleDeadline: s.idleDeadline, EndAt: s.endAt}
}

// reconcileIdleLocked arms the idle timer when it should count and isn't, and
// disarms it when it shouldn't and is. It reports whether either happened.
func (s *limitsState) reconcileIdleLocked() bool {
	shouldCount := s.joined && s.present == 0 && s.idleTimeout > 0
	switch {
	case shouldCount && s.idleDeadline.IsZero():
		gen := s.idleGen + 1
		s.idleGen = gen
		s.idleDeadline = s.now().UTC().Add(s.idleTimeout)
		s.stopIdle = s.afterFunc(s.idleTimeout, func() { s.expireIdle(gen) })
		return true
	case !shouldCount && !s.idleDeadline.IsZero():
		s.disarmIdleLocked()
		return true
	}
	return false
}

func (s *limitsState) disarmIdleLocked() {
	s.idleGen++
	if s.stopIdle != nil {
		s.stopIdle()
		s.stopIdle = nil
	}
	s.idleDeadline = time.Time{}
}

func (s *limitsState) armEndLocked(endAt time.Time) {
	s.disarmEndLocked()
	gen := s.endGen
	s.endAt = endAt.UTC()
	d := s.endAt.Sub(s.now())
	if d < 0 {
		d = 0
	}
	s.stopEnd = s.afterFunc(d, func() { s.expireEnd(gen) })
}

func (s *limitsState) disarmEndLocked() {
	s.endGen++
	if s.stopEnd != nil {
		s.stopEnd()
		s.stopEnd = nil
	}
	s.endAt = time.Time{}
}

// expireIdle is the idle timer's callback for generation gen: it commits the
// idle timeout unless something changed it since that timer was armed.
func (s *limitsState) expireIdle(gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if gen != s.idleGen || s.expired || s.closed || s.present > 0 || s.idleDeadline.IsZero() {
		return
	}
	s.expired = true
	s.stopIdle = nil
	close(s.idleFired)
}

// expireEnd is the end timer's callback for generation gen.
func (s *limitsState) expireEnd(gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if gen != s.endGen || s.expired || s.closed || s.endAt.IsZero() {
		return
	}
	s.expired = true
	s.stopEnd = nil
	close(s.endFired)
}

// apiSessionLimits is s as the admin API carries it: a zero field is absent.
func apiSessionLimits(s limitsSnapshot) *api.SessionLimits {
	l := &api.SessionLimits{IdleTimeoutNanos: int64(s.IdleTimeout)}
	if !s.IdleDeadline.IsZero() {
		l.IdleDeadlineUnixNano = s.IdleDeadline.UnixNano()
	}
	if !s.EndAt.IsZero() {
		l.EndAtUnixNano = s.EndAt.UnixNano()
	}
	return l
}

func apiLimitOutcome(o limitOutcome) api.SetSessionLimitsResponse_Outcome {
	switch o {
	case limitUnchanged:
		return api.SetSessionLimitsResponse_UNCHANGED
	case limitCounting:
		return api.SetSessionLimitsResponse_COUNTING
	case limitWaiting:
		return api.SetSessionLimitsResponse_WAITING
	case limitDisabled:
		return api.SetSessionLimitsResponse_DISABLED
	case limitEnding:
		return api.SetSessionLimitsResponse_ENDING
	}
	return api.SetSessionLimitsResponse_OUTCOME_UNSPECIFIED
}

// setSessionLimitsResponse is set's result as the admin API carries it.
func setSessionLimitsResponse(s limitsSnapshot) *api.SetSessionLimitsResponse {
	return &api.SetSessionLimitsResponse{
		Idle:   apiLimitOutcome(s.IdleOutcome),
		EndAt:  apiLimitOutcome(s.EndOutcome),
		Limits: apiSessionLimits(s),
	}
}
