package changes

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// A connection signed in with a realtime token acts for a session of a server-rendered
// application, which can end at any time, and must stop with it. The token names the credential
// of the page that asked for it. Whether it is still open is read when the token arrives, then
// every credentialCheckInterval for all connections together.
const (
	credentialCheckInterval = 2 * time.Second
	credentialCheckTimeout  = 2 * time.Second
	// confirmationLifetime is how long a credential counts as open after the start of the last
	// check that found it so. It bounds what is sent after a session ended, whatever happens to
	// the checks: a notification that got lost cannot extend it, since there is none.
	confirmationLifetime = 4 * time.Second
)

// Why a connection must be closed, given by EndReason.
var (
	// ErrSessionEnded means the session of the page is over, or its cookie was replaced.
	ErrSessionEnded = errors.New("the session ended")
	// ErrSessionUnchecked means that the database did not say in time whether it is open.
	ErrSessionUnchecked = errors.New("the session could not be checked")
)

// CredentialChecker knows which credentials of server-rendered applications are still accepted.
type CredentialChecker interface {
	// OpenCredentials returns those of ids that are open.
	OpenCredentials(ctx context.Context, ids []string) (map[string]bool, error)
	// IsOpen is the same for one credential, for a token that just arrived.
	IsOpen(ctx context.Context, id string) (bool, error)
}

// confirmation is what is known of the credential a connection signed in with. Messages keep the
// one they were sent under, so that those still queued when the caller changes expire with it.
type confirmation struct {
	credentialID string

	mutex sync.Mutex
	// confirmedAt is when the last check that found the credential open began.
	confirmedAt time.Time
	// lossTold is set once the client knows that messages of this credential were dropped.
	lossTold bool
}

func (current *confirmation) confirm(at time.Time) {
	current.mutex.Lock()
	defer current.mutex.Unlock()
	if at.After(current.confirmedAt) {
		current.confirmedAt = at
	}
}

func (current *confirmation) isFresh(now time.Time) bool {
	current.mutex.Lock()
	defer current.mutex.Unlock()
	return now.Sub(current.confirmedAt) < confirmationLifetime
}

// tellLoss reports true the first time only.
func (current *confirmation) tellLoss() bool {
	current.mutex.Lock()
	defer current.mutex.Unlock()
	first := !current.lossTold
	current.lossTold = true
	return first
}

// Outgoing is a message waiting to be written to the client.
type Outgoing struct {
	Data []byte
	// under is nil for a caller without a credential, whose messages do not expire.
	under *confirmation
}

// MayDeliver reports whether message may still be written. The writer asks right before it
// writes, so that a client slow to read never gets the messages of a session that ended.
func (session *Session) MayDeliver(message Outgoing) bool {
	if session.EndReason() != nil {
		return false
	}
	if message.under == nil || message.under.isFresh(session.options.Now()) {
		return true
	}
	if session.confirmation.Load() == message.under {
		session.end(ErrSessionUnchecked)
		return false
	}
	// The caller changed since, and the credential of the message is not checked any more.
	if message.under.tellLoss() {
		session.reply(missedMessage())
	}
	return false
}

// Ended is done when the connection must be closed because of its session.
func (session *Session) Ended() context.Context { return session.ended }

// EndReason is ErrSessionEnded or ErrSessionUnchecked, or nil while the connection may go on.
func (session *Session) EndReason() error { return context.Cause(session.ended) }

// endIfUnder ends the session unless its caller changed since current was read.
func (session *Session) endIfUnder(current *confirmation, reason error) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if session.confirmation.Load() == current {
		session.end(reason)
	}
}

// checkCredential reads whether the credential of a token that just arrived is open. It returns
// when the check began, and ErrSessionEnded or ErrSessionUnchecked.
func (session *Session) checkCredential(ctx context.Context, id string) (time.Time, error) {
	startedAt := session.options.Now()
	if session.options.Credentials == nil {
		return startedAt, ErrSessionUnchecked
	}
	ctx, cancel := context.WithTimeout(ctx, credentialCheckTimeout)
	defer cancel()
	open, err := session.options.Credentials.IsOpen(ctx, id)
	if err != nil {
		return startedAt, fmt.Errorf("%w: %w", ErrSessionUnchecked, err)
	}
	if !open {
		return startedAt, ErrSessionEnded
	}
	return startedAt, nil
}

// CredentialWatch checks the credentials of every connection of a hub, and ends the connections
// whose credential is no longer open or could not be checked for too long.
type CredentialWatch struct {
	hub     *Hub
	checker CredentialChecker
	now     func() time.Time
	logger  *slog.Logger
	failing bool
}

// NewCredentialWatch returns the watch of the connections of hub. now is time.Now in production.
func NewCredentialWatch(hub *Hub, checker CredentialChecker, now func() time.Time, logger *slog.Logger) *CredentialWatch {
	return &CredentialWatch{hub: hub, checker: checker, now: now, logger: logger}
}

// Run checks until ctx ends.
func (watch *CredentialWatch) Run(ctx context.Context) {
	ticker := time.NewTicker(credentialCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			watch.Check(ctx)
		}
	}
}

// Check reads the credentials of all connections at once, and ends those that must be. It costs
// nothing when no connection has one.
func (watch *CredentialWatch) Check(ctx context.Context) {
	watched := map[*Session]*confirmation{}
	distinct := map[string]struct{}{}
	for _, session := range watch.hub.openSessions() {
		if current := session.confirmation.Load(); current != nil {
			watched[session] = current
			distinct[current.credentialID] = struct{}{}
		}
	}
	if len(watched) == 0 {
		return
	}
	ids := make([]string, 0, len(distinct))
	for id := range distinct {
		ids = append(ids, id)
	}

	startedAt := watch.now()
	checkContext, cancel := context.WithTimeout(ctx, credentialCheckTimeout)
	defer cancel()
	open, err := watch.checker.OpenCredentials(checkContext, ids)
	watch.log(ctx, err, len(watched))
	for session, current := range watched {
		switch {
		case err == nil && open[current.credentialID]:
			current.confirm(startedAt)
		case err == nil:
			session.endIfUnder(current, ErrSessionEnded)
		}
		// Also after a success: the answer may have come too late to be worth anything.
		if !current.isFresh(watch.now()) {
			session.endIfUnder(current, ErrSessionUnchecked)
		}
	}
}

// log says when checks start and stop failing, not each time.
func (watch *CredentialWatch) log(ctx context.Context, err error, connections int) {
	if err != nil && !watch.failing {
		watch.logger.ErrorContext(ctx, "sessions of server-rendered applications cannot be checked", "connections", connections, "error", err)
	}
	if err == nil && watch.failing {
		watch.logger.InfoContext(ctx, "sessions of server-rendered applications are checked again")
	}
	watch.failing = err != nil
}
