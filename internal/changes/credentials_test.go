package changes

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// fakeCredentials knows the open credentials. duration moves the clock during each check.
type fakeCredentials struct {
	clock    *fakeClock
	duration time.Duration

	mutex sync.Mutex
	open  map[string]bool
	fail  bool
	asked [][]string
}

func (credentials *fakeCredentials) OpenCredentials(_ context.Context, ids []string) (map[string]bool, error) {
	credentials.mutex.Lock()
	defer credentials.mutex.Unlock()
	credentials.asked = append(credentials.asked, ids)
	credentials.clock.set(credentials.clock.now().Add(credentials.duration))
	if credentials.fail {
		return nil, errFakeDatabase
	}
	found := map[string]bool{}
	for _, id := range ids {
		if credentials.open[id] {
			found[id] = true
		}
	}
	return found, nil
}

func (credentials *fakeCredentials) IsOpen(ctx context.Context, id string) (bool, error) {
	open, err := credentials.OpenCredentials(ctx, []string{id})
	return open[id], err
}

// pages is a hub with the watch of its connections, for tests that sign pages in.
type pages struct {
	hub         *Hub
	catalog     *fakeCatalog
	clock       *fakeClock
	credentials *fakeCredentials
	watch       *CredentialWatch
}

func newPages() *pages {
	clock := &fakeClock{current: testStart}
	credentials := &fakeCredentials{clock: clock, open: map[string]bool{"credential-a": true, "credential-b": true}}
	catalog := newCatalog()
	catalog.visibleTo = []string{"user-a", "user-b"}
	hub := NewHub(catalog, silentLog)
	return &pages{hub: hub, catalog: catalog, clock: clock, credentials: credentials, watch: NewCredentialWatch(hub, credentials, clock.now, silentLog)}
}

// open connects a page, and signs it in with token unless it is empty.
func (pages *pages) open(token string) *Session {
	session := newTestSession(sessionSetup{
		catalog: pages.catalog, clock: pages.clock, credentials: pages.credentials,
		tokens: fakeTokens{
			"token-a":  page("user-a", 5*time.Minute, "credential-a"),
			"token-a2": page("user-a", 9*time.Minute, "credential-a"),
			"token-b":  page("user-b", 5*time.Minute, "credential-b"),
			"access":   {UserID: "user-a", ExpiresAt: testStart.Add(time.Hour)},
		},
	})
	pages.hub.Add(session)
	if token != "" {
		handle(session, authMessage(token), `{"type":"subscribe","id":"notes","table":"notes"}`)
		drain(session)
	}
	return session
}

func page(userID string, lifetime time.Duration, credentialID string) SignedIn {
	return SignedIn{UserID: userID, ExpiresAt: testStart.Add(lifetime), CredentialID: credentialID}
}

func (pages *pages) advance(duration time.Duration) { pages.clock.set(pages.clock.now().Add(duration)) }

func (pages *pages) revoke(id string) { pages.credentials.open[id] = false }

func authMessage(token string) string { return `{"type":"auth","access_token":"` + token + `"}` }

// deliverable drains the queued messages that may still be written, and returns their types.
func deliverable(session *Session) []string {
	var types []string
	for len(session.outbox) > 0 {
		message := <-session.Outbox()
		if session.MayDeliver(message) {
			types = append(types, decoded(message)["type"].(string))
		}
	}
	return types
}

func TestARealtimeTokenSignsItsPageIn(t *testing.T) {
	pages := newPages()
	session := pages.open("")

	handle(session, authMessage("token-a"))

	assert.Equal(t, []map[string]any{{"type": "authenticated", "role": "authenticated", "expires_at": float64(testStart.Add(5 * time.Minute).Unix())}}, drain(session))
	assert.Equal(t, "user-a", session.Caller().UserID)
}

func TestATokenOfAnEndedSessionSignsNobodyIn(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.revoke("credential-b")

	handle(session, authMessage("token-b"))

	assert.Equal(t, "session_ended", drain(session)[0]["reason"])
	assert.Equal(t, callerrole.Anonymous, session.Caller().Role)
	assert.NoError(t, session.EndReason())
}

func TestATokenThatCannotBeCheckedClosesTheConnection(t *testing.T) {
	pages := newPages()
	pages.credentials.fail = true
	session := pages.open("")

	handle(session, authMessage("token-a"), `{"type":"ping"}`)

	require.ErrorIs(t, session.EndReason(), ErrSessionUnchecked)
	assert.Empty(t, drain(session), "nothing is answered as anon")
}

func TestWithoutACheckerARealtimeTokenIsRefused(t *testing.T) {
	session := newTestSession(sessionSetup{tokens: fakeTokens{"token": page("user-a", time.Minute, "credential-a")}})

	handle(session, authMessage("token"))

	assert.ErrorIs(t, session.EndReason(), ErrSessionUnchecked)
}

func TestOneCheckCoversEveryPage(t *testing.T) {
	pages := newPages()
	first, second, other := pages.open("token-a"), pages.open("token-a2"), pages.open("token-b")
	withAccessToken, withoutUser := pages.open("access"), pages.open("")
	pages.credentials.asked = nil
	pages.revoke("credential-a")

	pages.watch.Check(t.Context())

	require.Len(t, pages.credentials.asked, 1)
	assert.ElementsMatch(t, []string{"credential-a", "credential-b"}, pages.credentials.asked[0])
	require.ErrorIs(t, first.EndReason(), ErrSessionEnded)
	require.ErrorIs(t, second.EndReason(), ErrSessionEnded)
	for _, open := range []*Session{other, withAccessToken, withoutUser} {
		assert.NoError(t, open.EndReason())
	}
}

func TestNothingIsAskedWithoutAPage(t *testing.T) {
	pages := newPages()
	pages.open("access")

	pages.watch.Check(t.Context())

	assert.Empty(t, pages.credentials.asked)
}

func TestNothingQueuedIsSentOnceTheSessionEnded(t *testing.T) {
	pages := newPages()
	session, other := pages.open("token-a"), pages.open("token-b")
	pages.hub.Dispatch(t.Context(), inserted)
	pages.revoke("credential-a")

	pages.watch.Check(t.Context())

	assert.Empty(t, deliverable(session))
	assert.Equal(t, []string{"change"}, deliverable(other))
}

func TestAnEndedSessionNoLongerActs(t *testing.T) {
	pages := newPages()
	registry := channels.NewRegistry(sequence())
	other := newTestSession(sessionSetup{registry: registry})
	session := newTestSession(sessionSetup{registry: registry})
	handle(other, `{"type":"join","id":"a","topic":"room"}`)
	handle(session, `{"type":"join","id":"a","topic":"room"}`)
	drain(other)
	pages.hub.Add(session)
	session.end(ErrSessionEnded)

	handle(session, `{"type":"broadcast","id":"a","event":"late"}`)

	assert.Empty(t, drain(other))
}

// The checks fail from the start of the outage. The last one that succeeded began at testStart.
func TestAnOutageOfTheChecksClosesThePagesAfterFourSeconds(t *testing.T) {
	pages := newPages()
	session, withAccessToken := pages.open("token-a"), pages.open("access")
	pages.credentials.fail = true

	pages.advance(2 * time.Second)
	pages.watch.Check(t.Context())
	afterTwo := session.EndReason()
	pages.advance(2 * time.Second)
	pages.watch.Check(t.Context())

	require.NoError(t, afterTwo)
	require.ErrorIs(t, session.EndReason(), ErrSessionUnchecked)
	assert.NoError(t, withAccessToken.EndReason())
}

func TestAShortOutageClosesNothing(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.credentials.fail = true
	pages.advance(2 * time.Second)
	pages.watch.Check(t.Context())
	pages.credentials.fail = false
	pages.advance(time.Second)

	pages.watch.Check(t.Context())
	pages.advance(3 * time.Second)
	pages.hub.Dispatch(t.Context(), inserted)

	assert.Equal(t, []string{"change"}, deliverable(session))
}

// A check proves what was true when it began, not when its answer came.
func TestALateAnswerIsWorthNothing(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.advance(2 * time.Second)
	pages.credentials.duration = 4 * time.Second

	pages.watch.Check(t.Context())

	assert.ErrorIs(t, session.EndReason(), ErrSessionUnchecked)
}

func TestMessagesExpireEvenWhenNoCheckRuns(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.hub.Dispatch(t.Context(), inserted)

	pages.advance(4 * time.Second)

	assert.Empty(t, deliverable(session))
	assert.ErrorIs(t, session.EndReason(), ErrSessionUnchecked)
}

func TestANewTokenOfTheSamePageLosesNothing(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.hub.Dispatch(t.Context(), inserted)
	pages.advance(3 * time.Second)

	handle(session, authMessage("token-a2"))
	pages.advance(3 * time.Second)

	assert.Equal(t, []string{"change", "authenticated"}, deliverable(session))
	require.NoError(t, session.EndReason())
}

// The old credential is not checked any more once the page uses another one.
func TestMessagesOfThePreviousUserExpireAndTheClientIsTold(t *testing.T) {
	changes := map[string]string{"another user": authMessage("token-b"), "signed out": authMessage(""), "access token": authMessage("access")}
	for name, message := range changes {
		t.Run(name, func(t *testing.T) {
			pages := newPages()
			session := pages.open("token-a")
			pages.hub.Dispatch(t.Context(), inserted)
			pages.hub.Dispatch(t.Context(), inserted)

			handle(session, message)
			pages.revoke("credential-a")
			pages.advance(2 * time.Second)
			pages.watch.Check(t.Context())
			pages.advance(2 * time.Second)

			assert.Equal(t, []string{"authenticated", "error"}, deliverable(session), "the error is changes_missed, once")
			assert.NoError(t, session.EndReason())
		})
	}
}

// The caller can change while the row is read for the previous one.
func TestAChangeReadForThePreviousUserExpiresWithThem(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.catalog.duringRow = func() { handle(session, authMessage("token-b")) }

	pages.hub.Dispatch(t.Context(), inserted)
	pages.advance(2 * time.Second)
	pages.watch.Check(t.Context())
	pages.advance(2 * time.Second)

	assert.NotContains(t, deliverable(session), "change")
}

func TestWhenItsTokenExpiresThePageGoesBackToItsKey(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.advance(5 * time.Minute)

	role := session.Caller().Role
	pages.credentials.asked = nil
	pages.watch.Check(t.Context())

	assert.Equal(t, callerrole.Anonymous, role)
	assert.Empty(t, pages.credentials.asked)
	assert.NoError(t, session.EndReason())
}

func TestTheWatchChecksUntilItIsStopped(t *testing.T) {
	pages := newPages()
	session := pages.open("token-a")
	pages.revoke("credential-a")
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	startedAt := time.Now()

	go func() { defer close(stopped); pages.watch.Run(ctx) }()

	select {
	case <-session.Ended().Done():
		assert.Less(t, time.Since(startedAt), 3*time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("the session was not ended")
	}
	cancel()
	<-stopped
}
