package changes

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
)

func TestSubscribeAcceptsAValidSubscription(t *testing.T) {
	tests := []struct {
		name    string
		message string
	}{
		{name: "every event", message: `{"type":"subscribe","id":"a","table":"notes"}`},
		{name: "one event", message: `{"type":"subscribe","id":"a","table":"notes","event":"INSERT"}`},
		{name: "filtered", message: `{"type":"subscribe","id":"a","table":"notes","filter":"owner=eq.42"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{})

			session.Handle(context.Background(), []byte(test.message))

			assert.Equal(t, []map[string]any{{"type": "subscribed", "id": "a"}}, drain(session))
		})
	}
}

func TestSubscribeRefusesWhatTheClientCanFix(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		wantCode string
	}{
		{name: "missing id", message: `{"type":"subscribe","table":"notes"}`, wantCode: "invalid_message"},
		{name: "id too long", message: `{"type":"subscribe","id":"` + strings.Repeat("x", 65) + `","table":"notes"}`, wantCode: "invalid_message"},
		{name: "unknown event", message: `{"type":"subscribe","id":"a","table":"notes","event":"TRUNCATE"}`, wantCode: "invalid_message"},
		{name: "unknown table", message: `{"type":"subscribe","id":"a","table":"ghosts"}`, wantCode: "not_found"},
		{name: "table outside the publication", message: `{"type":"subscribe","id":"a","table":"private"}`, wantCode: "table_not_published"},
		{name: "table without primary key", message: `{"type":"subscribe","id":"a","table":"log"}`, wantCode: "no_primary_key"},
		{name: "filter without operator", message: `{"type":"subscribe","id":"a","table":"notes","filter":"owner=42"}`, wantCode: "invalid_filter"},
		{name: "filter on an unknown column", message: `{"type":"subscribe","id":"a","table":"notes","filter":"secret=eq.1"}`, wantCode: "invalid_filter"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{})

			session.Handle(context.Background(), []byte(test.message))

			messages := drain(session)
			require.Len(t, messages, 1)
			assert.Equal(t, "error", messages[0]["type"])
			assert.Equal(t, test.wantCode, messages[0]["code"])
		})
	}
}

func TestSubscribeRefusesARoleWithoutSelect(t *testing.T) {
	catalog := newCatalog()
	catalog.readers["notes"] = []string{callerrole.Authenticated}
	session := newTestSession(sessionSetup{catalog: catalog})

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))

	assert.Equal(t, "permission_denied", drain(session)[0]["code"])
}

func TestADeleteSubscriptionFilteredOutsideTheKeyDependsOnRowSecurity(t *testing.T) {
	tests := []struct {
		name          string
		seeingAllRows []string
		message       string
		wantType      string
	}{
		{name: "limited role, filter outside the key", message: `{"type":"subscribe","id":"a","table":"notes","event":"DELETE","filter":"owner=eq.42"}`, wantType: "error"},
		{name: "limited role, filter on the key", message: `{"type":"subscribe","id":"a","table":"notes","event":"DELETE","filter":"id=eq.1"}`, wantType: "subscribed"},
		{name: "role seeing every row", seeingAllRows: []string{callerrole.Anonymous}, message: `{"type":"subscribe","id":"a","table":"notes","event":"DELETE","filter":"owner=eq.42"}`, wantType: "subscribed"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			catalog.seeingAllRows = map[string][]string{"notes": test.seeingAllRows}
			session := newTestSession(sessionSetup{catalog: catalog})

			session.Handle(context.Background(), []byte(test.message))

			assert.Equal(t, test.wantType, drain(session)[0]["type"])
		})
	}
}

func TestSubscribeRefusesATakenID(t *testing.T) {
	session := newTestSession(sessionSetup{})
	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))
	drain(session)

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))

	assert.Equal(t, "duplicate_id", drain(session)[0]["code"])
}

func TestSubscribeRefusesMoreThanTheLimit(t *testing.T) {
	session := newTestSession(sessionSetup{})
	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))
	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"b","table":"notes"}`))
	drain(session)

	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"c","table":"notes"}`))

	assert.Equal(t, "too_many_subscriptions", drain(session)[0]["code"])
}

func TestUnsubscribeRemovesTheSubscription(t *testing.T) {
	session := newTestSession(sessionSetup{})
	session.Handle(context.Background(), []byte(`{"type":"subscribe","id":"a","table":"notes"}`))
	drain(session)

	session.Handle(context.Background(), []byte(`{"type":"unsubscribe","id":"a"}`))

	assert.Equal(t, []map[string]any{{"type": "unsubscribed", "id": "a"}}, drain(session))
	assert.Empty(t, session.matching(Change{Table: "notes", Event: Insert}))
}

func TestUnsubscribeReportsAnUnknownID(t *testing.T) {
	session := newTestSession(sessionSetup{})

	session.Handle(context.Background(), []byte(`{"type":"unsubscribe","id":"a"}`))

	assert.Equal(t, "not_found", drain(session)[0]["code"])
}

func TestAuthWithAValidTokenSignsTheUserIn(t *testing.T) {
	expiry := testStart.Add(time.Hour)
	session := newTestSession(sessionSetup{tokens: fakeTokens{"good": {UserID: "user-1", ExpiresAt: expiry}}})

	session.Handle(context.Background(), []byte(`{"type":"auth","access_token":"good"}`))

	assert.Equal(t, []map[string]any{{"type": "authenticated", "role": "authenticated", "expires_at": float64(expiry.Unix())}}, drain(session))
	assert.Equal(t, callerrole.Caller{Role: callerrole.Authenticated, UserID: "user-1"}, session.Caller())
}

func TestASignedInSessionActsWithTheTokensMetadata(t *testing.T) {
	session := newTestSession(sessionSetup{tokens: fakeTokens{"good": {
		UserID: "user-1", ExpiresAt: testStart.Add(time.Hour), UserMetadata: `{"name":"Alice"}`, AppMetadata: `{"plan":"pro"}`,
	}}})

	session.Handle(context.Background(), []byte(`{"type":"auth","access_token":"good"}`))

	assert.Equal(t, callerrole.Caller{
		Role: callerrole.Authenticated, UserID: "user-1", UserMetadata: `{"name":"Alice"}`, AppMetadata: `{"plan":"pro"}`,
	}, session.Caller())
}

func TestASignedInSessionActsWithTheTokensClaims(t *testing.T) {
	session := newTestSession(sessionSetup{tokens: fakeTokens{"good": {
		UserID: "user-1", ExpiresAt: testStart.Add(time.Hour), Claims: `{"sub":"user-1","aal":"aal2"}`,
	}}})

	session.Handle(context.Background(), []byte(`{"type":"auth","access_token":"good"}`))

	assert.Equal(t, callerrole.Caller{Role: callerrole.Authenticated, UserID: "user-1", Claims: `{"sub":"user-1","aal":"aal2"}`}, session.Caller())
}

func TestAuthWithABadTokenFallsBackToTheAPIKeyRole(t *testing.T) {
	session := newTestSession(sessionSetup{
		user:   &SignedIn{UserID: "user-1", ExpiresAt: testStart.Add(time.Hour)},
		tokens: fakeTokens{},
	})

	session.Handle(context.Background(), []byte(`{"type":"auth","access_token":"forged"}`))

	assert.Equal(t, "invalid_token", drain(session)[0]["code"])
	assert.Equal(t, anonymous, session.Caller())
}

func TestAuthWithAnEmptyTokenSignsTheUserOut(t *testing.T) {
	session := newTestSession(sessionSetup{user: &SignedIn{UserID: "user-1", ExpiresAt: testStart.Add(time.Hour)}})

	session.Handle(context.Background(), []byte(`{"type":"auth","access_token":""}`))

	assert.Equal(t, []map[string]any{{"type": "authenticated", "role": "anon"}}, drain(session))
	assert.Equal(t, anonymous, session.Caller())
}

func TestAnExpiredTokenFallsBackToTheAPIKeyRoleAndTellsTheClient(t *testing.T) {
	clock := &fakeClock{current: testStart}
	session := newTestSession(sessionSetup{clock: clock, user: &SignedIn{UserID: "user-1", ExpiresAt: testStart.Add(time.Minute)}})
	clock.set(testStart.Add(time.Minute))

	caller := session.Caller()

	assert.Equal(t, anonymous, caller)
	assert.Equal(t, "token_expired", drain(session)[0]["code"])
}

func TestPingIsAnsweredWithItsReference(t *testing.T) {
	session := newTestSession(sessionSetup{})

	session.Handle(context.Background(), []byte(`{"type":"ping","ref":"7"}`))

	assert.Equal(t, []map[string]any{{"type": "pong", "ref": "7"}}, drain(session))
}

func TestMalformedMessagesAreReported(t *testing.T) {
	tests := []struct {
		name    string
		message string
	}{
		{name: "not JSON", message: `hello`},
		{name: "unknown type", message: `{"type":"dance"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{})

			session.Handle(context.Background(), []byte(test.message))

			assert.Equal(t, "invalid_message", drain(session)[0]["code"])
		})
	}
}

func TestAFullOutboxMarksTheSessionAsOverflowed(t *testing.T) {
	session := newTestSession(sessionSetup{outbox: 1})
	session.Send([]byte(`{}`))

	session.Send([]byte(`{}`))

	assert.True(t, isClosed(session.Overflowed()))
}

func isClosed(channel <-chan struct{}) bool {
	select {
	case <-channel:
		return true
	default:
		return false
	}
}
