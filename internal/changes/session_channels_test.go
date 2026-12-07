package changes

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

func handle(session *Session, messages ...string) {
	for _, message := range messages {
		session.Handle(context.Background(), []byte(message))
	}
}

func TestJoiningAPublicChannelNeedsNoPolicy(t *testing.T) {
	session := newTestSession(sessionSetup{})

	handle(session, `{"type":"join","id":"a","topic":"room:1","presence_key":"alice"}`)

	assert.Equal(t, []map[string]any{
		{"type": "joined", "id": "a", "presence_key": "alice"},
		{"type": "presence_state", "id": "a", "state": map[string]any{}},
	}, drain(session))
}

func TestJoinRefusesWhatTheClientCanFix(t *testing.T) {
	tests := []struct {
		name       string
		message    string
		wantReason string
	}{
		{name: "missing id", message: `{"type":"join","topic":"room"}`, wantReason: "invalid_id"},
		{name: "missing topic", message: `{"type":"join","id":"a"}`, wantReason: "invalid_topic"},
		{name: "control character in topic", message: `{"type":"join","id":"a","topic":"room\n1"}`, wantReason: "invalid_topic"},
		{name: "presence key too long", message: `{"type":"join","id":"a","topic":"room","presence_key":"` + strings.Repeat("k", 256) + `"}`, wantReason: "invalid_presence_key"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{})

			handle(session, test.message)

			messages := drain(session)
			require.Len(t, messages, 1)
			assert.Equal(t, test.wantReason, messages[0]["reason"])
		})
	}
}

func TestAProjectCanForbidPublicChannels(t *testing.T) {
	session := newTestSession(sessionSetup{noPublicChannels: true})

	handle(session, `{"type":"join","id":"a","topic":"room"}`)

	assert.Equal(t, "public_channels_disabled", drain(session)[0]["reason"])
}

func TestPrivateChannelsFollowThePolicies(t *testing.T) {
	tests := []struct {
		name       string
		authorizer *fakeAuthorizer
		wantType   string
		wantCode   any
	}{
		{name: "allowed", authorizer: &fakeAuthorizer{rights: map[string]channels.Rights{callerrole.Anonymous: {ReceiveBroadcast: true}}}, wantType: "joined", wantCode: nil},
		{name: "no policy", authorizer: &fakeAuthorizer{}, wantType: "error", wantCode: "permission_denied"},
		{name: "may only send", authorizer: &fakeAuthorizer{rights: map[string]channels.Rights{callerrole.Anonymous: {SendBroadcast: true}}}, wantType: "error", wantCode: "permission_denied"},
		{name: "policies unreadable", authorizer: &fakeAuthorizer{fail: true}, wantType: "error", wantCode: "internal_error"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{authorizer: test.authorizer, noPublicChannels: true})

			handle(session, `{"type":"join","id":"a","topic":"room","private":true}`)

			messages := drain(session)
			assert.Equal(t, test.wantType, messages[0]["type"])
			assert.Equal(t, test.wantCode, messages[0]["code"], "code")
		})
	}
}

func TestChannelsAndSubscriptionsShareIDsAndTheLimit(t *testing.T) {
	tests := []struct {
		name     string
		messages []string
		wantCode string
	}{
		{name: "id of a subscription", messages: []string{`{"type":"subscribe","id":"a","table":"notes"}`, `{"type":"join","id":"a","topic":"room"}`}, wantCode: "duplicate_id"},
		{name: "id of a channel", messages: []string{`{"type":"join","id":"a","topic":"room"}`, `{"type":"subscribe","id":"a","table":"notes"}`}, wantCode: "duplicate_id"},
		{name: "over the limit", messages: []string{`{"type":"subscribe","id":"a","table":"notes"}`, `{"type":"join","id":"b","topic":"room"}`, `{"type":"join","id":"c","topic":"room"}`}, wantCode: "too_many_subscriptions"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{})

			handle(session, test.messages...)

			messages := drain(session)
			assert.Equal(t, test.wantCode, messages[len(messages)-1]["code"])
		})
	}
}

func TestABroadcastReachesTheOtherSessionsOfTheChannel(t *testing.T) {
	registry := channels.NewRegistry(sequence())
	sender, receiver := newTestSession(sessionSetup{registry: registry}), newTestSession(sessionSetup{registry: registry})
	handle(receiver, `{"type":"join","id":"r","topic":"room"}`)
	handle(sender, `{"type":"join","id":"s","topic":"room"}`)
	drain(sender)
	drain(receiver)

	handle(sender, `{"type":"broadcast","id":"s","event":"typing","payload":{ "user" : "alice" },"ref":"7"}`)

	assert.Equal(t, []map[string]any{{"type": "ack", "id": "s", "ref": "7"}}, drain(sender))
	assert.Equal(t, []map[string]any{
		{"type": "broadcast", "id": "r", "event": "typing", "payload": map[string]any{"user": "alice"}},
	}, drain(receiver))
}

func TestBroadcastRefusesWhatTheClientCanFix(t *testing.T) {
	tests := []struct {
		name       string
		message    string
		wantReason string
	}{
		{name: "unknown channel", message: `{"type":"broadcast","id":"other","event":"x"}`, wantReason: "unknown_channel"},
		{name: "missing event", message: `{"type":"broadcast","id":"a"}`, wantReason: "invalid_event"},
		{name: "payload not an object", message: `{"type":"broadcast","id":"a","event":"x","payload":[1]}`, wantReason: "invalid_payload"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := newTestSession(sessionSetup{})
			handle(session, `{"type":"join","id":"a","topic":"room"}`)
			drain(session)

			handle(session, test.message)

			assert.Equal(t, test.wantReason, drain(session)[0]["reason"])
		})
	}
}

func TestARefusedSendCarriesItsRef(t *testing.T) {
	session := newTestSession(sessionSetup{})
	handle(session, `{"type":"join","id":"a","topic":"room"}`)
	drain(session)

	handle(session, `{"type":"broadcast","id":"a","event":"","ref":"5"}`)

	assert.Equal(t, "5", drain(session)[0]["ref"])
}

func TestSendingWithoutTheRightIsRefused(t *testing.T) {
	tests := []struct {
		name       string
		message    string
		wantReason string
	}{
		{name: "broadcast", message: `{"type":"broadcast","id":"a","event":"x"}`, wantReason: "broadcast_not_allowed"},
		{name: "presence", message: `{"type":"track","id":"a","payload":{}}`, wantReason: "presence_not_allowed"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			authorizer := &fakeAuthorizer{rights: map[string]channels.Rights{callerrole.Anonymous: {ReceiveBroadcast: true}}}
			session := newTestSession(sessionSetup{authorizer: authorizer})
			handle(session, `{"type":"join","id":"a","topic":"room","private":true}`)
			drain(session)

			handle(session, test.message)

			assert.Equal(t, test.wantReason, drain(session)[0]["reason"])
		})
	}
}

func TestTrackingSharesThePresenceWithTheChannel(t *testing.T) {
	session := newTestSession(sessionSetup{})
	handle(session, `{"type":"join","id":"a","topic":"room","presence_key":"alice"}`)
	drain(session)

	handle(session, `{"type":"track","id":"a","payload":{"status":"online"}}`)

	assert.Equal(t, []map[string]any{{
		"type": "presence_diff", "id": "a", "leaves": map[string]any{},
		"joins": map[string]any{"alice": []any{map[string]any{"presence_ref": "ref-1", "payload": map[string]any{"status": "online"}}}},
	}}, drain(session))
}

func TestAPresenceOver4KiBIsRefused(t *testing.T) {
	session := newTestSession(sessionSetup{})
	handle(session, `{"type":"join","id":"a","topic":"room"}`)
	drain(session)

	handle(session, `{"type":"track","id":"a","payload":{"text":"`+strings.Repeat("x", 4096)+`"}}`)

	messages := drain(session)
	require.Len(t, messages, 1)
	assert.Equal(t, "invalid_message", messages[0]["code"])
}

func TestLeavingAChannelFreesItsID(t *testing.T) {
	session := newTestSession(sessionSetup{})
	handle(session, `{"type":"join","id":"a","topic":"room"}`, `{"type":"leave","id":"a"}`)
	drain(session)

	handle(session, `{"type":"join","id":"a","topic":"other"}`)

	assert.Equal(t, "joined", drain(session)[0]["type"])
}

func TestAClosedConnectionLeavesItsPresence(t *testing.T) {
	registry := channels.NewRegistry(sequence())
	leaving, staying := newTestSession(sessionSetup{registry: registry}), newTestSession(sessionSetup{registry: registry})
	handle(staying, `{"type":"join","id":"b","topic":"room"}`)
	handle(leaving, `{"type":"join","id":"a","topic":"room","presence_key":"alice"}`, `{"type":"track","id":"a"}`)
	drain(staying)

	leaving.LeaveChannels()

	messages := drain(staying)
	require.Len(t, messages, 1)
	assert.Contains(t, messages[0]["leaves"], "alice")
}

func TestAChangeOfIdentityClosesAPrivateChannelItNoLongerOpens(t *testing.T) {
	clock := &fakeClock{current: testStart}
	authorizer := &fakeAuthorizer{rights: map[string]channels.Rights{callerrole.Authenticated: channels.AllRights}}
	user := &SignedIn{UserID: "alice", ExpiresAt: testStart.Add(time.Minute)}
	session := newTestSession(sessionSetup{clock: clock, user: user, authorizer: authorizer})
	handle(session, `{"type":"join","id":"a","topic":"room","private":true}`)
	drain(session)

	clock.set(testStart.Add(2 * time.Minute))
	session.Refresh(context.Background())

	messages := drain(session)
	require.Len(t, messages, 2)
	assert.Equal(t, "token_expired", messages[0]["code"])
	assert.Equal(t, map[string]any{
		"type": "error", "id": "a", "code": "permission_denied", "reason": "channel_access_revoked",
		"message": `the anon role may no longer receive in channel "room"`,
	}, messages[1])
}

func TestSigningInUpdatesTheRightsInPrivateChannels(t *testing.T) {
	authorizer := &fakeAuthorizer{rights: map[string]channels.Rights{
		callerrole.Anonymous:     {ReceiveBroadcast: true},
		callerrole.Authenticated: channels.AllRights,
	}}
	tokens := fakeTokens{"alice-token": {UserID: "alice", ExpiresAt: testStart.Add(time.Hour)}}
	session := newTestSession(sessionSetup{authorizer: authorizer, tokens: tokens})
	handle(session, `{"type":"join","id":"a","topic":"room","private":true}`)
	drain(session)

	handle(session, `{"type":"auth","access_token":"alice-token"}`, `{"type":"broadcast","id":"a","event":"hello","ref":"1"}`)

	messages := drain(session)
	assert.Equal(t, "authenticated", messages[0]["type"])
	assert.Equal(t, "presence_state", messages[1]["type"])
	assert.Equal(t, map[string]any{"type": "ack", "id": "a", "ref": "1"}, messages[2])
}

func TestAClientSendingTooFastIsSlowedDown(t *testing.T) {
	clock := &fakeClock{current: testStart}
	session := newTestSession(sessionSetup{clock: clock, messagesLimit: 2})

	handle(session, `{"type":"ping"}`, `{"type":"ping"}`, `{"type":"ping"}`)
	clock.set(testStart.Add(time.Second))
	handle(session, `{"type":"ping"}`)

	messages := drain(session)
	require.Len(t, messages, 4)
	assert.Equal(t, "rate_limited", messages[2]["code"])
	assert.Equal(t, "pong", messages[3]["type"])
}
