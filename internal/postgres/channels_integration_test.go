//go:build integration

package postgres_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// roomPolicies let a user receive broadcasts and presence in their own room, and send only
// broadcasts there; a policy with a cast fails on topics that are not numbered.
const roomPolicies = `
	CREATE POLICY read_own_room ON realtime.messages FOR SELECT TO authenticated
		USING (topic = 'room:' || baseveo.user_id());
	CREATE POLICY write_own_room ON realtime.messages FOR INSERT TO authenticated
		WITH CHECK (topic = 'room:' || baseveo.user_id() AND extension = 'broadcast');
	CREATE POLICY read_numbered ON realtime.messages FOR SELECT TO anon
		USING (split_part(topic, ':', 2)::int > 0)`

func TestAuthorizeFollowsThePoliciesOfRealtimeMessages(t *testing.T) {
	tests := []struct {
		name   string
		caller callerrole.Caller
		topic  string
		want   channels.Rights
	}{
		{name: "own room", caller: alice, topic: "room:" + aliceID, want: channels.Rights{ReceiveBroadcast: true, ReceivePresence: true, SendBroadcast: true}},
		{name: "someone else's room", caller: bob, topic: "room:" + aliceID, want: channels.Rights{}},
		{name: "policy that fails on the topic", caller: callerrole.Caller{Role: callerrole.Anonymous}, topic: "lobby:main", want: channels.Rights{}},
		{name: "policy that accepts the topic", caller: callerrole.Caller{Role: callerrole.Anonymous}, topic: "lobby:3", want: channels.Rights{ReceiveBroadcast: true, ReceivePresence: true}},
		{name: "service role bypasses the policies", caller: callerrole.Caller{Role: callerrole.Service}, topic: "anything", want: channels.AllRights},
	}
	_, pool, catalog := setUp(t)
	_, err := pool.Exec(t.Context(), roomPolicies)
	require.NoError(t, err)

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rights, err := catalog.Authorize(t.Context(), test.caller, test.topic)

			require.NoError(t, err)
			assert.Equal(t, test.want, rights)
		})
	}
}

func TestAuthorizeLeavesRealtimeMessagesEmpty(t *testing.T) {
	_, pool, catalog := setUp(t)

	_, err := catalog.Authorize(t.Context(), alice, "room:"+aliceID)

	require.NoError(t, err)
	var count int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM realtime.messages").Scan(&count))
	assert.Zero(t, count)
}

func TestWithoutAPolicyAPrivateChannelIsClosed(t *testing.T) {
	_, _, catalog := setUp(t)

	rights, err := catalog.Authorize(t.Context(), alice, "room:"+aliceID)

	require.NoError(t, err)
	assert.Equal(t, channels.Rights{}, rights)
}
