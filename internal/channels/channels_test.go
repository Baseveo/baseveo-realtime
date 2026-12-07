package channels_test

import (
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// inbox records what a member receives, decoded.
type inbox struct {
	mutex    sync.Mutex
	messages []map[string]any
}

func (box *inbox) Send(message []byte) {
	var decoded map[string]any
	if err := json.Unmarshal(message, &decoded); err != nil {
		panic(err)
	}
	box.mutex.Lock()
	defer box.mutex.Unlock()
	box.messages = append(box.messages, decoded)
}

// take returns the messages received since the last call.
func (box *inbox) take() []map[string]any {
	box.mutex.Lock()
	defer box.mutex.Unlock()
	taken := box.messages
	box.messages = nil
	return taken
}

// counter returns ref-1, ref-2…, so presence references are predictable.
func counter() func() string {
	next := 0
	return func() string {
		next++
		return "ref-" + strconv.Itoa(next)
	}
}

var receiveOnly = channels.Rights{ReceiveBroadcast: true, ReceivePresence: true}

func join(registry *channels.Registry, box *inbox, id, presenceKey string, rights channels.Rights) *channels.Membership {
	membership := registry.Join(box, channels.JoinRequest{ID: id, Topic: "room:1", PresenceKey: presenceKey, Rights: rights})
	box.take()
	return membership
}

func TestJoiningSendsJoinedThenThePresenceState(t *testing.T) {
	registry := channels.NewRegistry(counter())
	first := &inbox{}
	tracked := join(registry, first, "a", "alice", channels.AllRights)
	require.NoError(t, tracked.Track(json.RawMessage(`{"status":"online"}`)))
	second := &inbox{}

	registry.Join(second, channels.JoinRequest{ID: "b", Topic: "room:1", PresenceKey: "bob", Rights: channels.AllRights})

	assert.Equal(t, []map[string]any{
		{"type": "joined", "id": "b", "presence_key": "bob"},
		{"type": "presence_state", "id": "b", "state": map[string]any{
			"alice": []any{map[string]any{"presence_ref": "ref-1", "payload": map[string]any{"status": "online"}}},
		}},
	}, second.take())
}

func TestJoiningWithoutAPresenceKeyGetsARandomOne(t *testing.T) {
	registry := channels.NewRegistry(counter())
	box := &inbox{}

	registry.Join(box, channels.JoinRequest{ID: "a", Topic: "room:1", Rights: channels.Rights{ReceiveBroadcast: true}})

	assert.Equal(t, []map[string]any{{"type": "joined", "id": "a", "presence_key": "ref-1"}}, box.take())
}

func TestABroadcastReachesTheOtherMembersUnderTheirOwnID(t *testing.T) {
	registry := channels.NewRegistry(counter())
	sender, receiver := &inbox{}, &inbox{}
	membership := join(registry, sender, "mine", "", channels.AllRights)
	join(registry, receiver, "theirs", "", receiveOnly)

	err := membership.Broadcast("cursor", json.RawMessage(`{"x":1}`))

	require.NoError(t, err)
	assert.Empty(t, sender.take())
	assert.Equal(t, []map[string]any{
		{"type": "broadcast", "id": "theirs", "event": "cursor", "payload": map[string]any{"x": float64(1)}},
	}, receiver.take())
}

func TestASenderWithSelfReceivesItsOwnBroadcast(t *testing.T) {
	registry := channels.NewRegistry(counter())
	sender := &inbox{}
	membership := registry.Join(sender, channels.JoinRequest{ID: "mine", Topic: "room:1", Self: true, Rights: channels.AllRights})
	sender.take()

	require.NoError(t, membership.Broadcast("ping", json.RawMessage(`{}`)))

	assert.Equal(t, []map[string]any{{"type": "broadcast", "id": "mine", "event": "ping", "payload": map[string]any{}}}, sender.take())
}

func TestRightsLimitWhatAMemberSendsAndReceives(t *testing.T) {
	tests := []struct {
		name          string
		senderRights  channels.Rights
		receiverRight channels.Rights
		wantError     error
		wantDelivered bool
	}{
		{name: "allowed both ways", senderRights: channels.AllRights, receiverRight: receiveOnly, wantDelivered: true},
		{name: "sender may not send", senderRights: receiveOnly, receiverRight: receiveOnly, wantError: channels.ErrNotAllowed},
		{name: "receiver only sees presence", senderRights: channels.AllRights, receiverRight: channels.Rights{ReceivePresence: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			registry := channels.NewRegistry(counter())
			sender, receiver := &inbox{}, &inbox{}
			membership := join(registry, sender, "a", "", test.senderRights)
			join(registry, receiver, "b", "", test.receiverRight)

			err := membership.Broadcast("message", json.RawMessage(`{}`))

			require.ErrorIs(t, err, test.wantError)
			assert.Equal(t, test.wantDelivered, len(receiver.take()) == 1)
		})
	}
}

func TestAPublicMemberNeverReceivesWhatIsSentInThePrivateChannel(t *testing.T) {
	registry := channels.NewRegistry(counter())
	public, private := &inbox{}, &inbox{}
	join(registry, public, "a", "", channels.AllRights)
	sender := registry.Join(private, channels.JoinRequest{ID: "b", Topic: "room:1", Private: true, Rights: channels.AllRights})

	require.NoError(t, sender.Broadcast("secret", json.RawMessage(`{}`)))

	assert.Empty(t, public.take())
}

func TestTrackingAgainReplacesThePresence(t *testing.T) {
	registry := channels.NewRegistry(counter())
	box := &inbox{}
	membership := join(registry, box, "a", "alice", channels.AllRights)
	require.NoError(t, membership.Track(json.RawMessage(`{"n":1}`)))
	box.take()

	require.NoError(t, membership.Track(json.RawMessage(`{"n":2}`)))

	assert.Equal(t, []map[string]any{{
		"type": "presence_diff", "id": "a",
		"joins":  map[string]any{"alice": []any{map[string]any{"presence_ref": "ref-2", "payload": map[string]any{"n": float64(2)}}}},
		"leaves": map[string]any{"alice": []any{map[string]any{"presence_ref": "ref-1", "payload": map[string]any{"n": float64(1)}}}},
	}}, box.take())
}

func TestLeavingRemovesThePresence(t *testing.T) {
	registry := channels.NewRegistry(counter())
	leaver, stayer := &inbox{}, &inbox{}
	membership := join(registry, leaver, "a", "alice", channels.AllRights)
	join(registry, stayer, "b", "bob", channels.AllRights)
	require.NoError(t, membership.Track(json.RawMessage(`{}`)))
	stayer.take()

	membership.Leave()

	assert.Equal(t, []map[string]any{{
		"type": "presence_diff", "id": "b", "joins": map[string]any{},
		"leaves": map[string]any{"alice": []any{map[string]any{"presence_ref": "ref-1", "payload": map[string]any{}}}},
	}}, stayer.take())
}

func TestUntrackingWithoutPresenceSendsNothing(t *testing.T) {
	registry := channels.NewRegistry(counter())
	box := &inbox{}
	membership := join(registry, box, "a", "alice", channels.AllRights)

	membership.Untrack()

	assert.Empty(t, box.take())
}

func TestTwoConnectionsSharingAKeyAppearAsTwoEntries(t *testing.T) {
	registry := channels.NewRegistry(counter())
	firstTab, secondTab := join(registry, &inbox{}, "a", "alice", channels.AllRights), join(registry, &inbox{}, "a", "alice", channels.AllRights)
	require.NoError(t, firstTab.Track(json.RawMessage(`{"tab":1}`)))
	require.NoError(t, secondTab.Track(json.RawMessage(`{"tab":2}`)))
	newcomer := &inbox{}

	registry.Join(newcomer, channels.JoinRequest{ID: "c", Topic: "room:1", Rights: receiveOnly})

	state := newcomer.take()[1]["state"].(map[string]any)
	assert.Len(t, state["alice"], 2)
}

func TestLosingTheRightToSendPresenceRemovesIt(t *testing.T) {
	registry := channels.NewRegistry(counter())
	box, watcher := &inbox{}, &inbox{}
	membership := join(registry, box, "a", "alice", channels.AllRights)
	join(registry, watcher, "b", "", receiveOnly)
	require.NoError(t, membership.Track(json.RawMessage(`{}`)))
	watcher.take()

	membership.SetRights(receiveOnly)

	diff := watcher.take()
	require.Len(t, diff, 1)
	assert.Contains(t, diff[0]["leaves"], "alice")
}

func TestGainingTheRightToReceivePresenceSendsTheState(t *testing.T) {
	registry := channels.NewRegistry(counter())
	box := &inbox{}
	membership := join(registry, box, "a", "", channels.Rights{ReceiveBroadcast: true})

	membership.SetRights(receiveOnly)

	assert.Equal(t, []map[string]any{{"type": "presence_state", "id": "a", "state": map[string]any{}}}, box.take())
}
