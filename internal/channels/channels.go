// Package channels relays messages between the clients of a channel: broadcasts, which are
// forgotten once delivered, and presence, the state each client declares while it stays.
// Channels live in the memory of one instance (decision 0020).
package channels

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/baseveo/baseveo-go/callerrole"
)

// ErrNotAllowed reports a broadcast or a presence the member's rights do not allow.
var ErrNotAllowed = errors.New("not allowed in this channel")

// Rights say what a member may do in a channel. For a private channel, the row level security
// policies of realtime.messages decide them.
type Rights struct {
	ReceiveBroadcast bool
	SendBroadcast    bool
	ReceivePresence  bool
	SendPresence     bool
}

// AllRights are the rights in a public channel.
var AllRights = Rights{ReceiveBroadcast: true, SendBroadcast: true, ReceivePresence: true, SendPresence: true}

// MayJoin reports whether the rights let a client receive anything in the channel.
func (rights Rights) MayJoin() bool { return rights.ReceiveBroadcast || rights.ReceivePresence }

// Authorizer reads a caller's rights in a private channel.
type Authorizer interface {
	Authorize(ctx context.Context, caller callerrole.Caller, topic string) (Rights, error)
}

// Recipient receives the messages of the channels it joined, without blocking.
type Recipient interface {
	Send(message []byte)
}

// Entry is one connection's presence under a key.
type Entry struct {
	Reference string          `json:"presence_ref"`
	Payload   json.RawMessage `json:"payload"`
}

// State is a channel's presence: the entries of each key.
type State map[string][]Entry

// JoinRequest describes a client entering a channel.
type JoinRequest struct {
	// ID is the client's name for the channel, used in every message about it.
	ID      string
	Topic   string
	Private bool
	// Self sends a member its own broadcasts.
	Self bool
	// PresenceKey groups the presence of a client's connections; a random key when empty.
	PresenceKey string
	Rights      Rights
}

// key separates a public channel from the private channel of the same topic, so that public
// members never receive what is sent in the private one.
type key struct {
	topic   string
	private bool
}

type channel struct {
	members map[*Membership]struct{}
}

// Registry holds the channels of the instance.
type Registry struct {
	newReference func() string

	mutex    sync.Mutex
	channels map[key]*channel
}

// NewRegistry returns an empty registry. newReference returns unique random strings, used for
// presence references and presence keys.
func NewRegistry(newReference func() string) *Registry {
	return &Registry{newReference: newReference, channels: map[key]*channel{}}
}

// Membership is one client in one channel. Its fields other than registry, key, id, recipient,
// self and presenceKey are guarded by the registry's mutex.
type Membership struct {
	registry    *Registry
	key         key
	id          string
	recipient   Recipient
	self        bool
	presenceKey string

	rights   Rights
	presence *Entry
}

// Join adds recipient to the channel and sends it joined, then the presence state when it may
// receive presence. Both are sent under the registry's lock, so that no presence change can
// come between the state and the changes that follow it.
func (registry *Registry) Join(recipient Recipient, request JoinRequest) *Membership {
	presenceKey := request.PresenceKey
	if presenceKey == "" {
		presenceKey = registry.newReference()
	}
	membership := &Membership{
		registry: registry, key: key{topic: request.Topic, private: request.Private}, id: request.ID,
		recipient: recipient, self: request.Self, presenceKey: presenceKey, rights: request.Rights,
	}

	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	found, exists := registry.channels[membership.key]
	if !exists {
		found = &channel{members: map[*Membership]struct{}{}}
		registry.channels[membership.key] = found
	}
	found.members[membership] = struct{}{}
	recipient.Send(encode(joinedMessage{Type: "joined", ID: request.ID, PresenceKey: presenceKey}))
	if request.Rights.ReceivePresence {
		recipient.Send(encode(stateMessage{Type: "presence_state", ID: request.ID, State: found.state()}))
	}
	return membership
}

// Leave removes the member and its presence. Leaving twice does nothing.
func (membership *Membership) Leave() {
	registry := membership.registry
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	found, exists := registry.channels[membership.key]
	if !exists {
		return
	}
	if _, member := found.members[membership]; !member {
		return
	}
	membership.untrackLocked(found)
	delete(found.members, membership)
	if len(found.members) == 0 {
		delete(registry.channels, membership.key)
	}
}

// Broadcast sends payload under event to the members that may receive broadcasts, the sender
// only when it joined with self.
func (membership *Membership) Broadcast(event string, payload json.RawMessage) error {
	registry := membership.registry
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if !membership.rights.SendBroadcast {
		return ErrNotAllowed
	}
	found, exists := registry.channels[membership.key]
	if !exists {
		return nil
	}
	for member := range found.members {
		if !member.rights.ReceiveBroadcast || (member == membership && !membership.self) {
			continue
		}
		member.recipient.Send(encode(broadcastMessage{Type: "broadcast", ID: member.id, Event: event, Payload: payload}))
	}
	return nil
}

// Track sets the member's presence to payload, replacing the one it had.
func (membership *Membership) Track(payload json.RawMessage) error {
	registry := membership.registry
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if !membership.rights.SendPresence {
		return ErrNotAllowed
	}
	found, exists := registry.channels[membership.key]
	if !exists {
		return nil
	}
	leaves := State{}
	if membership.presence != nil {
		leaves[membership.presenceKey] = []Entry{*membership.presence}
	}
	membership.presence = &Entry{Reference: registry.newReference(), Payload: payload}
	found.announce(State{membership.presenceKey: {*membership.presence}}, leaves)
	return nil
}

// Untrack removes the member's presence, if it has one.
func (membership *Membership) Untrack() {
	registry := membership.registry
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	if found, exists := registry.channels[membership.key]; exists {
		membership.untrackLocked(found)
	}
}

// SetRights replaces the member's rights, after its identity changed. A member that may no
// longer send presence loses it; one that may now receive presence gets the full state.
func (membership *Membership) SetRights(rights Rights) {
	registry := membership.registry
	registry.mutex.Lock()
	defer registry.mutex.Unlock()
	found, exists := registry.channels[membership.key]
	if !exists {
		return
	}
	previous := membership.rights
	membership.rights = rights
	if !rights.SendPresence {
		membership.untrackLocked(found)
	}
	if rights.ReceivePresence && !previous.ReceivePresence {
		membership.recipient.Send(encode(stateMessage{Type: "presence_state", ID: membership.id, State: found.state()}))
	}
}

// Private reports whether the member is in a private channel.
func (membership *Membership) Private() bool { return membership.key.private }

// Topic is the channel's topic.
func (membership *Membership) Topic() string { return membership.key.topic }

func (membership *Membership) untrackLocked(found *channel) {
	if membership.presence == nil {
		return
	}
	leaves := State{membership.presenceKey: {*membership.presence}}
	membership.presence = nil
	found.announce(State{}, leaves)
}

// announce sends a presence change to the members that may receive presence.
func (found *channel) announce(joins, leaves State) {
	for member := range found.members {
		if member.rights.ReceivePresence {
			member.recipient.Send(encode(diffMessage{Type: "presence_diff", ID: member.id, Joins: joins, Leaves: leaves}))
		}
	}
}

func (found *channel) state() State {
	state := State{}
	for member := range found.members {
		if member.presence != nil {
			state[member.presenceKey] = append(state[member.presenceKey], *member.presence)
		}
	}
	return state
}

type joinedMessage struct {
	Type        string `json:"type"`
	ID          string `json:"id"`
	PresenceKey string `json:"presence_key"`
}

type broadcastMessage struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

type stateMessage struct {
	Type  string `json:"type"`
	ID    string `json:"id"`
	State State  `json:"state"`
}

type diffMessage struct {
	Type   string `json:"type"`
	ID     string `json:"id"`
	Joins  State  `json:"joins"`
	Leaves State  `json:"leaves"`
}

func encode(message any) []byte {
	encoded, err := json.Marshal(message)
	if err != nil {
		// The messages hold strings and payloads the session checked as JSON objects.
		panic("encode channel message: " + err.Error())
	}
	return encoded
}
