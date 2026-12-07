package changes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/baseveo/baseveo-realtime/internal/channels"
)

// mayTakeLocked reports whether id is free for a new subscription or channel, and replies with
// the refusal when it is not. Subscriptions and channels share ids and the limit.
func (session *Session) mayTakeLocked(id string) bool {
	_, subscribed := session.subscriptions[id]
	_, joined := session.memberships[id]
	if subscribed || joined {
		session.reply(replyMessage{
			Type: "error", ID: id, Code: "duplicate_id", Parameter: "id",
			Message: fmt.Sprintf("a subscription or channel with id %q exists", id),
		})
		return false
	}
	if len(session.subscriptions)+len(session.memberships) >= session.options.MaxSubscriptions {
		session.reply(replyMessage{
			Type: "error", ID: id, Code: "too_many_subscriptions",
			Message: fmt.Sprintf("at most %d subscriptions and channels per connection", session.options.MaxSubscriptions),
		})
		return false
	}
	return true
}

func (session *Session) join(ctx context.Context, message clientMessage) {
	if refusal := checkJoin(message); refusal != nil {
		session.refuse(message, refusal)
		return
	}
	// Held from the rights check to the join, so a change of caller in between is not missed.
	session.refreshMutex.Lock()
	defer session.refreshMutex.Unlock()

	rights := channels.AllRights
	if message.Private {
		var err error
		rights, err = session.options.Authorizer.Authorize(ctx, session.Caller(), message.Topic)
		if err != nil {
			session.reply(replyMessage{Type: "error", ID: message.ID, Code: "internal_error", Message: "the channel's policies could not be checked"})
			return
		}
		if !rights.MayJoin() {
			session.refuse(message, &refusalError{
				code: "permission_denied", reason: "channel_access_denied", parameter: "topic",
				message: fmt.Sprintf("no policy on realtime.messages lets the %s role receive in channel %q", session.Caller().Role, message.Topic),
			})
			return
		}
	} else if !session.options.PublicChannels {
		session.refuse(message, &refusalError{
			code: "permission_denied", reason: "public_channels_disabled", parameter: "private", expected: []string{"true"},
			message: "this project only allows private channels: join with private set to true",
		})
		return
	}

	session.mutex.Lock()
	defer session.mutex.Unlock()
	if !session.mayTakeLocked(message.ID) {
		return
	}
	session.memberships[message.ID] = session.options.Channels.Join(session, channels.JoinRequest{
		ID: message.ID, Topic: message.Topic, Private: message.Private, Self: message.Self,
		PresenceKey: message.PresenceKey, Rights: rights,
	})
}

func checkJoin(message clientMessage) *refusalError {
	if message.ID == "" || len(message.ID) > maximumSubscriptionIDLength {
		return &refusalError{
			code: "invalid_message", reason: "invalid_id", parameter: "id",
			message: fmt.Sprintf("id must have 1 to %d characters", maximumSubscriptionIDLength),
		}
	}
	if !isName(message.Topic, maximumTopicLength) {
		return &refusalError{
			code: "invalid_message", reason: "invalid_topic", parameter: "topic",
			message: fmt.Sprintf("topic must have 1 to %d bytes, without control characters", maximumTopicLength),
		}
	}
	if message.PresenceKey != "" && !isName(message.PresenceKey, maximumTopicLength) {
		return &refusalError{
			code: "invalid_message", reason: "invalid_presence_key", parameter: "presence_key",
			message: fmt.Sprintf("presence_key must have at most %d bytes, without control characters", maximumTopicLength),
		}
	}
	return nil
}

// isName reports whether value is 1 to maximum bytes of text without control characters.
func isName(value string, maximum int) bool {
	return value != "" && len(value) <= maximum && utf8.ValidString(value) &&
		strings.IndexFunc(value, unicode.IsControl) < 0
}

func (session *Session) leave(message clientMessage) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	membership, found := session.memberships[message.ID]
	if !found {
		session.replyUnknownChannel(message)
		return
	}
	delete(session.memberships, message.ID)
	membership.Leave()
	session.reply(replyMessage{Type: "left", ID: message.ID})
}

func (session *Session) broadcast(message clientMessage) {
	membership, found := session.membership(message)
	if !found {
		return
	}
	if !isName(message.Event, maximumEventLength) {
		session.refuse(message, &refusalError{
			code: "invalid_message", reason: "invalid_event", parameter: "event",
			message: fmt.Sprintf("event must have 1 to %d bytes, without control characters", maximumEventLength),
		})
		return
	}
	payload, refusal := objectPayload(message.Payload)
	if refusal != nil {
		session.refuse(message, refusal)
		return
	}
	if errors.Is(membership.Broadcast(message.Event, payload), channels.ErrNotAllowed) {
		session.refuse(message, &refusalError{
			code: "permission_denied", reason: "broadcast_not_allowed",
			message: "no policy on realtime.messages lets this caller send broadcasts in this channel",
		})
		return
	}
	session.acknowledge(message)
}

func (session *Session) track(message clientMessage) {
	membership, found := session.membership(message)
	if !found {
		return
	}
	payload, refusal := objectPayload(message.Payload)
	if refusal != nil {
		session.refuse(message, refusal)
		return
	}
	if len(payload) > maximumPresenceBytes {
		session.refuse(message, &refusalError{
			code: "invalid_message", reason: "payload_too_large", parameter: "payload",
			message: fmt.Sprintf("a presence holds at most %d bytes of JSON", maximumPresenceBytes),
		})
		return
	}
	if errors.Is(membership.Track(payload), channels.ErrNotAllowed) {
		session.refuse(message, &refusalError{
			code: "permission_denied", reason: "presence_not_allowed",
			message: "no policy on realtime.messages lets this caller share its presence in this channel",
		})
		return
	}
	session.acknowledge(message)
}

func (session *Session) untrack(message clientMessage) {
	membership, found := session.membership(message)
	if !found {
		return
	}
	membership.Untrack()
	session.acknowledge(message)
}

// acknowledge confirms a message that asked for it with a ref.
func (session *Session) acknowledge(message clientMessage) {
	if message.Ref != "" {
		session.reply(replyMessage{Type: "ack", ID: message.ID, Ref: message.Ref})
	}
}

// objectPayload returns the payload compacted, {} when it was left out, or a refusal when it is
// not a JSON object.
func objectPayload(raw json.RawMessage) (json.RawMessage, *refusalError) {
	if raw == nil {
		return json.RawMessage(`{}`), nil
	}
	if !bytes.HasPrefix(bytes.TrimSpace(raw), []byte("{")) {
		return nil, &refusalError{code: "invalid_message", reason: "invalid_payload", parameter: "payload", message: "payload must be a JSON object"}
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, raw); err != nil {
		// The decoder already read raw as valid JSON.
		return nil, &refusalError{code: "invalid_message", reason: "invalid_payload", parameter: "payload", message: "payload must be a JSON object"}
	}
	return compacted.Bytes(), nil
}

// membership returns the channel message is for, or replies that there is none.
func (session *Session) membership(message clientMessage) (*channels.Membership, bool) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	membership, found := session.memberships[message.ID]
	if !found {
		session.replyUnknownChannel(message)
	}
	return membership, found
}

func (session *Session) replyUnknownChannel(message clientMessage) {
	session.reply(replyMessage{
		Type: "error", ID: message.ID, Ref: message.Ref, Code: "not_found", Reason: "unknown_channel", Parameter: "id",
		Message: fmt.Sprintf("no channel with id %q: join it first", message.ID),
	})
}

// refuse replies to message with the refusal, carrying its ref so the client can tell which
// send failed.
func (session *Session) refuse(message clientMessage, refusal *refusalError) {
	session.reply(replyMessage{
		Type: "error", ID: message.ID, Ref: message.Ref, Code: refusal.code, Reason: refusal.reason,
		Message: refusal.message, Parameter: refusal.parameter, Expected: refusal.expected,
	})
}

// Refresh reads the rights in private channels again once the caller has changed: a new token,
// a sign-out, or a token that expired. A channel the caller may no longer receive in is closed.
func (session *Session) Refresh(ctx context.Context) {
	session.refreshMutex.Lock()
	defer session.refreshMutex.Unlock()
	caller := session.Caller()

	session.mutex.Lock()
	identity := session.identity
	private := map[string]*channels.Membership{}
	for id, membership := range session.memberships {
		if membership.Private() {
			private[id] = membership
		}
	}
	session.mutex.Unlock()
	if identity == session.rightsIdentity {
		return
	}

	for id, membership := range private {
		rights, err := session.options.Authorizer.Authorize(ctx, caller, membership.Topic())
		switch {
		case err != nil:
			// Closed rather than kept with rights that may no longer hold.
			session.closeChannel(id, membership, replyMessage{
				Type: "error", ID: id, Code: "internal_error", Message: "the channel's policies could not be checked again: join it again",
			})
		case !rights.MayJoin():
			session.closeChannel(id, membership, replyMessage{
				Type: "error", ID: id, Code: "permission_denied", Reason: "channel_access_revoked",
				Message: fmt.Sprintf("the %s role may no longer receive in channel %q", caller.Role, membership.Topic()),
			})
		default:
			membership.SetRights(rights)
		}
	}
	session.rightsIdentity = identity
}

func (session *Session) closeChannel(id string, membership *channels.Membership, reason replyMessage) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if session.memberships[id] == membership {
		delete(session.memberships, id)
	}
	membership.Leave()
	session.reply(reason)
}

// LeaveChannels removes the connection from all its channels, as it closes.
func (session *Session) LeaveChannels() {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	for id, membership := range session.memberships {
		membership.Leave()
		delete(session.memberships, id)
	}
}

// allowMessage counts a message from the client and reports whether it stays within the limit
// for the current second.
func (session *Session) allowMessage() bool {
	now := session.options.Now()
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if now.Sub(session.windowStart) >= windowLength || now.Before(session.windowStart) {
		session.windowStart = now
		session.windowCount = 0
	}
	session.windowCount++
	return session.windowCount <= session.options.MaxMessagesPerSecond
}
