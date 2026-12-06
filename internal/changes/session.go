package changes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/baseveo/baseveo-go/callerrole"
)

const maximumSubscriptionIDLength = 64

// SignedIn is a user identified by a verified access token.
type SignedIn struct {
	UserID    string
	ExpiresAt time.Time
}

// SessionOptions configure a Session.
type SessionOptions struct {
	// Baseline is the role of the connection's API key, which applies when no user is signed in.
	Baseline callerrole.Caller
	// User is the user the connection opened with, if any.
	User             *SignedIn
	Catalog          Catalog
	Tokens           TokenVerifier
	Now              func() time.Time
	MaxSubscriptions int
	// OutboxSize bounds the messages waiting to be written; a client that falls this far
	// behind is disconnected rather than slowing down every other client.
	OutboxSize int
}

// Session is one client connection: its identity, its subscriptions and the messages waiting
// to be sent to it. It does not know about WebSockets, so it is tested without a network.
type Session struct {
	options SessionOptions

	mutex         sync.Mutex
	user          *SignedIn
	subscriptions map[string]Subscription

	outbox    chan []byte
	overflow  chan struct{}
	closeOnce sync.Once
}

// NewSession returns a session for a newly opened connection.
func NewSession(options SessionOptions) *Session {
	return &Session{
		options:       options,
		user:          options.User,
		subscriptions: map[string]Subscription{},
		outbox:        make(chan []byte, options.OutboxSize),
		overflow:      make(chan struct{}),
	}
}

// Outbox delivers the messages to write to the client, in order.
func (session *Session) Outbox() <-chan []byte { return session.outbox }

// Overflowed is closed when the client fell too far behind and must be disconnected.
func (session *Session) Overflowed() <-chan struct{} { return session.overflow }

type clientMessage struct {
	Type        string  `json:"type"`
	ID          string  `json:"id"`
	Table       string  `json:"table"`
	Event       string  `json:"event"`
	Filter      string  `json:"filter"`
	AccessToken *string `json:"access_token"`
	Ref         string  `json:"ref"`
}

type replyMessage struct {
	Type      string `json:"type"`
	ID        string `json:"id,omitempty"`
	Ref       string `json:"ref,omitempty"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Role      string `json:"role,omitempty"`
	ExpiresAt int64  `json:"expires_at,omitempty"`
}

// Handle processes one message from the client and queues the reply.
func (session *Session) Handle(ctx context.Context, raw []byte) {
	var message clientMessage
	if err := json.Unmarshal(raw, &message); err != nil {
		session.reply(replyMessage{Type: "error", Code: "invalid_message", Message: "messages must be JSON objects with a type"})
		return
	}
	switch message.Type {
	case "subscribe":
		session.subscribe(ctx, message)
	case "unsubscribe":
		session.unsubscribe(message.ID)
	case "auth":
		session.authenticate(message.AccessToken)
	case "ping":
		session.reply(replyMessage{Type: "pong", Ref: message.Ref})
	default:
		session.reply(replyMessage{Type: "error", Code: "invalid_message", Message: fmt.Sprintf("unknown message type %q", message.Type)})
	}
}

func (session *Session) subscribe(ctx context.Context, message clientMessage) {
	subscription, err := session.validate(ctx, message)
	if err != nil {
		var refusal *refusalError
		if errors.As(err, &refusal) {
			session.reply(replyMessage{Type: "error", ID: message.ID, Code: refusal.code, Message: refusal.message})
			return
		}
		session.reply(replyMessage{Type: "error", ID: message.ID, Code: "internal_error", Message: "the subscription could not be checked"})
		return
	}

	session.mutex.Lock()
	defer session.mutex.Unlock()
	if _, taken := session.subscriptions[subscription.ID]; taken {
		session.reply(replyMessage{Type: "error", ID: subscription.ID, Code: "duplicate_id", Message: "a subscription with this id exists"})
		return
	}
	if len(session.subscriptions) >= session.options.MaxSubscriptions {
		session.reply(replyMessage{Type: "error", ID: subscription.ID, Code: "too_many_subscriptions", Message: fmt.Sprintf("at most %d subscriptions per connection", session.options.MaxSubscriptions)})
		return
	}
	session.subscriptions[subscription.ID] = subscription
	session.reply(replyMessage{Type: "subscribed", ID: subscription.ID})
}

// refusalError is a subscription refused for a reason the client can fix.
type refusalError struct{ code, message string }

func (refusal *refusalError) Error() string { return refusal.code + ": " + refusal.message }

func refuse(code, message string) error { return &refusalError{code: code, message: message} }

func (session *Session) validate(ctx context.Context, message clientMessage) (Subscription, error) {
	if message.ID == "" || len(message.ID) > maximumSubscriptionIDLength {
		return Subscription{}, refuse("invalid_message", fmt.Sprintf("id must have 1 to %d characters", maximumSubscriptionIDLength))
	}
	subscription := Subscription{ID: message.ID, Table: message.Table, Event: Event(message.Event)}
	if subscription.Event == "" {
		subscription.Event = AnyEvent
	}
	switch subscription.Event {
	case AnyEvent, Insert, Update, Delete:
	default:
		return Subscription{}, refuse("invalid_message", "event must be *, INSERT, UPDATE or DELETE")
	}
	if message.Filter != "" {
		filter, err := parseFilter(message.Filter)
		if err != nil {
			return Subscription{}, err
		}
		subscription.Filter = &filter
	}

	table, err := session.options.Catalog.Describe(ctx, message.Table)
	if errors.Is(err, ErrTableNotFound) {
		return Subscription{}, refuse("not_found", fmt.Sprintf("no table %q", message.Table))
	}
	if err != nil {
		return Subscription{}, err
	}
	if !table.Published {
		return Subscription{}, refuse("table_not_published", fmt.Sprintf("add the table to the publication: ALTER PUBLICATION baseveo_realtime ADD TABLE %s", message.Table))
	}
	if len(table.Key) == 0 {
		return Subscription{}, refuse("no_primary_key", fmt.Sprintf("table %q needs a primary key to identify the changed rows", message.Table))
	}
	if subscription.Filter != nil {
		if _, known := table.Columns[subscription.Filter.Column]; !known {
			return Subscription{}, refuse("invalid_filter", fmt.Sprintf("no column %q", subscription.Filter.Column))
		}
	}
	mayRead, err := session.options.Catalog.MayRead(ctx, session.Caller().Role, message.Table)
	if err != nil {
		return Subscription{}, err
	}
	if !mayRead {
		return Subscription{}, refuse("permission_denied", fmt.Sprintf("no SELECT on %q", message.Table))
	}
	// Delivery checks this again for every delete, since the caller can change; refusing here
	// tells the client at once that such a subscription would receive nothing.
	if subscription.Event == Delete && filtersOutsideKey(table, subscription.Filter) {
		seesAllRows, err := session.options.Catalog.SeesAllRows(ctx, session.Caller().Role, message.Table)
		if err != nil {
			return Subscription{}, err
		}
		if !seesAllRows {
			return Subscription{}, refuse("invalid_filter", fmt.Sprintf("%q uses row level security: a DELETE subscription may only filter on its primary key", message.Table))
		}
	}
	return subscription, nil
}

// parseFilter reads "column=eq.value", the only filter supported so far.
func parseFilter(value string) (Filter, error) {
	column, expression, found := strings.Cut(value, "=")
	argument, isEquality := strings.CutPrefix(expression, "eq.")
	if !found || column == "" || !isEquality {
		return Filter{}, refuse("invalid_filter", "filter must look like column=eq.value")
	}
	return Filter{Column: column, Value: argument}, nil
}

func (session *Session) unsubscribe(id string) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if _, found := session.subscriptions[id]; !found {
		session.reply(replyMessage{Type: "error", ID: id, Code: "not_found", Message: "no subscription with this id"})
		return
	}
	delete(session.subscriptions, id)
	session.reply(replyMessage{Type: "unsubscribed", ID: id})
}

// authenticate signs a user in with an access token, or out with an empty one. A refused token
// signs the user out too, so a client never keeps rights it can no longer prove.
func (session *Session) authenticate(token *string) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if token == nil || *token == "" {
		session.user = nil
		session.reply(replyMessage{Type: "authenticated", Role: session.options.Baseline.Role})
		return
	}
	userID, expiresAt, err := session.options.Tokens.Verify(*token)
	if err != nil {
		session.user = nil
		session.reply(replyMessage{Type: "error", Code: "invalid_token", Message: "invalid or expired access token; continuing as " + session.options.Baseline.Role})
		return
	}
	session.user = &SignedIn{UserID: userID, ExpiresAt: expiresAt}
	session.reply(replyMessage{Type: "authenticated", Role: callerrole.Authenticated, ExpiresAt: expiresAt.Unix()})
}

// Caller is who the session acts for right now. Once the user's token expires, the session
// falls back to its API key's role and tells the client once.
func (session *Session) Caller() callerrole.Caller {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if session.user != nil && !session.options.Now().Before(session.user.ExpiresAt) {
		session.user = nil
		session.reply(replyMessage{Type: "error", Code: "token_expired", Message: "the access token expired; send a new one with an auth message. Continuing as " + session.options.Baseline.Role})
	}
	if session.user == nil {
		return session.options.Baseline
	}
	return callerrole.Caller{Role: callerrole.Authenticated, UserID: session.user.UserID}
}

// matching returns the subscriptions that want change.
func (session *Session) matching(change Change) []Subscription {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	var found []Subscription
	for _, subscription := range session.subscriptions {
		if subscription.accepts(change) {
			found = append(found, subscription)
		}
	}
	return found
}

func (session *Session) reply(message replyMessage) {
	encoded, err := json.Marshal(message)
	if err != nil {
		// replyMessage only holds strings and numbers: this cannot fail.
		panic(fmt.Sprintf("encode reply: %v", err))
	}
	session.Send(encoded)
}

// Send queues a message without waiting. A full outbox marks the session as overflowed.
func (session *Session) Send(message []byte) {
	select {
	case session.outbox <- message:
	default:
		session.closeOnce.Do(func() { close(session.overflow) })
	}
}
