package changes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

const (
	maximumSubscriptionIDLength = 64
	maximumTopicLength          = 255
	maximumEventLength          = 64
	// maximumPresenceBytes bounds one presence: every member gets the whole state on joining.
	maximumPresenceBytes = 4 << 10
	// windowLength is the period MaxMessagesPerSecond counts over.
	windowLength = time.Second
)

// SignedIn is a user identified by a verified access token.
type SignedIn struct {
	UserID    string
	ExpiresAt time.Time
	// UserMetadata and AppMetadata are the token's metadata objects in compact JSON, empty for
	// a token issued before metadata existed.
	UserMetadata string
	AppMetadata  string
	// Claims are every claim of the token in compact JSON.
	Claims string
	// CredentialID is the credential a realtime token was made for, in lowercase. It is empty for
	// an access token, which nothing ends before it expires.
	CredentialID string
}

// SessionOptions configure a Session.
type SessionOptions struct {
	// Baseline is the role of the connection's API key, which applies when no user is signed in.
	Baseline callerrole.Caller
	// User is the user the connection opened with, if any.
	User    *SignedIn
	Catalog Catalog
	Tokens  TokenVerifier
	// Credentials checks those of realtime tokens; without it, such tokens are refused.
	Credentials      CredentialChecker
	Now              func() time.Time
	MaxSubscriptions int
	// OutboxSize bounds the messages waiting to be written; a client that falls this far
	// behind is disconnected rather than slowing down every other client.
	OutboxSize int
	Channels   *channels.Registry
	// Authorizer reads the rights in private channels.
	Authorizer channels.Authorizer
	// PublicChannels lets clients join channels that are not private.
	PublicChannels bool
	// MaxMessagesPerSecond bounds what the client sends: one broadcast reaches every member of
	// a channel, so a client sending too fast would flood the others.
	MaxMessagesPerSecond int
}

// Session is one client connection: its identity, its subscriptions and the messages waiting
// to be sent to it. It does not know about WebSockets, so it is tested without a network.
type Session struct {
	options SessionOptions

	mutex sync.Mutex
	user  *SignedIn
	// confirmation is that of user, nil when user has no credential. It is only written with mutex
	// held, and read without it: messages are also sent while mutex is held.
	confirmation  atomic.Pointer[confirmation]
	subscriptions map[string]Subscription
	memberships   map[string]*channels.Membership
	// identity counts the changes of the caller, so that channel rights are read again after one.
	identity    int
	windowStart time.Time
	windowCount int

	// refreshMutex makes joins and rights checks take turns, so that a join never keeps rights
	// read for a caller that has changed since. rightsIdentity is guarded by it.
	refreshMutex   sync.Mutex
	rightsIdentity int

	outbox    chan Outgoing
	overflow  chan struct{}
	closeOnce sync.Once

	// ended is cancelled by end, with the reason as its cause; only the first one counts.
	ended context.Context
	end   context.CancelCauseFunc
}

// NewSession returns a session for a newly opened connection.
func NewSession(options SessionOptions) *Session {
	ended, end := context.WithCancelCause(context.Background())
	return &Session{
		options:       options,
		user:          options.User,
		subscriptions: map[string]Subscription{},
		memberships:   map[string]*channels.Membership{},
		outbox:        make(chan Outgoing, options.OutboxSize),
		overflow:      make(chan struct{}),
		ended:         ended,
		end:           end,
	}
}

// Outbox delivers the messages to write to the client, in order, each if MayDeliver allows it.
func (session *Session) Outbox() <-chan Outgoing { return session.outbox }

// Overflowed is closed when the client fell too far behind and must be disconnected.
func (session *Session) Overflowed() <-chan struct{} { return session.overflow }

// messageFields are the JSON names of clientMessage's fields, for the unknown_field error.
var messageFields = []string{
	"type", "id", "table", "event", "filter", "access_token", "ref", "topic", "private", "self", "presence_key", "payload",
}

type clientMessage struct {
	Type        string          `json:"type"`
	ID          string          `json:"id"`
	Table       string          `json:"table"`
	Event       string          `json:"event"`
	Filter      filterList      `json:"filter"`
	AccessToken *string         `json:"access_token"`
	Ref         string          `json:"ref"`
	Topic       string          `json:"topic"`
	Private     bool            `json:"private"`
	Self        bool            `json:"self"`
	PresenceKey string          `json:"presence_key"`
	Payload     json.RawMessage `json:"payload"`
}

// replyMessage is every message the server sends. An error carries the fields of the shared
// error format, except that its broad kind is in code rather than error: the protocol had code first.
type replyMessage struct {
	Type      string   `json:"type"`
	ID        string   `json:"id,omitempty"`
	Ref       string   `json:"ref,omitempty"`
	Code      string   `json:"code,omitempty"`
	Reason    string   `json:"reason,omitempty"`
	Message   string   `json:"message,omitempty"`
	Parameter string   `json:"parameter,omitempty"`
	Position  int      `json:"position,omitempty"`
	Expected  []string `json:"expected,omitempty"`
	Role      string   `json:"role,omitempty"`
	ExpiresAt int64    `json:"expires_at,omitempty"`
}

// messageTypes are the types of the messages a client may send.
var messageTypes = []string{"subscribe", "unsubscribe", "join", "leave", "broadcast", "track", "untrack", "auth", "ping"}

// events are the values a subscription's event accepts.
var events = []string{string(AnyEvent), string(Insert), string(Update), string(Delete)}

// Handle processes one message from the client and queues the reply.
func (session *Session) Handle(ctx context.Context, raw []byte) {
	if session.EndReason() != nil {
		return
	}
	if !session.allowMessage() {
		session.reply(replyMessage{
			Type: "error", Code: "rate_limited",
			Message: fmt.Sprintf("at most %d messages per second: this one was dropped", session.options.MaxMessagesPerSecond),
		})
		return
	}
	var message clientMessage
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		session.reply(decodingError(raw, err))
		return
	}
	session.Refresh(ctx)
	switch message.Type {
	case "subscribe":
		session.subscribe(ctx, message)
	case "unsubscribe":
		session.unsubscribe(message.ID)
	case "join":
		session.join(ctx, message)
	case "leave":
		session.leave(message)
	case "broadcast":
		session.broadcast(message)
	case "track":
		session.track(message)
	case "untrack":
		session.untrack(message)
	case "auth":
		session.authenticate(ctx, message.AccessToken)
		session.Refresh(ctx)
	case "ping":
		session.reply(replyMessage{Type: "pong", Ref: message.Ref})
	default:
		session.reply(replyMessage{
			Type: "error", Code: "invalid_message", Reason: "unknown_type", Parameter: "type",
			Message: fmt.Sprintf("unknown message type %q", message.Type), Expected: messageTypes,
		})
	}
}

// decodingError says why a message could not be read, in the same terms as the HTTP services.
func decodingError(raw []byte, err error) replyMessage {
	invalidJSON := replyMessage{Type: "error", Code: "invalid_message", Reason: "invalid_json", Message: "messages must be JSON objects with a type"}
	var syntaxError *json.SyntaxError
	var typeError *json.UnmarshalTypeError
	switch {
	case errors.As(err, &syntaxError):
		if syntaxError.Offset > 0 && int(syntaxError.Offset) <= len(raw) {
			invalidJSON.Position = utf8.RuneCount(raw[:syntaxError.Offset])
		}
		return invalidJSON
	case errors.As(err, &typeError) && typeError.Field != "":
		expected := "a string"
		switch {
		case typeError.Type.Kind() == reflect.Bool:
			expected = "a boolean"
		case typeError.Type == reflect.TypeFor[filterList]():
			expected = "a string or a list of strings"
		}
		return replyMessage{
			Type: "error", Code: "invalid_message", Reason: "invalid_field_type", Parameter: typeError.Field,
			Message: fmt.Sprintf("field %q must be %s", typeError.Field, expected),
		}
	}
	// encoding/json has no typed error for an unknown field, only this stable message.
	if quoted, found := strings.CutPrefix(err.Error(), "json: unknown field "); found {
		name, unquoteErr := strconv.Unquote(quoted)
		if unquoteErr == nil {
			return replyMessage{
				Type: "error", Code: "invalid_message", Reason: "unknown_field", Parameter: name,
				Message: fmt.Sprintf("unknown field %q", name), Expected: messageFields,
			}
		}
	}
	// An empty message, an array or a string: not an object at all.
	return invalidJSON
}

func (session *Session) subscribe(ctx context.Context, message clientMessage) {
	subscription, err := session.validate(ctx, message)
	if err != nil {
		var refusal *refusalError
		if errors.As(err, &refusal) {
			session.reply(replyMessage{
				Type: "error", ID: message.ID, Code: refusal.code, Reason: refusal.reason,
				Message: refusal.message, Parameter: refusal.parameter, Expected: refusal.expected,
			})
			return
		}
		session.reply(replyMessage{Type: "error", ID: message.ID, Code: "internal_error", Message: "the subscription could not be checked"})
		return
	}

	session.mutex.Lock()
	defer session.mutex.Unlock()
	if !session.mayTakeLocked(subscription.ID) {
		return
	}
	session.subscriptions[subscription.ID] = subscription
	session.reply(replyMessage{Type: "subscribed", ID: subscription.ID})
}

// refusalError is a subscription refused for a reason the client can fix.
type refusalError struct {
	code, reason, parameter, message string
	expected                         []string
}

func (refusal *refusalError) Error() string { return refusal.code + ": " + refusal.message }

func (session *Session) validate(ctx context.Context, message clientMessage) (Subscription, error) {
	if message.ID == "" || len(message.ID) > maximumSubscriptionIDLength {
		return Subscription{}, &refusalError{
			code: "invalid_message", reason: "invalid_id", parameter: "id",
			message: fmt.Sprintf("id must have 1 to %d characters", maximumSubscriptionIDLength),
		}
	}
	subscription := Subscription{ID: message.ID, Table: message.Table, Event: Event(message.Event)}
	if subscription.Event == "" {
		subscription.Event = AnyEvent
	}
	switch subscription.Event {
	case AnyEvent, Insert, Update, Delete:
	default:
		return Subscription{}, &refusalError{
			code: "invalid_message", reason: "invalid_event", parameter: "event",
			message: fmt.Sprintf("unknown event %q", message.Event), expected: events,
		}
	}
	if message.Table == "" {
		return Subscription{}, &refusalError{code: "invalid_message", reason: "missing_table", parameter: "table", message: "table is required"}
	}
	filters, err := parseFilters(message.Filter)
	if err != nil {
		return Subscription{}, err
	}
	subscription.Filters, subscription.filterKey = filters, message.Filter.key()

	table, err := session.options.Catalog.Describe(ctx, message.Table)
	if errors.Is(err, ErrTableNotFound) {
		return Subscription{}, &refusalError{code: "not_found", reason: "unknown_table", parameter: "table", message: fmt.Sprintf("no table %q", message.Table)}
	}
	if err != nil {
		return Subscription{}, err
	}
	// Checked before anything else about the table, so that only a role that may read it learns
	// whether it is published, has a primary key, or which columns it has.
	caller := session.Caller()
	mayRead, err := session.options.Catalog.MayRead(ctx, caller.Role, message.Table)
	if err != nil {
		return Subscription{}, err
	}
	if !mayRead {
		return Subscription{}, &refusalError{
			code: "permission_denied", reason: "insufficient_privilege", parameter: "table",
			message: fmt.Sprintf("the %s role has no SELECT on %q", caller.Role, message.Table),
		}
	}
	if !table.Published {
		return Subscription{}, &refusalError{
			code: "table_not_published", parameter: "table",
			message: fmt.Sprintf("add the table to the publication: ALTER PUBLICATION baseveo_realtime ADD TABLE %s", message.Table),
		}
	}
	if len(table.Key) == 0 {
		return Subscription{}, &refusalError{
			code: "no_primary_key", parameter: "table", message: fmt.Sprintf("table %q needs a primary key to identify the changed rows", message.Table),
		}
	}
	for _, filter := range filters {
		if err := session.checkFilter(ctx, caller, table, filter); err != nil {
			return Subscription{}, err
		}
	}
	// Delivery checks this again for every delete, since the caller can change; refusing here
	// tells the client at once that such a subscription would receive nothing.
	if subscription.Event == Delete && filtersOutsideKey(table, filters) {
		seesAllRows, err := session.options.Catalog.SeesAllRows(ctx, caller.Role, message.Table)
		if err != nil {
			return Subscription{}, err
		}
		if !seesAllRows {
			return Subscription{}, &refusalError{
				code: "invalid_filter", reason: "delete_filter_outside_key", parameter: "filter",
				message:  fmt.Sprintf("%q uses row level security: a DELETE subscription may only filter on its primary key", message.Table),
				expected: table.Key,
			}
		}
	}
	return subscription, nil
}

// checkFilter refuses a filter that could never match, which the client would take for silence.
func (session *Session) checkFilter(ctx context.Context, caller callerrole.Caller, table TableInfo, filter Filter) error {
	columnType, known := table.Columns[filter.Column]
	if !known {
		return invalidFilter("unknown_column", fmt.Sprintf("table %q has no column %q", table.Name, filter.Column), slices.Sorted(maps.Keys(table.Columns))...)
	}
	err := session.options.Catalog.CheckFilter(ctx, caller, table, filter)
	switch {
	case errors.Is(err, ErrFilterValue):
		return invalidFilter("invalid_filter_value", fmt.Sprintf("the %s filter on %q has a value that is not a valid %s", filter.Operator, filter.Column, columnType))
	case errors.Is(err, ErrFilterType):
		return invalidFilter("unsupported_column_type", fmt.Sprintf("column %q of type %s cannot be compared with %s", filter.Column, columnType, filter.Operator))
	}
	return err
}

func (session *Session) unsubscribe(id string) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if _, found := session.subscriptions[id]; !found {
		session.reply(replyMessage{
			Type: "error", ID: id, Code: "not_found", Reason: "unknown_subscription", Parameter: "id",
			Message: fmt.Sprintf("no subscription with id %q", id),
		})
		return
	}
	delete(session.subscriptions, id)
	session.reply(replyMessage{Type: "unsubscribed", ID: id})
}

// authenticate signs a user in with an access token or a realtime token, or out with an empty
// one. A refused token signs the user out too, so a client never keeps rights it can no longer
// prove.
func (session *Session) authenticate(ctx context.Context, token *string) {
	if token == nil || *token == "" {
		session.signIn(nil, time.Time{}, replyMessage{Type: "authenticated", Role: session.options.Baseline.Role})
		return
	}
	user, err := session.options.Tokens.Verify(*token)
	if err != nil {
		refusal := replyMessage{Type: "error", Code: "invalid_token", Reason: "invalid_token", Message: "invalid access token; continuing as " + session.options.Baseline.Role}
		if errors.Is(err, ErrTokenExpired) {
			refusal.Reason = "token_expired"
			refusal.Message = "the access token expired: refresh the session and send the new one; continuing as " + session.options.Baseline.Role
		}
		session.signIn(nil, time.Time{}, refusal)
		return
	}
	var confirmedAt time.Time
	if user.CredentialID != "" {
		confirmedAt, err = session.checkCredential(ctx, user.CredentialID)
		if errors.Is(err, ErrSessionEnded) {
			session.signIn(nil, time.Time{}, replyMessage{
				Type: "error", Code: "invalid_token", Reason: "session_ended",
				Message: "the session of this token ended: ask the application for a new token; continuing as " + session.options.Baseline.Role,
			})
			return
		}
		if err != nil {
			// Closed rather than continued as the API key's role: the page would take what that
			// role sees for the user's data.
			session.end(ErrSessionUnchecked)
			return
		}
	}
	session.signIn(&user, confirmedAt, replyMessage{Type: "authenticated", Role: callerrole.Authenticated, ExpiresAt: user.ExpiresAt.Unix()})
}

// signIn makes the session act for user, or for its API key when user is nil, and sends answer.
func (session *Session) signIn(user *SignedIn, confirmedAt time.Time, answer replyMessage) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	session.identity++
	session.user = user
	current := session.confirmation.Load()
	switch {
	case user == nil || user.CredentialID == "":
		session.confirmation.Store(nil)
	case current != nil && current.credentialID == user.CredentialID:
		// A new token for the same page: its messages still queued stay good.
		current.confirm(confirmedAt)
	default:
		session.confirmation.Store(&confirmation{credentialID: user.CredentialID, confirmedAt: confirmedAt})
	}
	session.reply(answer)
}

// Caller is who the session acts for right now. Once the user's token expires, the session
// falls back to its API key's role and tells the client once.
func (session *Session) Caller() callerrole.Caller {
	caller, _ := session.confirmedCaller()
	return caller
}

// confirmedCaller is Caller with the confirmation that what is sent to them depends on.
func (session *Session) confirmedCaller() (callerrole.Caller, *confirmation) {
	session.mutex.Lock()
	defer session.mutex.Unlock()
	if session.user != nil && !session.options.Now().Before(session.user.ExpiresAt) {
		session.user = nil
		session.confirmation.Store(nil)
		session.identity++
		session.reply(replyMessage{Type: "error", Code: "token_expired", Message: "the access token expired; send a new one with an auth message. Continuing as " + session.options.Baseline.Role})
	}
	if session.user == nil {
		return session.options.Baseline, nil
	}
	return callerrole.Caller{
		Role: callerrole.Authenticated, UserID: session.user.UserID,
		UserMetadata: session.user.UserMetadata, AppMetadata: session.user.AppMetadata, Claims: session.user.Claims,
	}, session.confirmation.Load()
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
	// Not tied to a credential: replies hold nothing of the user's data.
	session.queue(Outgoing{Data: encoded})
}

// Send queues a message without waiting. A full outbox marks the session as overflowed.
func (session *Session) Send(message []byte) {
	session.queue(Outgoing{Data: message, under: session.confirmation.Load()})
}

func (session *Session) queue(message Outgoing) {
	select {
	case session.outbox <- message:
	default:
		session.closeOnce.Do(func() { close(session.overflow) })
	}
}
