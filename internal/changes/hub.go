package changes

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/baseveo/baseveo-go/callerrole"
)

// Hub knows the open sessions and hands each committed change to those allowed to see it.
type Hub struct {
	catalog Catalog
	logger  *slog.Logger

	mutex    sync.Mutex
	sessions map[*Session]struct{}
}

// NewHub returns a hub with no session.
func NewHub(catalog Catalog, logger *slog.Logger) *Hub {
	return &Hub{catalog: catalog, logger: logger, sessions: map[*Session]struct{}{}}
}

// Add starts delivering changes to session.
func (hub *Hub) Add(session *Session) {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	hub.sessions[session] = struct{}{}
}

// Remove stops delivering changes to session.
func (hub *Hub) Remove(session *Session) {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	delete(hub.sessions, session)
}

// target is one subscription of one session that wants a change.
type target struct {
	session        *Session
	subscriptionID string
	// under is what the caller's rights depended on when they were read.
	under *confirmation
}

// audience identifies the subscribers who see the same thing: same identity and same filters,
// so one query answers for all of them.
type audience struct {
	caller    callerrole.Caller
	filterKey string
}

// members are the subscribers of an audience and the filters they share.
type members struct {
	filters []Filter
	targets []target
}

type changeMessage struct {
	Type            string          `json:"type"`
	ID              string          `json:"id"`
	Table           string          `json:"table"`
	Event           Event           `json:"event"`
	Record          json.RawMessage `json:"record"`
	OldRecord       json.RawMessage `json:"old_record"`
	CommitTimestamp string          `json:"commit_timestamp"`
}

// Dispatch delivers change to every subscriber that may see it. Inserts and updates are sent
// when the subscriber can read the row now, with the row as it is now: if a later change
// already deleted it, nobody gets this one. A deleted row cannot be read any more, so a delete
// is sent, with its key only, to the roles that have SELECT on the table. old_record only ever
// holds the old key, as other old values could have been hidden from the subscriber.
func (hub *Hub) Dispatch(ctx context.Context, change Change) {
	audiences := hub.audiences(change)
	if len(audiences) == 0 {
		return
	}
	table, err := hub.catalog.Describe(ctx, change.Table)
	if err != nil {
		hub.logger.ErrorContext(ctx, "describe changed table", "table", change.Table, "error", err)
		return
	}

	key, hasKey := keyOf(table, change.New)
	oldKey, hasOldKey := keyOf(table, change.Old)
	if change.Event == Delete && !hasOldKey || change.Event != Delete && !hasKey {
		hub.logger.WarnContext(ctx, "change without its primary key, skipped", "table", change.Table, "event", change.Event)
		return
	}
	var oldRecord json.RawMessage
	if hasOldKey {
		oldRecord, err = hub.catalog.KeyRecord(ctx, table, oldKey)
		if err != nil {
			hub.logger.ErrorContext(ctx, "build old key", "table", change.Table, "error", err)
			return
		}
	}

	for group, members := range audiences {
		var (
			record  json.RawMessage
			visible bool
		)
		if change.Event == Delete {
			visible, err = hub.mayKnowDeleted(ctx, table, change, group.caller, members.filters)
		} else {
			record, visible, err = hub.catalog.Row(ctx, group.caller, table, key, members.filters)
		}
		if err != nil {
			hub.logger.ErrorContext(ctx, "check change visibility", "table", change.Table, "role", group.caller.Role, "error", err)
			continue
		}
		if !visible {
			continue
		}
		for _, target := range members.targets {
			target.session.queue(Outgoing{Data: encodeChange(target.subscriptionID, change, record, oldRecord), under: target.under})
		}
	}
}

// audiences groups the subscriptions that want change by who they act for and their filters.
func (hub *Hub) audiences(change Change) map[audience]*members {
	audiences := map[audience]*members{}
	for _, session := range hub.openSessions() {
		subscriptions := session.matching(change)
		if len(subscriptions) == 0 {
			continue
		}
		caller, under := session.confirmedCaller()
		for _, subscription := range subscriptions {
			group := audience{caller: caller, filterKey: subscription.filterKey}
			if audiences[group] == nil {
				audiences[group] = &members{filters: subscription.Filters}
			}
			audiences[group].targets = append(audiences[group].targets, target{session: session, subscriptionID: subscription.ID, under: under})
		}
	}
	return audiences
}

// mayKnowDeleted reports whether caller is told about a delete. Filters are checked against
// the old values the stream carries (REPLICA IDENTITY FULL, or key columns); without them, the
// delete cannot be shown to match, so it is not sent. A filter outside the key
// is only checked for a role that row level security hides no row from: for others, a match
// would reveal the old value of a row they may not read.
func (hub *Hub) mayKnowDeleted(ctx context.Context, table TableInfo, change Change, caller callerrole.Caller, filters []Filter) (bool, error) {
	mayRead, err := hub.catalog.MayRead(ctx, caller.Role, table.Name)
	if err != nil || !mayRead {
		return false, err
	}
	if len(filters) == 0 {
		return true, nil
	}
	if filtersOutsideKey(table, filters) {
		seesAllRows, err := hub.catalog.SeesAllRows(ctx, caller.Role, table.Name)
		if err != nil || !seesAllRows {
			return false, err
		}
	}
	return hub.catalog.Matches(ctx, table, filters, change.Old)
}

func encodeChange(subscriptionID string, change Change, record, oldRecord json.RawMessage) []byte {
	message := changeMessage{
		Type:            "change",
		ID:              subscriptionID,
		Table:           change.Table,
		Event:           change.Event,
		Record:          nullIfEmpty(record),
		OldRecord:       nullIfEmpty(oldRecord),
		CommitTimestamp: change.CommitTime.UTC().Format(time.RFC3339Nano),
	}
	encoded, err := json.Marshal(message)
	if err != nil {
		// The records come from Postgres's jsonb output, which is valid JSON.
		panic(fmt.Sprintf("encode change: %v", err))
	}
	return encoded
}

func nullIfEmpty(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("null")
	}
	return raw
}

// Missed tells every session that changes may have been lost, so clients read their data again
// instead of trusting a stream with a hole in it.
func (hub *Hub) Missed(_ context.Context) {
	for _, session := range hub.openSessions() {
		session.reply(missedMessage())
	}
}

func missedMessage() replyMessage {
	return replyMessage{Type: "error", Code: "changes_missed", Message: "changes may have been lost; read the data again"}
}

func (hub *Hub) openSessions() []*Session {
	hub.mutex.Lock()
	defer hub.mutex.Unlock()
	sessions := make([]*Session, 0, len(hub.sessions))
	for session := range hub.sessions {
		sessions = append(sessions, session)
	}
	return sessions
}
