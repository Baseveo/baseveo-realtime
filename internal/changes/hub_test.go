package changes

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/baseveo/baseveo-go/callerrole"
)

var (
	commitTime = time.Date(2026, 12, 4, 10, 0, 1, 0, time.UTC)
	inserted   = Change{Table: "notes", Event: Insert, New: map[string]string{"id": "1", "owner": "42"}, CommitTime: commitTime}
	keyless    = Change{Table: "notes", Event: Insert, New: map[string]string{"owner": "42"}, CommitTime: commitTime}
	deleted    = Change{Table: "notes", Event: Delete, Old: map[string]string{"id": "1"}, CommitTime: commitTime}
	deletedAll = Change{Table: "notes", Event: Delete, Old: map[string]string{"id": "1", "owner": "42"}, CommitTime: commitTime}
	silentLog  = slog.New(slog.NewTextHandler(io.Discard, nil))
)

func signedIn(userID string) *SignedIn {
	return &SignedIn{UserID: userID, ExpiresAt: testStart.Add(time.Hour)}
}

// subscribed returns a session of the hub with one subscription, its reply already read.
func subscribed(t *testing.T, hub *Hub, catalog *fakeCatalog, user *SignedIn, message string) *Session {
	t.Helper()
	session := newTestSession(sessionSetup{catalog: catalog, user: user})
	session.Handle(context.Background(), []byte(message))
	require.Equal(t, "subscribed", drain(session)[0]["type"])
	hub.Add(session)
	return session
}

func TestAnInsertReachesTheSubscriberWhoSeesTheRow(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{"user-1"}
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, signedIn("user-1"), `{"type":"subscribe","id":"a","table":"notes"}`)

	hub.Dispatch(context.Background(), inserted)

	assert.Equal(t, []map[string]any{{
		"type":             "change",
		"id":               "a",
		"table":            "notes",
		"event":            "INSERT",
		"record":           map[string]any{"id": float64(1), "title": "hello"},
		"old_record":       nil,
		"commit_timestamp": "2026-12-04T10:00:01Z",
	}}, drain(session))
}

func TestAnInsertSkipsTheSubscriberWhoDoesNotSeeTheRow(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{"user-1"}
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, signedIn("user-2"), `{"type":"subscribe","id":"a","table":"notes"}`)

	hub.Dispatch(context.Background(), inserted)

	assert.Empty(t, drain(session))
}

func TestAChangeSkipsSubscriptionsToOtherEventsOrTables(t *testing.T) {
	tests := []struct {
		name    string
		message string
	}{
		{name: "other event", message: `{"type":"subscribe","id":"a","table":"notes","event":"DELETE"}`},
		{name: "other table", message: `{"type":"subscribe","id":"a","table":"tasks"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			catalog.tables["tasks"] = TableInfo{Name: "tasks", Key: []string{"id"}, Published: true}
			catalog.readers["tasks"] = []string{callerrole.Anonymous}
			catalog.visibleTo = []string{callerrole.Anonymous}
			hub := NewHub(catalog, silentLog)
			session := subscribed(t, hub, catalog, nil, test.message)

			hub.Dispatch(context.Background(), inserted)

			assert.Empty(t, drain(session))
		})
	}
}

func TestAnInsertFailingAFilterIsSkipped(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{"user-1"}
	catalog.rowFilterMatches = false
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, signedIn("user-1"), `{"type":"subscribe","id":"a","table":"notes","filter":"owner=eq.42"}`)

	hub.Dispatch(context.Background(), inserted)

	assert.Empty(t, drain(session))
}

func TestSubscribersWhoSeeTheSameThingShareOneQuery(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{"user-1"}
	hub := NewHub(catalog, silentLog)
	first := subscribed(t, hub, catalog, signedIn("user-1"), `{"type":"subscribe","id":"a","table":"notes"}`)
	second := subscribed(t, hub, catalog, signedIn("user-1"), `{"type":"subscribe","id":"b","table":"notes"}`)

	hub.Dispatch(context.Background(), inserted)

	assert.Equal(t, 1, catalog.rowQueries())
	assert.Len(t, drain(first), 1)
	assert.Len(t, drain(second), 1)
}

func TestARemovedSessionReceivesNothing(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{callerrole.Anonymous}
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes"}`)
	hub.Remove(session)

	hub.Dispatch(context.Background(), inserted)

	assert.Empty(t, drain(session))
}

func TestAFailedVisibilityCheckSendsNothing(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{callerrole.Anonymous}
	catalog.failRow = true
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes"}`)

	hub.Dispatch(context.Background(), inserted)

	assert.Empty(t, drain(session))
}

func TestADeleteSendsOnlyTheKeyToARoleWithSelect(t *testing.T) {
	catalog := newCatalog()
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes"}`)

	hub.Dispatch(context.Background(), deleted)

	assert.Equal(t, []map[string]any{{
		"type":             "change",
		"id":               "a",
		"table":            "notes",
		"event":            "DELETE",
		"record":           nil,
		"old_record":       map[string]any{"id": float64(1)},
		"commit_timestamp": "2026-12-04T10:00:01Z",
	}}, drain(session))
}

func TestADeleteSkipsARoleThatLostSelect(t *testing.T) {
	catalog := newCatalog()
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes"}`)
	catalog.readers["notes"] = nil

	hub.Dispatch(context.Background(), deleted)

	assert.Empty(t, drain(session))
}

func TestAFilteredDeleteIsSentOnlyWhenTheOldValueMatches(t *testing.T) {
	tests := []struct {
		name         string
		change       Change
		oldMatches   bool
		wantMessages int
	}{
		{name: "old value matches", change: deletedAll, oldMatches: true, wantMessages: 1},
		{name: "old value differs", change: deletedAll, oldMatches: false, wantMessages: 0},
		{name: "old value not in the stream", change: deleted, oldMatches: true, wantMessages: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			catalog.seeingAllRows = map[string][]string{"notes": {callerrole.Anonymous}}
			catalog.oldValueMatches = test.oldMatches
			hub := NewHub(catalog, silentLog)
			session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes","filter":"owner=eq.42"}`)

			hub.Dispatch(context.Background(), test.change)

			assert.Len(t, drain(session), test.wantMessages)
		})
	}
}

func TestADeleteFilteredOnAColumnOutsideTheKeyIsNotSentToARoleThatRowSecurityLimits(t *testing.T) {
	catalog := newCatalog()
	catalog.oldValueMatches = true
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes","filter":"owner=eq.42"}`)

	hub.Dispatch(context.Background(), deletedAll)

	assert.Empty(t, drain(session))
}

func TestADeleteFilteredOnTheKeyIsSentToARoleThatRowSecurityLimits(t *testing.T) {
	catalog := newCatalog()
	catalog.oldValueMatches = true
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes","filter":"id=eq.1"}`)

	hub.Dispatch(context.Background(), deleted)

	assert.Len(t, drain(session), 1)
}

func TestADeleteWithOneFilterOutsideTheKeyIsNotSentToARoleThatRowSecurityLimits(t *testing.T) {
	catalog := newCatalog()
	catalog.oldValueMatches = true
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes","filter":["id=gt.0","owner=neq.42"]}`)

	hub.Dispatch(context.Background(), deletedAll)

	assert.Empty(t, drain(session))
}

func TestOnlySubscribersWithTheSameFiltersShareAQuery(t *testing.T) {
	tests := []struct {
		name          string
		first, second string
		wantQueries   int
	}{
		{name: "same filters", first: `["id=gt.1","id=lt.9"]`, second: `["id=gt.1","id=lt.9"]`, wantQueries: 1},
		{name: "text and list of one", first: `"id=gt.1"`, second: `["id=gt.1"]`, wantQueries: 1},
		{name: "other operator", first: `"id=gt.1"`, second: `"id=gte.1"`, wantQueries: 2},
		{name: "no filter", first: `"id=gt.1"`, second: `""`, wantQueries: 2},
		{name: "separator inside a value", first: `["owner=eq.1","owner=eq.2"]`, second: `"owner=eq.1\",\"owner=eq.2"`, wantQueries: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			catalog := newCatalog()
			hub := NewHub(catalog, silentLog)
			subscribed(t, hub, catalog, signedIn("user-1"), `{"type":"subscribe","id":"a","table":"notes","filter":`+test.first+`}`)
			subscribed(t, hub, catalog, signedIn("user-1"), `{"type":"subscribe","id":"b","table":"notes","filter":`+test.second+`}`)

			hub.Dispatch(context.Background(), inserted)

			assert.Equal(t, test.wantQueries, catalog.rowQueries())
		})
	}
}

func TestAChangeWithoutItsPrimaryKeyIsSkipped(t *testing.T) {
	catalog := newCatalog()
	catalog.visibleTo = []string{callerrole.Anonymous}
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes"}`)

	hub.Dispatch(context.Background(), keyless)

	assert.Empty(t, drain(session))
}

func TestMissedChangesAreReportedToEverySession(t *testing.T) {
	catalog := newCatalog()
	hub := NewHub(catalog, silentLog)
	session := subscribed(t, hub, catalog, nil, `{"type":"subscribe","id":"a","table":"notes"}`)

	hub.Missed(context.Background())

	assert.Equal(t, "changes_missed", drain(session)[0]["code"])
}
