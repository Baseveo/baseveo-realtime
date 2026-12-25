package changes

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/baseveo/baseveo-go/callerrole"
	"github.com/baseveo/baseveo-realtime/internal/channels"
)

var errFakeDatabase = errors.New("database unavailable")

// fakeCatalog answers from fixed data and counts the row queries, so tests can check grouping.
type fakeCatalog struct {
	tables map[string]TableInfo
	// readers lists the roles with SELECT, per table.
	readers map[string][]string
	// seeingAllRows lists the roles row level security hides no row from, per table.
	seeingAllRows map[string][]string
	// visibleTo lists the user IDs (or roles, for anon and service_role) that see the row.
	visibleTo []string
	// rowFilterMatches is what a filter on the current row gives.
	rowFilterMatches bool
	// oldValueMatches is what a filter on an old value gives.
	oldValueMatches bool
	failRow         bool
	// filterError is what checking a filter against its column gives.
	filterError error
	// duringRow runs while a row is read.
	duringRow func()

	mutex    sync.Mutex
	rowCalls int
}

func (catalog *fakeCatalog) Describe(_ context.Context, table string) (TableInfo, error) {
	info, found := catalog.tables[table]
	if !found {
		return TableInfo{}, ErrTableNotFound
	}
	return info, nil
}

func (catalog *fakeCatalog) MayRead(_ context.Context, role, table string) (bool, error) {
	for _, reader := range catalog.readers[table] {
		if reader == role {
			return true, nil
		}
	}
	return false, nil
}

func (catalog *fakeCatalog) SeesAllRows(_ context.Context, role, table string) (bool, error) {
	return slices.Contains(catalog.seeingAllRows[table], role), nil
}

func (catalog *fakeCatalog) Row(_ context.Context, caller callerrole.Caller, _ TableInfo, _ []Column, filters []Filter) (json.RawMessage, bool, error) {
	catalog.mutex.Lock()
	catalog.rowCalls++
	catalog.mutex.Unlock()
	if catalog.duringRow != nil {
		catalog.duringRow()
	}
	if catalog.failRow {
		return nil, false, errFakeDatabase
	}
	if len(filters) > 0 && !catalog.rowFilterMatches {
		return nil, false, nil
	}
	for _, viewer := range catalog.visibleTo {
		if viewer == caller.UserID || (caller.UserID == "" && viewer == caller.Role) {
			return json.RawMessage(`{"id":1,"title":"hello"}`), true, nil
		}
	}
	return nil, false, nil
}

func (catalog *fakeCatalog) KeyRecord(_ context.Context, _ TableInfo, _ []Column) (json.RawMessage, error) {
	return json.RawMessage(`{"id":1}`), nil
}

func (catalog *fakeCatalog) CheckFilter(_ context.Context, _ callerrole.Caller, _ TableInfo, _ Filter) error {
	return catalog.filterError
}

func (catalog *fakeCatalog) Matches(_ context.Context, _ TableInfo, filters []Filter, old map[string]string) (bool, error) {
	for _, filter := range filters {
		if _, known := old[filter.Column]; !known {
			return false, nil
		}
	}
	return catalog.oldValueMatches, nil
}

func (catalog *fakeCatalog) rowQueries() int {
	catalog.mutex.Lock()
	defer catalog.mutex.Unlock()
	return catalog.rowCalls
}

// fakeTokens accepts the tokens it lists.
type fakeTokens map[string]SignedIn

func (tokens fakeTokens) Verify(token string) (SignedIn, error) {
	user, found := tokens[token]
	if !found {
		return SignedIn{}, errors.New("bad token")
	}
	return user, nil
}

// fakeClock is a settable time.
type fakeClock struct {
	mutex   sync.Mutex
	current time.Time
}

func (clock *fakeClock) now() time.Time {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	return clock.current
}

func (clock *fakeClock) set(value time.Time) {
	clock.mutex.Lock()
	defer clock.mutex.Unlock()
	clock.current = value
}

var (
	testStart  = time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	anonymous  = callerrole.Caller{Role: callerrole.Anonymous}
	notesTable = TableInfo{Name: "notes", Columns: map[string]string{"id": "bigint", "owner": "uuid"}, Key: []string{"id"}, Published: true}
)

func newCatalog() *fakeCatalog {
	return &fakeCatalog{
		tables: map[string]TableInfo{
			"notes":   notesTable,
			"private": {Name: "private", Columns: map[string]string{"id": "bigint"}, Key: []string{"id"}, Published: false},
			"log":     {Name: "log", Columns: map[string]string{"line": "text"}, Published: true},
		},
		readers: map[string][]string{
			"notes": {callerrole.Anonymous, callerrole.Authenticated},
			"log":   {callerrole.Anonymous},
			// private is readable, so that its refusal is about the publication, not the privilege.
			"private": {callerrole.Anonymous, callerrole.Authenticated},
		},
	}
}

// fakeAuthorizer gives fixed rights in private channels, per role.
type fakeAuthorizer struct {
	rights map[string]channels.Rights
	fail   bool
}

func (authorizer *fakeAuthorizer) Authorize(_ context.Context, caller callerrole.Caller, _ string) (channels.Rights, error) {
	if authorizer.fail {
		return channels.Rights{}, errFakeDatabase
	}
	return authorizer.rights[caller.Role], nil
}

type sessionSetup struct {
	catalog          *fakeCatalog
	clock            *fakeClock
	baseline         callerrole.Caller
	user             *SignedIn
	tokens           fakeTokens
	credentials      CredentialChecker
	outbox           int
	registry         *channels.Registry
	authorizer       *fakeAuthorizer
	noPublicChannels bool
	messagesLimit    int
}

// sequence returns ref-1, ref-2…, for predictable presence keys and references.
func sequence() func() string {
	next := 0
	var mutex sync.Mutex
	return func() string {
		mutex.Lock()
		defer mutex.Unlock()
		next++
		return "ref-" + strconv.Itoa(next)
	}
}

func newTestSession(setup sessionSetup) *Session {
	if setup.catalog == nil {
		setup.catalog = newCatalog()
	}
	if setup.clock == nil {
		setup.clock = &fakeClock{current: testStart}
	}
	if setup.baseline.Role == "" {
		setup.baseline = anonymous
	}
	if setup.outbox == 0 {
		setup.outbox = 16
	}
	if setup.registry == nil {
		setup.registry = channels.NewRegistry(sequence())
	}
	if setup.authorizer == nil {
		setup.authorizer = &fakeAuthorizer{}
	}
	if setup.messagesLimit == 0 {
		setup.messagesLimit = 1000
	}
	return NewSession(SessionOptions{
		Baseline:             setup.baseline,
		User:                 setup.user,
		Catalog:              setup.catalog,
		Tokens:               setup.tokens,
		Credentials:          setup.credentials,
		Now:                  setup.clock.now,
		MaxSubscriptions:     2,
		OutboxSize:           setup.outbox,
		Channels:             setup.registry,
		Authorizer:           setup.authorizer,
		PublicChannels:       !setup.noPublicChannels,
		MaxMessagesPerSecond: setup.messagesLimit,
	})
}

// drain returns the queued messages, decoded.
func drain(session *Session) []map[string]any {
	var messages []map[string]any
	for {
		select {
		case raw := <-session.Outbox():
			messages = append(messages, decoded(raw))
		default:
			return messages
		}
	}
}

func decoded(raw Outgoing) map[string]any {
	var message map[string]any
	if err := json.Unmarshal(raw.Data, &message); err != nil {
		panic(err)
	}
	return message
}
