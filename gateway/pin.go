// Pins keep a dbt model on one Quack server, in one session, from its BEGIN to its COMMIT or
// ROLLBACK: an open transaction exists only on the server, and in the session, that started it.
// So one dbt run can spread its models over a pool's servers while each model's statements stay
// together.
//
// A pin is keyed on the caller, the client connection (the x-limnos-session header, which
// dbt-limnos sets to a new id per connection) and the node_id in dbt's query comment, or ""
// for a transaction without one. A BEGIN with a session header opens a pin: it takes a query slot
// (see pool.take: fewest pinned models, then most free slots, and at most one fewer pinned models
// than a server has slots, so other clients always find one) and holds it, and the slot's Quack
// session, until COMMIT or ROLLBACK. Statements with the same key run there, inside that
// transaction, each still checked against the caller's grants. Everything else, metadata queries
// included, runs on any server, one transaction per statement, as before.
//
// When a server dies mid-model the statement's error goes back to dbt, which rolls back (the pin
// ends) and fails the model, for `dbt retry` to rerun. Only a failure before BEGIN is retried
// here, on another server: nothing has run yet. The same goes for a gateway that stops: the edge
// sends the session's next calls to another gateway, which has no pin for them, and refuses each
// statement dbt-limnos marks as inside a transaction rather than run it on its own.
package main

import (
	"context"
	"database/sql"
	"log"
	"regexp"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// pinIdle is how long a pin may wait for its next statement before it is rolled back and its
// slot freed, as when a client dies with a transaction open.
const pinIdle = 10 * time.Minute

type pinKey struct {
	user    int64
	token   int64
	admin   bool
	session string
	node    string
}

type pin struct {
	key   pinKey
	sl    *slot
	conn  *sql.Conn
	since time.Time
	mu    sync.Mutex // held while a statement runs: one at a time, and the reaper skips a busy pin
	used  time.Time  // when its last statement ended; guarded by mu
	ended bool       // guarded by pins.mu
}

type pins struct {
	mu   sync.Mutex
	open map[pinKey]*pin
	pool *pool
}

func newPins(p *pool) *pins { return &pins{open: map[pinKey]*pin{}, pool: p} }

// pinnedConns holds the connections of open pins: allow, which gets the connection a statement runs
// on, lets a pinned model's BEGIN, COMMIT and ROLLBACK through.
var pinnedConns sync.Map

// pinned reports whether conn holds a pinned model's transaction.
func pinned(conn *sql.Conn) bool { _, ok := pinnedConns.Load(conn); return ok }

var (
	nodeID = regexp.MustCompile(`/\*[^*]*"node_id":\s*"([^"]+)"`)
	// One transaction statement and nothing else, once comments are gone. Allow lets these through
	// unchecked inside a pin, so the match must be exact: anything left over fails closed.
	txStatement = regexp.MustCompile(`(?i)^\s*(BEGIN|START|COMMIT|END|ROLLBACK|ABORT)(\s+(TRANSACTION|WORK))?\s*;?\s*$`)
	comments    = regexp.MustCompile(`(?s)/\*.*?\*/|--[^\n]*`)
	// dbt-limnos marks the statements it sends inside an open transaction.
	inTransaction = regexp.MustCompile(`/\* limnos: in transaction \*/`)
)

// errNoPin refuses a statement marked as inside a transaction that has no pin here: run on its own
// it would commit part of a model. Its transaction is on a gateway that stopped, or on another one
// (the edge moves a session's calls when the gateways change), or was rolled back.
var errNoPin = status.Error(codes.FailedPrecondition, "this statement's transaction isn't open on this gateway "+
	"(the gateway restarted or changed, or the transaction was rolled back): roll back and run it again")

// txWord returns BEGIN, COMMIT or ROLLBACK if q is exactly one transaction statement, else "".
func txWord(q string) string {
	m := txStatement.FindStringSubmatch(comments.ReplaceAllString(q, " "))
	if m == nil {
		return ""
	}
	switch strings.ToUpper(m[1]) {
	case "BEGIN", "START":
		return "BEGIN"
	case "COMMIT", "END":
		return "COMMIT"
	}
	return "ROLLBACK"
}

// keyFor returns q's pin key, or false if the client sent no session header.
func keyFor(ctx context.Context, q string) (pinKey, bool) {
	md, _ := metadata.FromIncomingContext(ctx)
	ids := md.Get("x-limnos-session")
	p := caller(ctx)
	if len(ids) == 0 || ids[0] == "" || p == nil {
		return pinKey{}, false
	}
	k := pinKey{user: p.user, token: p.token, admin: p.admin, session: ids[0]}
	if m := nodeID.FindStringSubmatch(q); m != nil {
		k.node = m[1]
	}
	return k, true
}

func (ps *pins) get(k pinKey) *pin {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.open[k]
}

// begin opens a pin for k: a slot whose server is chosen now, holding a Quack session in which fn
// runs the client's BEGIN.
func (s *server) begin(ctx context.Context, k pinKey, fn func(*sql.Conn) error) error {
	sl, conn, err := s.connect(ctx, "SELECT 1", true) // fails over to another server: nothing has run yet
	if err != nil {
		return err
	}
	pn := &pin{key: k, sl: sl, conn: conn, since: time.Now()}
	pinnedConns.Store(conn, pn)
	onSlot(ctx, sl)
	err = fn(conn)
	onSlot(ctx, nil)
	if err != nil {
		s.pins.end(pn, err)
		return err
	}
	pn.used = time.Now()
	s.pins.mu.Lock()
	old := s.pins.open[k]
	s.pins.open[k] = pn
	s.pins.mu.Unlock()
	if old != nil { // a second BEGIN on the same key: DuckDB would refuse it, but the old one is lost anyway
		s.pins.end(old, status.Error(codes.Aborted, "replaced by a new transaction"))
	}
	log.Printf("pin open: %s on %s, session %s", k.label(), sl.srv.uri, k.session)
	return nil
}

// run runs fn on pn's session, inside its transaction, and ends the pin after COMMIT or ROLLBACK
// (whether or not they succeed) or once the server has lost the session.
func (s *server) run(ctx context.Context, pn *pin, q string, fn func(*sql.Conn) error) error {
	pn.mu.Lock()
	defer pn.mu.Unlock()
	s.pins.mu.Lock()
	ended := pn.ended // the reaper got it while this statement waited
	s.pins.mu.Unlock()
	if ended {
		return status.Error(codes.Aborted, "the transaction was rolled back after waiting too long for a statement")
	}
	onSlot(ctx, pn.sl)
	err := fn(pn.conn)
	onSlot(ctx, nil)
	pn.used = time.Now()
	if w := txWord(q); w == "COMMIT" || w == "ROLLBACK" || lost(err) {
		s.pins.end(pn, err)
	}
	return err
}

// end takes pn off the list, rolls back what is still open, and hands its slot back. err is how
// its last statement ended: after a lost server the slot's instance is replaced.
func (ps *pins) end(pn *pin, err error) {
	ps.mu.Lock()
	if pn.ended {
		ps.mu.Unlock()
		return
	}
	pn.ended = true
	if ps.open[pn.key] == pn {
		delete(ps.open, pn.key)
	}
	ps.mu.Unlock()
	pinnedConns.Delete(pn.conn)
	if err != nil {
		_, _ = pn.conn.ExecContext(context.Background(), "ROLLBACK") // fails harmlessly when nothing is open
	}
	disconnect(pn.conn)
	if lost(err) {
		pn.sl.db.Close()
		pn.sl.db = nil
	}
	ps.pool.unpin(pn.sl)
	result := "done"
	if err != nil {
		result = strings.SplitN(err.Error(), "\n", 2)[0]
	}
	log.Printf("pin close: %s on %s after %s: %s", pn.key.label(), pn.sl.srv.uri, time.Since(pn.since).Round(time.Millisecond), result)
}

// reap rolls back pins that have waited longer than idle for their next statement.
func (ps *pins) reap(idle time.Duration) {
	ps.mu.Lock()
	list := make([]*pin, 0, len(ps.open))
	for _, pn := range ps.open {
		list = append(list, pn)
	}
	ps.mu.Unlock()
	for _, pn := range list {
		if pn.mu.TryLock() { // a pin running a statement is busy, not idle
			if time.Since(pn.used) > idle {
				ps.end(pn, status.Errorf(codes.DeadlineExceeded, "no statement for %s: rolled back", idle))
			}
			pn.mu.Unlock()
		}
	}
}

func (k pinKey) label() string {
	if k.node == "" {
		return "session " + k.session
	}
	return k.node
}
