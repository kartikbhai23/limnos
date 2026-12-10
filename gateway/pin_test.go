package main

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
)

// Inside a pin, allow lets transaction statements through unchecked, so txWord must match one
// transaction statement and nothing else, however comments are placed.
func TestTxWord(t *testing.T) {
	for q, want := range map[string]string{
		"BEGIN":                             "BEGIN",
		"begin transaction;":                "BEGIN",
		"/* {\"node_id\": \"m\"} */\nBEGIN": "BEGIN",
		"START TRANSACTION":                 "BEGIN",
		"COMMIT":                            "COMMIT",
		"end work":                          "COMMIT",
		"ROLLBACK\n/* trailing */":          "ROLLBACK",
		"-- note\nabort":                    "ROLLBACK",
		"COMMIT; DROP TABLE lake.s.t":       "",
		"COMMIT /* x */ DELETE FROM t":      "",
		"COMMIT --\n; DELETE FROM t":        "",
		"COMMIT /* a */ */ DELETE":          "",
		"COMMIT ' /* ' ; DELETE; ' */":      "",
		"BEGIN; SELECT 1":                   "",
		"SELECT 'BEGIN'":                    "",
		"COMMITTED":                         "",
		"":                                  "",
	} {
		if got := txWord(q); got != want {
			t.Errorf("txWord(%q) = %q, want %q", q, got, want)
		}
	}
}

// A pin is keyed on the caller, the session header and the query comment's node_id; without the
// header nothing pins.
func TestKeyFor(t *testing.T) {
	ctx := context.WithValue(context.Background(), principalKey{}, &principal{name: "ci", user: 7})
	q := `/* {"app": "dbt", "dbt_version": "1.11", "node_id": "model.shop.orders"} */` + "\nBEGIN"
	if _, ok := keyFor(ctx, q); ok {
		t.Fatal("pinned without a session header")
	}
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-limnos-session", "abc"))
	k, ok := keyFor(ctx, q)
	if !ok || k != (pinKey{user: 7, session: "abc", node: "model.shop.orders"}) {
		t.Fatalf("got %+v %v", k, ok)
	}
	if k, _ := keyFor(ctx, "/* {\"connection_name\": \"master\"} */ BEGIN"); k.node != "" || k.session != "abc" {
		t.Fatalf("no node_id: got %+v, want the connection's key", k)
	}
}

// New work goes to the server with the fewest pinned models, then the most free slots. A server
// takes at most one fewer pinned models than it has slots, so plain statements always get one; a
// pin that can't be placed waits without holding them up.
func TestTakePins(t *testing.T) {
	none := func() (*sql.DB, error) { return nil, nil }
	a, b := &quackServer{uri: "a", slots: 3, open: none}, &quackServer{uri: "b", slots: 3, open: none}
	p := newPool([]*quackServer{a, b}, 50*time.Millisecond)
	ctx := context.Background()
	s1, _ := p.acquireFor(ctx, true)
	s2, _ := p.acquireFor(ctx, true)
	if s1.srv == s2.srv {
		t.Fatal("second model went to the server already running one")
	}
	s3, _ := p.acquireFor(ctx, true)
	s4, _ := p.acquireFor(ctx, true)
	if s3.srv == s4.srv || a.pins != 2 || b.pins != 2 {
		t.Fatalf("pins a %d, b %d; want 2 each", a.pins, b.pins)
	}
	if _, err := p.acquireFor(ctx, true); err == nil {
		t.Fatal("a fifth model was pinned: each server must keep a slot for other statements")
	}
	plain, err := p.acquire(ctx)
	if err != nil {
		t.Fatalf("a plain statement found no slot beside the pins: %v", err)
	}
	got := make(chan *slot)
	go func() { s, _ := p.acquireFor(ctx, true); got <- s }() // waits: both servers are at their cap
	for p.mu.Lock(); len(p.waiters) == 0; p.mu.Lock() {
		p.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	p.mu.Unlock()
	p.release(plain) // a free slot, but no server may take another pin: it keeps waiting
	p.unpin(s1)      // now s1's server may
	if s := <-got; s == nil || s.srv != s1.srv || s1.srv.pins != 2 {
		t.Fatal("the waiting model didn't get a slot once a pin ended")
	}
	if st := p.status(); st[0]["models"].(int64)+st[1]["models"].(int64) != 5 {
		t.Fatalf("models counted: %v", st)
	}
}

// An idle pin is rolled back and its slot handed back, once: a statement that waited for it, or a
// late COMMIT, neither runs nor hands the slot back again.
func TestReapIdlePin(t *testing.T) {
	db, _ := sql.Open("duckdb", "")
	srv := &quackServer{uri: "a", slots: 2, open: func() (*sql.DB, error) { return db, nil }}
	p := newPool([]*quackServer{srv}, time.Second)
	s := &server{pool: p, pins: newPins(p)}
	sl, _ := p.acquireFor(context.Background(), true)
	conn, err := sl.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	k := pinKey{session: "abc", node: "model.x.y"}
	pn := &pin{key: k, sl: sl, conn: conn, since: time.Now(), used: time.Now().Add(-time.Hour)}
	s.pins.open[k] = pn
	s.pins.reap(time.Minute)
	if s.pins.get(k) != nil || srv.pins != 0 || len(srv.free) != 2 {
		t.Fatalf("after reaping: pin %v, %d pinned, %d free; want gone, 0, 2", s.pins.get(k), srv.pins, len(srv.free))
	}
	ran := false
	err = s.run(context.Background(), pn, "COMMIT", func(*sql.Conn) error { ran = true; return nil })
	if ran || err == nil || srv.pins != 0 || len(srv.free) != 2 {
		t.Fatalf("statement on a reaped pin: ran %v, err %v, %d pinned, %d free", ran, err, srv.pins, len(srv.free))
	}
}

// A statement dbt-limnos marks as inside a transaction must not run on its own where that
// transaction has no pin (another gateway, or after the pin ended): it would commit part of a model.
func TestNoPinRefused(t *testing.T) {
	s := &server{pool: newPool(nil, time.Millisecond)}
	s.pins = newPins(s.pool)
	ctx := context.WithValue(context.Background(), principalKey{}, &principal{name: "ci", user: 7})
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-limnos-session", "abc"))
	node := `/* {"app": "dbt", "node_id": "model.shop.orders"} */` + "\n"
	ran := func(*sql.Conn) error { t.Fatal("the statement ran"); return nil }
	if err := s.session(ctx, "/* limnos: in transaction */\n"+node+"ALTER TABLE t RENAME TO u", ran); err != errNoPin {
		t.Fatalf("marked statement without a pin: got %v, want errNoPin", err)
	}
	// Unmarked statements still go to a server (none here), pinned model or not.
	if err := s.session(ctx, node+"SELECT 1", ran); err != errNoServer {
		t.Fatalf("unmarked statement: got %v, want errNoServer", err)
	}
}

// A check cut short (a readiness probe's timeout, once) says nothing about the servers: it must not
// take them out of rotation. /ready answers from the last finished check, without checking itself.
func TestCheckGivenUp(t *testing.T) {
	down := func() (*sql.DB, error) { return nil, errors.New("connection refused") }
	srv := &quackServer{uri: "a", slots: 2, open: down}
	p := newPool([]*quackServer{srv}, time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.check(ctx)
	if srv.down || p.ready() {
		t.Fatalf("after a cancelled check: down %v, ready %v; want in rotation, not ready yet", srv.down, p.ready())
	}
	if len(srv.free) != 2 {
		t.Fatalf("the check kept a slot: %d free", len(srv.free))
	}
	p.check(context.Background())
	if !srv.down || p.ready() {
		t.Fatalf("after a finished check of an unreachable server: down %v, ready %v", srv.down, p.ready())
	}
}
