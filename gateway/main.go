// Command gateway is the Flight SQL entry point for Limnos. It authenticates each call
// with a personal token (or the break-glass admin token), checks every statement against the
// caller's data grants (see access.go) and runs it on one Quack server.
package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	duckdb "github.com/duckdb/duckdb-go/v2"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "install-extensions" {
		// Run at image build time, so the gateway never downloads extensions at run time.
		db, err := sql.Open("duckdb", "")
		if err != nil {
			log.Fatal(err)
		}
		if _, err := db.Exec("INSTALL quack; INSTALL httpfs"); err != nil { // httpfs carries Quack over HTTPS
			log.Fatal(err)
		}
		return
	}

	// Per Quack server: DuckDB fails extra queries with "Out of Memory" instead of queueing them, so
	// the gateway queues them itself (see pool.go). Throughput is bound by cores, so a small cap costs little.
	slots, err := strconv.Atoi(getenv("MAX_CONCURRENT_QUERIES", "4"))
	if err != nil || slots < 1 {
		log.Fatal("MAX_CONCURRENT_QUERIES must be a positive whole number")
	}
	wait, err := time.ParseDuration(getenv("QUEUE_TIMEOUT", "30s"))
	if err != nil || wait <= 0 {
		log.Fatal("QUEUE_TIMEOUT must be a positive duration such as 30s")
	}

	setup := []string{"LOAD quack", "LOAD httpfs", "SET autoinstall_known_extensions = false"}
	if ca := os.Getenv("QUACK_CA_FILE"); ca != "" {
		setup = append(setup, "SET GLOBAL ca_cert_file = "+quote(ca))
	}
	// QUACK_URIS lists the Quack servers, separated by commas; QUACK_URI names a single one.
	uris := strings.FieldsFunc(getenv("QUACK_URIS", os.Getenv("QUACK_URI")), func(r rune) bool { return r == ',' || r == ' ' })
	if len(uris) == 0 {
		log.Fatal("QUACK_URIS must name at least one Quack server")
	}
	token := mustEnv("QUACK_TOKEN")
	var servers []*quackServer
	for _, uri := range uris {
		attach := append(setup[:len(setup):len(setup)], fmt.Sprintf("ATTACH %s AS lakeserver (TOKEN %s)", quote(uri), quote(token)))
		servers = append(servers, &quackServer{uri: uri, slots: slots, open: func() (*sql.DB, error) { return open(attach) }})
	}
	local, err := sql.Open("duckdb", "")
	if err == nil {
		err = local.QueryRow("SELECT version()").Scan(&localVersion)
		local.Close()
	}
	if err != nil {
		log.Fatal(err)
	}
	p := newPool(servers, wait)
	go func() { // keeps each server's figures fresh, and puts a server that is back into rotation
		for range time.Tick(liveEvery) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			p.check(ctx)
			cancel()
		}
	}()

	// Personal tokens, users and grants are read from the control plane's tables in the
	// catalog database, so SQL clients keep working while the control plane is down.
	pg, err := sql.Open("pgx", mustEnv("PG_DSN"))
	if err != nil {
		log.Fatal(err)
	}
	pg.SetMaxOpenConns(4)
	auth := &tokens{admin: []byte("Bearer " + mustEnv("ADMIN_TOKEN")), pg: pg, cache: map[[32]byte]cached{}, used: map[int64]time.Time{}}
	go auth.flushUsed(time.Minute)
	statements = newStatementLog(pg)
	go statements.run()
	go inflight.run(pg, p)
	s := flight.NewServerWithMiddleware([]flight.ServerMiddleware{stats.middleware(), auth.middleware()})
	pins := newPins(p)
	go func() {
		for range time.Tick(time.Minute) {
			pins.reap(pinIdle)
		}
	}()
	s.RegisterFlightService(flightsql.NewFlightServer(&server{pool: p, pins: pins}))
	if err := s.Init(getenv("LISTEN_ADDR", "0.0.0.0:31337")); err != nil {
		log.Fatal(err)
	}
	s.SetShutdownOnSignals(os.Interrupt, syscall.SIGTERM)
	go func() { log.Fatal(serveMetrics(getenv("METRICS_ADDR", "0.0.0.0:9090"), p)) }()
	log.Printf("gateway listening on %s", s.Addr())
	if err := s.Serve(); err != nil {
		log.Fatal(err)
	}
}

// open starts an in-memory DuckDB instance and runs setup, which attaches the Quack server.
func open(setup []string) (*sql.DB, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2) // the statement's own, and one more for a kill to supersede it (see live.cancel)
	for _, stmt := range setup {
		if _, err := db.Exec(stmt); err != nil {
			db.Close()
			return nil, fmt.Errorf("start-up step %s failed: %w", strings.Fields(stmt)[0], err) // never the statement: it holds the token
		}
	}
	return db, nil
}

type server struct {
	flightsql.BaseServer
	pool *pool
	pins *pins
}

// session runs fn, which runs statement q, on a connection CONNECT-ed to a Quack server, once a
// slot is free (see pool.go). A server that can't be reached leaves rotation and the statement
// goes to another. It always DISCONNECTs: the connection otherwise keeps forwarding to the
// server. For a caller whose grants are checked, fn runs inside one transaction, so a statement's
// check (allow) and its run see the same catalog snapshot.
//
// A statement of a pinned model, and the BEGIN that opens its pin, run in the pin's session
// instead (see pin.go). q "" never pins.
func (s *server) session(ctx context.Context, q string, fn func(*sql.Conn) error) (err error) {
	if k, ok := keyFor(ctx, q); ok && q != "" {
		if pn := s.pins.get(k); pn != nil {
			return s.run(ctx, pn, q, fn)
		}
		if txWord(q) == "BEGIN" {
			return s.begin(ctx, k, fn)
		}
		if inTransaction.MatchString(q) {
			log.Printf("no pin: %s, session %s: refused", k.label(), k.session)
			return errNoPin
		}
	}
	p := caller(ctx)
	checked := p != nil && !p.admin // allow refuses a missing caller
	first := "SELECT 1"             // a cheap round trip, to find out the Quack connection still works
	if checked {
		first = "BEGIN TRANSACTION"
	}
	sl, conn, err := s.connect(ctx, first, false)
	if err != nil {
		return err
	}
	onSlot(ctx, sl)
	defer func() {
		onSlot(ctx, nil)
		disconnect(conn)
		if lost(err) { // the server restarted while the statement ran: the next query opens a new instance
			sl.db.Close()
			sl.db = nil
		}
		s.pool.release(sl)
	}()
	if !checked {
		return fn(conn) // break-glass statements such as CHECKPOINT can't run in a transaction
	}
	if err = fn(conn); err != nil {
		if _, rerr := conn.ExecContext(context.Background(), "ROLLBACK"); rerr != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		return err
	}
	if _, err = conn.ExecContext(context.Background(), "COMMIT"); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	return err
}

// connect takes a slot (for a pinned model if pin) and CONNECTs one of its connections, running
// first there. A server that can't be reached leaves rotation and the next slot comes from another.
func (s *server) connect(ctx context.Context, first string, pin bool) (*slot, *sql.Conn, error) {
	for { // ends: each failure takes a server out, and acquire fails once none is left
		sl, err := s.pool.acquireFor(ctx, pin)
		if err != nil {
			return nil, nil, err
		}
		conn, err := sl.connect(ctx, first)
		if err == nil {
			return sl, conn, nil
		}
		if status.Code(err) == codes.Unavailable {
			s.pool.setDown(sl.srv, true, err)
		}
		if pin {
			s.pool.unpin(sl)
		} else {
			s.pool.release(sl)
		}
		if status.Code(err) != codes.Unavailable {
			return nil, nil, err
		}
	}
}

// lost reports whether err says the Quack server doesn't know the instance's connection, as
// after the server restarts.
func lost(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Invalid connection id")
}

func (s *server) GetFlightInfoStatement(ctx context.Context, q flightsql.StatementQuery, d *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	return flightInfo(q.GetQuery(), d)
}

// flightInfo hands out a ticket that carries the SQL itself. Tickets aren't signed and don't
// need to be: DoGetStatement checks the SQL against the grants of whoever redeems the ticket.
func flightInfo(query string, d *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	tkt, err := flightsql.CreateStatementQueryTicket([]byte(query))
	if err != nil {
		return nil, err
	}
	return &flight.FlightInfo{
		FlightDescriptor: d,
		Endpoint:         []*flight.FlightEndpoint{{Ticket: &flight.Ticket{Ticket: tkt}}},
		TotalRecords:     -1,
		TotalBytes:       -1,
	}, nil
}

func (s *server) DoGetStatement(ctx context.Context, t flightsql.StatementQueryTicket) (*arrow.Schema, <-chan flight.StreamChunk, error) {
	query := string(t.GetStatementHandle())
	schema, errc, out := make(chan *arrow.Schema, 1), make(chan error, 1), make(chan flight.StreamChunk)
	go func() {
		defer close(out)
		started, start, rows := false, time.Now(), int64(0)
		ctx, lq := inflight.track(ctx, query)
		err := s.session(ctx, query, func(conn *sql.Conn) error {
			run, done, err := allow(ctx, conn, query)
			if err != nil {
				return err
			}
			defer done()
			return run.Raw(func(dc any) error {
				ar, err := duckdb.NewArrowFromConn(dc.(driver.Conn))
				if err != nil {
					return err
				}
				rdr, err := ar.QueryContext(ctx, query)
				if err != nil {
					return err
				}
				defer rdr.Release()
				schema <- rdr.Schema()
				started = true
				for rdr.Next() {
					rec := rdr.RecordBatch()
					rows += rec.NumRows()
					lq.rows.Store(rows)
					rec.Retain() // the Flight server releases each chunk after sending it
					select {
					case out <- flight.StreamChunk{Data: rec}:
					case <-ctx.Done():
						rec.Release()
						return ctx.Err()
					}
				}
				return rdr.Err()
			})
		})
		err = inflight.finish(ctx, lq, err)
		if !started {
			rows = -1
		}
		statements.record(ctx, query, start, rows, err)
		switch {
		case err == nil:
		case started:
			out <- flight.StreamChunk{Err: err}
		default:
			errc <- err
		}
	}()
	select {
	case sc := <-schema:
		return sc, out, nil
	case err := <-errc:
		return nil, nil, grpcError(err)
	}
}

func (s *server) DoPutCommandStatementUpdate(ctx context.Context, cmd flightsql.StatementUpdate) (int64, error) {
	n, start := int64(-1), time.Now()
	ctx, lq := inflight.track(ctx, cmd.GetQuery())
	err := s.session(ctx, cmd.GetQuery(), func(conn *sql.Conn) (err error) {
		n, err = exec(ctx, conn, cmd.GetQuery())
		return err
	})
	err = inflight.finish(ctx, lq, err)
	statements.record(ctx, cmd.GetQuery(), start, n, err)
	if err != nil {
		return 0, grpcError(err)
	}
	return n, nil
}

// exec checks one statement, runs it and returns the rows it changed, or -1 if it didn't run.
// Through Quack the driver's RowsAffected is 0, so the count comes from the Count column
// DuckDB returns for writes.
func exec(ctx context.Context, conn *sql.Conn, q string) (int64, error) {
	run, done, err := allow(ctx, conn, q)
	if err != nil {
		return -1, err
	}
	defer done()
	rows, err := run.QueryContext(ctx, q)
	if err != nil {
		return -1, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return -1, err
	}
	var total int64
	for rows.Next() {
		if len(cols) == 1 && cols[0] == "Count" {
			var n int64
			if err := rows.Scan(&n); err != nil {
				return -1, err
			}
			total += n
		}
	}
	return total, rows.Err()
}

// resultSchema reads the result schema of query, rendered with parameters bound or as
// NULL, without fetching rows. Statements that cannot be a subquery have none.
func (s *server) resultSchema(ctx context.Context, query string) (*arrow.Schema, error) {
	var schema *arrow.Schema
	q := "SELECT * FROM (\n" + query + "\n) LIMIT 0" // newlines end a trailing -- comment
	// Never pinned: a wrapped statement that can't be a subquery fails, which would abort a pinned
	// model's transaction. So the schema can't see tables the model's open transaction created.
	err := s.session(ctx, "", func(conn *sql.Conn) error {
		run, done, err := allow(ctx, conn, q) // checked as wrapped, since that is what runs
		if err != nil {
			return err
		}
		defer done()
		return run.Raw(func(dc any) error {
			ar, err := duckdb.NewArrowFromConn(dc.(driver.Conn))
			if err != nil {
				return err
			}
			rdr, err := ar.QueryContext(ctx, q)
			if err != nil {
				return err
			}
			defer rdr.Release()
			schema = rdr.Schema()
			return nil
		})
	})
	return schema, err
}

// A prepared statement's handle carries its SQL and, once parameters are bound, the SQL
// with their values rendered in (see render.go). With the state in the handle, any
// replica can serve any call and nothing is held when a client never closes it.
// Like tickets, handles aren't signed: whatever SQL they carry is checked when it runs.
type prepared struct {
	Query string `json:"query"`
	Bound string `json:"bound,omitempty"`
}

func decodeHandle(h []byte) (prepared, error) {
	var p prepared
	if err := json.Unmarshal(h, &p); err != nil {
		return p, status.Error(codes.InvalidArgument, "invalid prepared statement handle")
	}
	return p, nil
}

// sql is what runs: the bound SQL, or the query itself if it takes no parameters.
func (p prepared) sql() (string, error) {
	if p.Bound != "" {
		return p.Bound, nil
	}
	q, err := bind(p.Query, nil, 0)
	if err != nil {
		return "", status.Error(codes.InvalidArgument, err.Error())
	}
	return q, nil
}

func (s *server) CreatePreparedStatement(ctx context.Context, req flightsql.ActionCreatePreparedStatementRequest) (flightsql.ActionCreatePreparedStatementResult, error) {
	var res flightsql.ActionCreatePreparedStatementResult
	if _, err := placeholders(req.GetQuery()); err != nil {
		return res, status.Error(codes.InvalidArgument, err.Error())
	}
	res.Handle, _ = json.Marshal(prepared{Query: req.GetQuery()})
	// Clients such as ADBC take the result schema from here rather than asking for it.
	// Parameters count as NULL, so a column that is only a parameter has type null.
	if q, err := withNulls(req.GetQuery()); err == nil {
		if res.DatasetSchema, err = s.resultSchema(ctx, q); status.Code(err) == codes.ResourceExhausted || status.Code(err) == codes.Canceled {
			return res, err
		}
	}
	return res, nil
}

func (s *server) ClosePreparedStatement(context.Context, flightsql.ActionClosePreparedStatementRequest) error {
	return nil // the handle holds all the state
}

// DoPutPreparedStatementQuery binds one row of parameters and returns the updated handle.
func (s *server) DoPutPreparedStatementQuery(ctx context.Context, cmd flightsql.PreparedStatementQuery, rdr flight.MessageReader, _ flight.MetadataWriter) ([]byte, error) {
	p, err := decodeHandle(cmd.GetPreparedStatementHandle())
	if err != nil {
		return nil, err
	}
	stmts, err := bindAll(p.Query, rdr)
	if err != nil {
		return nil, err
	}
	switch len(stmts) {
	case 0:
		p.Bound = ""
	case 1:
		p.Bound = stmts[0]
	default:
		return nil, status.Error(codes.InvalidArgument, "a query takes one row of parameters")
	}
	return json.Marshal(p)
}

// GetFlightInfoPreparedStatement hands out a plain statement ticket, so results stream
// through DoGetStatement like any other query.
func (s *server) GetFlightInfoPreparedStatement(ctx context.Context, cmd flightsql.PreparedStatementQuery, d *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	p, err := decodeHandle(cmd.GetPreparedStatementHandle())
	if err != nil {
		return nil, err
	}
	q, err := p.sql()
	if err != nil {
		return nil, err
	}
	return flightInfo(q, d)
}

// GetSchemaPreparedStatement reads the result schema without fetching rows. Before
// parameters are bound they count as NULL.
func (s *server) GetSchemaPreparedStatement(ctx context.Context, cmd flightsql.PreparedStatementQuery, _ *flight.FlightDescriptor) (*flight.SchemaResult, error) {
	p, err := decodeHandle(cmd.GetPreparedStatementHandle())
	if err != nil {
		return nil, err
	}
	q := p.Bound
	if q == "" {
		if q, err = withNulls(p.Query); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	schema, err := s.resultSchema(ctx, q)
	if err != nil {
		return nil, grpcError(err)
	}
	return &flight.SchemaResult{Schema: flight.SerializeSchema(schema, memory.DefaultAllocator)}, nil
}

// DoPutPreparedStatementUpdate runs the statement once per row of parameters, on one
// connection, and returns the total rows affected.
// Each row is checked like a statement of its own. For a checked caller all rows run in one
// transaction (see session); shortcut: for the break-glass token they run one by one, so a
// failure leaves the earlier rows applied.
func (s *server) DoPutPreparedStatementUpdate(ctx context.Context, cmd flightsql.PreparedStatementUpdate, rdr flight.MessageReader) (int64, error) {
	p, err := decodeHandle(cmd.GetPreparedStatementHandle())
	if err != nil {
		return 0, err
	}
	stmts, err := bindAll(p.Query, rdr)
	if err != nil {
		return 0, err
	}
	if len(stmts) == 0 {
		q, err := p.sql()
		if err != nil {
			return 0, err
		}
		stmts = []string{q}
	}
	var total int64
	ran := 0                                // statements logged so far; each row's statement is logged on its own
	ctx, lq := inflight.track(ctx, p.Query) // live as one statement, however many rows of parameters
	err = s.session(ctx, p.Query, func(conn *sql.Conn) error {
		for _, q := range stmts {
			start := time.Now()
			n, err := exec(ctx, conn, q)
			err = why(ctx, err)
			statements.record(ctx, q, start, n, err)
			ran++
			if err != nil {
				return err
			}
			total += n
		}
		return nil
	})
	err = inflight.finish(ctx, lq, err)
	if err != nil && ran == 0 { // refused before any ran, such as no free query slot
		statements.record(ctx, stmts[0], time.Now(), -1, err)
	}
	if err != nil {
		return 0, grpcError(err)
	}
	return total, nil
}

// bindAll renders query once for every row of parameters the client sent.
func bindAll(query string, rdr flight.MessageReader) ([]string, error) {
	var stmts []string
	for rdr.Next() {
		rec := rdr.RecordBatch()
		for i := 0; i < int(rec.NumRows()); i++ {
			q, err := bind(query, rec, i)
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			stmts = append(stmts, q)
		}
	}
	if err := rdr.Err(); err != nil && !errors.Is(err, io.EOF) {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return stmts, nil
}

// grpcError keeps status errors, such as a full queue, and reports anything else as a bad query.
func grpcError(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.InvalidArgument, err.Error())
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("%s must be set", key)
	}
	return v
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
