// Package sqlfront serves a read-only MySQL-protocol view of a chronomq Hub.
//
// It exposes three tables in the "chronomq" database:
//
//	jobs       one row per pending job (id, trigger_at, body, ...)
//	spokes     one row per spoke (time bucket) in the hub
//	hub_stats  the hub's counters
//
// Reads are best effort, not a consistent snapshot: the hub lock is held only to
// list spokes, and each spoke is locked on its own while its jobs are copied.
package sqlfront

import (
	"context"
	"errors"
	"time"

	sqle "github.com/dolthub/go-mysql-server"
	"github.com/dolthub/go-mysql-server/server"
	"github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/go-mysql-server/sql/analyzer"
	"github.com/dolthub/vitess/go/mysql"
	"github.com/rs/zerolog/log"

	"github.com/chronomq/chronomq/pkg/chronomq"
	"github.com/chronomq/chronomq/pkg/metrics"
)

// Config configures the SQL frontend.
type Config struct {
	// Addr is the host:port to listen on.
	Addr string
	// User and Password are the only credentials accepted. Password is required
	// unless AllowAnonymous is set.
	User     string
	Password string
	// AllowAnonymous accepts any username with no password. Use only for local testing.
	AllowAnonymous bool
	// MaxConnections caps concurrent client connections. 0 means no limit.
	MaxConnections uint64
	// QueryTimeout bounds how long a query may spend scanning jobs. 0 means no limit.
	QueryTimeout time.Duration
}

// DefaultUser is the username used when Config.User is empty.
const DefaultUser = "chronomq"

// ErrNoPassword is returned when no password is configured and anonymous access is not allowed.
var ErrNoPassword = errors.New("chronomq sql frontend: a password is required (or set AllowAnonymous)")

// NewEngine builds a read-only query engine over hub. It is exported for embedding and tests;
// most callers want Start.
func NewEngine(hub *chronomq.Hub, queryTimeout time.Duration) *sqle.Engine {
	pro := &provider{db: newDatabase(hub, queryTimeout)}
	a := analyzer.NewBuilder(pro).AddPostValidationRule(guardRuleID, guardRule).Build()
	return sqle.New(a, &sqle.Config{IsReadOnly: true})
}

// Server is a running SQL frontend.
type Server struct {
	srv  *server.Server
	done chan struct{}
}

// Start listens on cfg.Addr and serves queries in the background.
func Start(hub *chronomq.Hub, cfg Config) (*Server, error) {
	if cfg.Password == "" && !cfg.AllowAnonymous {
		return nil, ErrNoPassword
	}
	if cfg.User == "" {
		cfg.User = DefaultUser
	}
	routeLibraryLogs()

	engine := NewEngine(hub, cfg.QueryTimeout)
	if cfg.Password != "" {
		db := engine.Analyzer.Catalog.MySQLDb
		ed := db.Editor()
		db.AddSuperUser(ed, cfg.User, "%", cfg.Password)
		ed.Close()
		db.SetEnabled(true)
	}

	srv, err := server.NewServer(server.Config{
		Protocol:       "tcp",
		Address:        cfg.Addr,
		MaxConnections: cfg.MaxConnections,
	}, engine, sql.NewContext, newSession, eventListener{})
	if err != nil {
		return nil, err
	}

	s := &Server{srv: srv, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		if err := srv.Start(); err != nil {
			log.Error().Err(err).Msg("SQL frontend stopped")
		}
	}()
	log.Info().Str("addr", cfg.Addr).Bool("anonymous", cfg.Password == "").Msg("SQL frontend listening")
	return s, nil
}

// Addr returns the address the server is listening on.
func (s *Server) Addr() string { return s.srv.Listener.Addr().String() }

// Close stops accepting connections and waits for the accept loop to exit.
// Queries already running are not interrupted.
func (s *Server) Close() error {
	err := s.srv.Close()
	<-s.done
	return err
}

func newSession(_ context.Context, conn *mysql.Conn, addr string) (sql.Session, error) {
	client := sql.Client{Capabilities: conn.Capabilities}
	if u, ok := conn.UserData.(sql.MysqlConnectionUser); ok {
		client.Address, client.User = u.Host, u.User
	}
	s := sql.NewBaseSessionWithClientServer(addr, client, conn.ConnectionID)
	s.SetCurrentDatabase(DatabaseName)
	return s, nil
}

type eventListener struct{}

func (eventListener) ClientConnected()    { go metrics.Incr("sql.conn.open") }
func (eventListener) ClientDisconnected() { go metrics.Incr("sql.conn.close") }
func (eventListener) QueryStarted()       { go metrics.Incr("sql.query") }
func (eventListener) QueryCompleted(success bool, d time.Duration) {
	start := time.Now().Add(-d)
	if success {
		go metrics.Time("sql.query.duration", start)
	} else {
		go metrics.Incr("sql.query.error")
	}
}
