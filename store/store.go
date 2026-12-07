// Package store is foray's local run history, kept in a SQLite file. It
// implements core.Store: it records the events of every run a Client launches
// and answers questions about them after the cluster has forgotten the runs.
//
// The store is a memory, not a source of truth. It never decides anything
// about live state, and deleting the file loses history and nothing else.
//
// Everything is recorded in plain text, script source and logs included. The
// file and its directory are private to the user (0600 and 0700); the tool is
// meant for the machines of authorized developers.
package store

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver

	"github.com/Olian04/foray/core"
	"github.com/Olian04/foray/plan"
)

// DefaultMaxLogBytes caps the stored log of one run.
const DefaultMaxLogBytes = 10 << 20

const (
	flushLines    = 128
	flushInterval = time.Second
	defaultLimit  = 50
)

var _ core.Store = (*Store)(nil)

// Store is a SQLite-backed core.Store. It is safe for concurrent use, and
// several foray processes may share one file.
type Store struct {
	db     *sql.DB
	logCap int64
	now    func() time.Time

	mu   sync.Mutex
	bufs map[string]*logBuf // by run ID; guarded by mu
}

// logBuf holds log lines not yet written.
type logBuf struct {
	lines     []logLine
	stored    int64 // bytes already accepted for this run, written or not
	truncated bool
	last      time.Time
}

type logLine struct {
	seq    uint64
	ts     time.Time
	stream string
	line   string
}

// Option configures Open.
type Option func(*Store)

// WithMaxLogBytes caps the stored log of one run; lines past the cap are
// dropped and the run is marked truncated. Non-positive means the default.
func WithMaxLogBytes(n int64) Option {
	return func(s *Store) {
		if n > 0 {
			s.logCap = n
		}
	}
}

// WithClock overrides the clock used for timestamps.
func WithClock(now func() time.Time) Option { return func(s *Store) { s.now = now } }

// Open opens, creating if needed, the database at path. Its directory and the
// file are created private to the user.
func Open(path string, opts ...Option) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	// Create the file ourselves so it is never briefly world-readable.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	dsn := "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	// One connection serializes this process's writes; busy_timeout covers
	// other foray processes.
	db.SetMaxOpenConns(1)
	s := &Store{db: db, logCap: DefaultMaxLogBytes, now: time.Now, bufs: map[string]*logBuf{}}
	for _, o := range opts {
		o(s)
	}
	if err := s.migrate(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Close writes any buffered log lines and closes the database.
func (s *Store) Close() error {
	ctx := context.Background()
	s.mu.Lock()
	ids := make([]string, 0, len(s.bufs))
	for id := range s.bufs {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	var errs []error
	for _, id := range ids {
		if err := s.flush(ctx, id); err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, s.db.Close())
	return errors.Join(errs...)
}

const schemaVersion = 1

func (s *Store) migrate(ctx context.Context) error {
	var v int
	if err := s.db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&v); err != nil {
		return fmt.Errorf("store: reading schema version: %w", err)
	}
	switch {
	case v > schemaVersion:
		return fmt.Errorf("store: database has schema version %d, this foray understands up to %d; upgrade foray", v, schemaVersion)
	case v == schemaVersion:
		return nil
	}
	// Version 0 is a new, empty database.
	stmts := []string{
		`CREATE TABLE scripts (
			sha256  TEXT PRIMARY KEY,
			name    TEXT NOT NULL,
			source  BLOB NOT NULL
		)`,
		`CREATE TABLE runs (
			run_id      TEXT PRIMARY KEY,
			launch_id   TEXT NOT NULL,
			target      TEXT NOT NULL,
			context     TEXT NOT NULL,
			namespace   TEXT NOT NULL,
			script_sha  TEXT NOT NULL REFERENCES scripts(sha256),
			script_name TEXT NOT NULL,
			runtime     TEXT NOT NULL,
			image       TEXT NOT NULL,
			deployer    TEXT NOT NULL,
			created_at  INTEGER NOT NULL,
			finished_at INTEGER,
			phase       TEXT NOT NULL DEFAULT '',
			exit_code   INTEGER,
			result      TEXT NOT NULL DEFAULT '',
			reason      TEXT NOT NULL DEFAULT '',
			log_bytes   INTEGER NOT NULL DEFAULT 0,
			truncated   INTEGER NOT NULL DEFAULT 0
		)`,
		`CREATE INDEX runs_created ON runs(created_at)`,
		`CREATE INDEX runs_launch ON runs(launch_id)`,
		`CREATE TABLE logs (
			run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
			seq    INTEGER NOT NULL,
			ts     INTEGER NOT NULL,
			stream TEXT NOT NULL,
			line   TEXT NOT NULL,
			PRIMARY KEY (run_id, seq)
		) WITHOUT ROWID`,
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: migrating: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, q := range stmts {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("store: migrating: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d`, schemaVersion)); err != nil {
		return fmt.Errorf("store: migrating: %w", err)
	}
	return tx.Commit()
}

func ts(t time.Time) int64 { return t.UnixNano() }

func fromTS(n int64) time.Time { return time.Unix(0, n).UTC() }

// RecordLaunch implements core.Recorder.
func (s *Store) RecordLaunch(ctx context.Context, p *plan.Plan, source []byte) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx,
		`INSERT OR IGNORE INTO scripts(sha256, name, source) VALUES (?, ?, ?)`,
		p.Script.SHA256, p.Script.Name, source); err != nil {
		return fmt.Errorf("store: recording script: %w", err)
	}
	now := ts(s.now())
	for _, r := range p.Runs {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO runs(run_id, launch_id, target, context, namespace, script_sha, script_name,
				runtime, image, deployer, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
			r.RunID, p.LaunchID, r.Target, r.Context, r.Namespace, p.Script.SHA256, p.Script.Name,
			r.Runtime, r.Image, p.Deployer, now); err != nil {
			return fmt.Errorf("store: recording run %s: %w", r.RunID, err)
		}
	}
	return tx.Commit()
}

// RecordEvent implements core.Recorder. Only log lines and a run's outcome are
// kept; progress and bookkeeping events are not history.
func (s *Store) RecordEvent(ctx context.Context, ev core.Event) error {
	switch ev.Kind {
	case core.RunLog:
		if ev.Log == nil {
			return nil
		}
		return s.addLog(ctx, ev)
	case core.RunFinished:
		if ev.Finished == nil {
			return nil
		}
		return s.finish(ctx, ev)
	}
	return nil
}

func (s *Store) addLog(ctx context.Context, ev core.Event) error {
	s.mu.Lock()
	b := s.bufs[ev.RunID]
	if b == nil {
		b = &logBuf{last: s.now()}
		s.bufs[ev.RunID] = b
	}
	size := int64(len(ev.Log.Line)) + 1
	switch {
	case b.stored+size > s.logCap:
		b.truncated = true
	default:
		b.stored += size
		b.lines = append(b.lines, logLine{ev.Seq, ev.Time, ev.Log.Stream, ev.Log.Line})
	}
	due := len(b.lines) >= flushLines || s.now().Sub(b.last) >= flushInterval
	s.mu.Unlock()
	if due {
		return s.flush(ctx, ev.RunID)
	}
	return nil
}

// flush writes a run's buffered lines. The lines leave the buffer before the
// write, so a failed write drops them instead of retrying forever.
func (s *Store) flush(ctx context.Context, runID string) error {
	s.mu.Lock()
	b := s.bufs[runID]
	if b == nil {
		s.mu.Unlock()
		return nil
	}
	lines := b.lines
	b.lines = nil
	b.last = s.now()
	stored, truncated := b.stored, b.truncated
	s.mu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, l := range lines {
		if _, err := tx.ExecContext(ctx,
			`INSERT OR REPLACE INTO logs(run_id, seq, ts, stream, line) VALUES (?,?,?,?,?)`,
			runID, l.seq, ts(l.ts), l.stream, l.line); err != nil {
			return fmt.Errorf("store: writing log of %s: %w", runID, err)
		}
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE runs SET log_bytes = ?, truncated = ? WHERE run_id = ?`,
		stored, truncated, runID); err != nil {
		return fmt.Errorf("store: %w", err)
	}
	return tx.Commit()
}

func (s *Store) finish(ctx context.Context, ev core.Event) error {
	flushErr := s.flush(ctx, ev.RunID)
	s.mu.Lock()
	delete(s.bufs, ev.RunID)
	s.mu.Unlock()
	f := ev.Finished
	var code any
	if f.ExitCode != nil {
		code = *f.ExitCode
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE runs SET finished_at = ?, phase = ?, exit_code = ?, result = ?, reason = ? WHERE run_id = ?`,
		ts(ev.Time), string(f.Phase), code, f.Result, f.Reason, ev.RunID)
	if err != nil {
		err = fmt.Errorf("store: recording outcome of %s: %w", ev.RunID, err)
	}
	return errors.Join(flushErr, err)
}

const runColumns = `run_id, launch_id, target, context, namespace, script_name, script_sha, runtime, image,
	deployer, created_at, finished_at, phase, exit_code, result, reason, log_bytes, truncated`

type scanner interface{ Scan(dest ...any) error }

func scanRun(sc scanner) (core.HistoryRun, error) {
	var (
		r        core.HistoryRun
		created  int64
		finished sql.NullInt64
		phase    string
		code     sql.NullInt32
		trunc    bool
	)
	if err := sc.Scan(&r.RunID, &r.LaunchID, &r.Target, &r.Context, &r.Namespace, &r.Script, &r.SHA256,
		&r.Runtime, &r.Image, &r.Deployer, &created, &finished, &phase, &code, &r.Result, &r.Reason,
		&r.LogBytes, &trunc); err != nil {
		return core.HistoryRun{}, err
	}
	r.CreatedAt = fromTS(created)
	if finished.Valid {
		r.FinishedAt = fromTS(finished.Int64)
	}
	r.Phase = core.Phase(phase)
	if code.Valid {
		c := code.Int32
		r.ExitCode = &c
	}
	r.Truncated = trunc
	return r, nil
}

// Runs implements core.History.
func (s *Store) Runs(ctx context.Context, f core.HistoryFilter) ([]core.HistoryRun, error) {
	// Write this process's buffered log lines so the byte counts are current.
	if err := s.flushAll(ctx); err != nil {
		return nil, err
	}
	var where []string
	var args []any
	add := func(cond string, v any) {
		where = append(where, cond)
		args = append(args, v)
	}
	if f.Target != "" {
		add("target = ?", f.Target)
	}
	if f.Script != "" {
		add("script_name = ?", f.Script)
	}
	if f.LaunchID != "" {
		add("launch_id = ?", f.LaunchID)
	}
	if f.Phase != "" {
		add("phase = ?", string(f.Phase))
	}
	q := `SELECT ` + runColumns + ` FROM runs`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, ` AND `)
	}
	limit := f.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	q += ` ORDER BY created_at DESC, run_id LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []core.HistoryRun
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("store: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	return out, nil
}

func (s *Store) flushAll(ctx context.Context) error {
	s.mu.Lock()
	ids := make([]string, 0, len(s.bufs))
	for id := range s.bufs {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	var errs []error
	for _, id := range ids {
		errs = append(errs, s.flush(ctx, id))
	}
	return errors.Join(errs...)
}

// Run implements core.History.
func (s *Store) Run(ctx context.Context, runID string) (core.HistoryRun, error) {
	if err := s.flush(ctx, runID); err != nil {
		return core.HistoryRun{}, err
	}
	r, err := scanRun(s.db.QueryRowContext(ctx, `SELECT `+runColumns+` FROM runs WHERE run_id = ?`, runID))
	if errors.Is(err, sql.ErrNoRows) {
		return core.HistoryRun{}, fmt.Errorf("run %q is not in the local history: %w", runID, core.ErrRunNotFound)
	}
	if err != nil {
		return core.HistoryRun{}, fmt.Errorf("store: %w", err)
	}
	return r, nil
}

// Logs implements core.History. The log is read into memory; it is bounded by
// the per-run cap.
func (s *Store) Logs(ctx context.Context, runID string) (io.ReadCloser, error) {
	if _, err := s.Run(ctx, runID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT line FROM logs WHERE run_id = ? ORDER BY seq`, runID)
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var buf bytes.Buffer
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			return nil, fmt.Errorf("store: %w", err)
		}
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	return io.NopCloser(&buf), nil
}

// Script implements core.History.
func (s *Store) Script(ctx context.Context, runID string) ([]byte, error) {
	var src []byte
	err := s.db.QueryRowContext(ctx,
		`SELECT s.source FROM runs r JOIN scripts s ON s.sha256 = r.script_sha WHERE r.run_id = ?`, runID).Scan(&src)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("run %q is not in the local history: %w", runID, core.ErrRunNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	return src, nil
}

// Prune deletes runs recorded before cutoff, with their logs, and scripts no
// remaining run uses. It returns the number of runs deleted.
func (s *Store) Prune(ctx context.Context, cutoff time.Time) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, `DELETE FROM runs WHERE created_at < ?`, ts(cutoff))
	if err != nil {
		return 0, fmt.Errorf("store: pruning: %w", err)
	}
	n, _ := res.RowsAffected()
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM scripts WHERE sha256 NOT IN (SELECT script_sha FROM runs)`); err != nil {
		return 0, fmt.Errorf("store: pruning: %w", err)
	}
	return n, tx.Commit()
}
