// Package couchbase defines and registers usql's Couchbase driver.
//
// The database/sql adapter in this package uses the official Couchbase Go SDK.
package couchbase

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/couchbase/gocb/v2"
	"github.com/xo/dburl"
	"github.com/xo/usql/drivers"
)

const sqlDriverName = "usql-couchbase"

func init() {
	sql.Register(sqlDriverName, &sdkDriver{})
	drivers.Register("n1ql", drivers.Driver{
		AllowMultilineComments: true,
		Open: func(context.Context, *dburl.URL, func() io.Writer, func() io.Writer) (func(string, string) (*sql.DB, error), error) {
			return func(string, dsn string) (*sql.DB, error) {
				db, err := sql.Open(sqlDriverName, dsn)
				if err != nil {
					return nil, err
				}
				// A gocb.Cluster is already concurrency safe and relatively expensive.
				// Keep database/sql from creating multiple SDK clusters for one usql session.
				db.SetMaxOpenConns(1)
				db.SetMaxIdleConns(1)
				return db, nil
			}, nil
		},
		Version: func(ctx context.Context, db drivers.DB) (string, error) {
			var v string
			if err := db.QueryRowContext(ctx, `SELECT RAW ds_version()`).Scan(&v); err != nil {
				return "Couchbase <unknown>", nil
			}
			return "Couchbase " + v, nil
		},
		IsPasswordErr: isAuthenticationError,
		Err: func(err error) (string, string) {
			return "", strings.TrimPrefix(err.Error(), "N1QL: ")
		},
	})
}

type sdkDriver struct{}

func (*sdkDriver) Open(dsn string) (driver.Conn, error) {
	cfg, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	cluster, err := gocb.Connect(cfg.connStr, gocb.ClusterOptions{
		Username: cfg.username,
		Password: cfg.password,
		SecurityConfig: gocb.SecurityConfig{
			AllowedSaslMechanisms: cfg.saslMechanisms,
			TLSSkipVerify:         cfg.tlsSkipVerify,
		},
		TimeoutsConfig: gocb.TimeoutsConfig{
			ConnectTimeout:    cfg.connectTimeout,
			QueryTimeout:      cfg.queryTimeout,
			ManagementTimeout: cfg.connectTimeout,
		},
	})
	if err != nil {
		return nil, err
	}
	if err := cluster.WaitUntilReady(cfg.connectTimeout, &gocb.WaitUntilReadyOptions{
		ServiceTypes: []gocb.ServiceType{gocb.ServiceTypeQuery},
	}); err != nil {
		_ = cluster.Close(nil)
		return nil, err
	}
	return &sdkConn{
		cluster:        cluster,
		connectTimeout: cfg.connectTimeout,
		queryTimeout:   cfg.queryTimeout,
	}, nil
}

type dsnConfig struct {
	connStr        string
	username       string
	password       string
	saslMechanisms []gocb.SaslMechanism
	tlsSkipVerify  bool
	connectTimeout time.Duration
	queryTimeout   time.Duration
}

func parseDSN(dsn string) (dsnConfig, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsnConfig{}, fmt.Errorf("invalid Couchbase DSN: %w", err)
	}
	if u.Hostname() == "" {
		return dsnConfig{}, errors.New("Couchbase hostname is required")
	}
	var username, password string
	if u.User != nil {
		username = u.User.Username()
		password, _ = u.User.Password()
	}

	q := u.Query()
	secure := u.Scheme == "https" || boolOption(q, "tls", false) || boolOption(q, "secure", false)
	scheme := "couchbase"
	if secure {
		scheme = "couchbases"
	}
	host := u.Hostname()
	if p := u.Port(); p != "" && p != "8091" && p != "18091" {
		host = net.JoinHostPort(host, p)
	}

	sdkQuery := url.Values{}
	for key, values := range q {
		switch strings.ToLower(key) {
		case "allowed_sasl_mechanisms", "ldap", "tls", "secure", "tls_skip_verify", "connect_timeout", "query_timeout":
			continue
		}
		for _, value := range values {
			sdkQuery.Add(key, value)
		}
	}
	connStr := scheme + "://" + host
	if encoded := sdkQuery.Encode(); encoded != "" {
		connStr += "?" + encoded
	}

	connectTimeout, err := durationOption(q, "connect_timeout", 15*time.Second)
	if err != nil {
		return dsnConfig{}, err
	}
	queryTimeout, err := durationOption(q, "query_timeout", 10*time.Minute)
	if err != nil {
		return dsnConfig{}, err
	}

	var saslMechanisms []gocb.SaslMechanism
	if boolOption(q, "ldap", false) || strings.EqualFold(q.Get("allowed_sasl_mechanisms"), "PLAIN") {
		saslMechanisms = []gocb.SaslMechanism{gocb.PlainSaslMechanism}
	}
	return dsnConfig{
		connStr:        connStr,
		username:       username,
		password:       password,
		saslMechanisms: saslMechanisms,
		tlsSkipVerify:  boolOption(q, "tls_skip_verify", false),
		connectTimeout: connectTimeout,
		queryTimeout:   queryTimeout,
	}, nil
}

func boolOption(q url.Values, key string, fallback bool) bool {
	s := q.Get(key)
	if s == "" {
		return fallback
	}
	v, err := strconv.ParseBool(s)
	return err == nil && v
}

func durationOption(q url.Values, key string, fallback time.Duration) (time.Duration, error) {
	s := q.Get(key)
	if s == "" {
		return fallback, nil
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", key, s, err)
	}
	return v, nil
}

type sdkConn struct {
	cluster        *gocb.Cluster
	connectTimeout time.Duration
	queryTimeout   time.Duration
}

func (c *sdkConn) Prepare(query string) (driver.Stmt, error) {
	return &sdkStmt{conn: c, query: query}, nil
}

func (c *sdkConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return c.Prepare(query)
}

func (c *sdkConn) Close() error {
	return c.cluster.Close(nil)
}

func (*sdkConn) Begin() (driver.Tx, error) {
	return nil, errors.New("Couchbase transactions are not supported by this usql driver")
}

func (c *sdkConn) Ping(ctx context.Context) error {
	return c.cluster.WaitUntilReady(c.connectTimeout, &gocb.WaitUntilReadyOptions{
		Context:      ctx,
		ServiceTypes: []gocb.ServiceType{gocb.ServiceTypeQuery},
	})
}

func (c *sdkConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	opts := queryOptions(ctx, c.queryTimeout, args)
	result, err := c.cluster.Query(query, opts)
	if err != nil {
		return nil, err
	}
	return newSDKRows(result), nil
}

func (c *sdkConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	opts := queryOptions(ctx, c.queryTimeout, args)
	opts.Metrics = true
	result, err := c.cluster.Query(query, opts)
	if err != nil {
		return nil, err
	}
	if err := result.Close(); err != nil {
		return nil, err
	}
	meta, err := result.MetaData()
	if err != nil {
		return nil, err
	}
	return sdkResult(meta.Metrics.MutationCount), nil
}

func queryOptions(ctx context.Context, timeout time.Duration, args []driver.NamedValue) *gocb.QueryOptions {
	opts := &gocb.QueryOptions{Context: ctx, Timeout: timeout, Adhoc: true}
	for _, arg := range args {
		if arg.Name == "" {
			opts.PositionalParameters = append(opts.PositionalParameters, arg.Value)
			continue
		}
		if opts.NamedParameters == nil {
			opts.NamedParameters = make(map[string]interface{})
		}
		opts.NamedParameters[strings.TrimPrefix(arg.Name, "$")] = arg.Value
	}
	return opts
}

type sdkStmt struct {
	conn  *sdkConn
	query string
}

func (*sdkStmt) Close() error  { return nil }
func (*sdkStmt) NumInput() int { return -1 }

func (s *sdkStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamed(args))
}

func (s *sdkStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamed(args))
}

func (s *sdkStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

func (s *sdkStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

func valuesToNamed(args []driver.Value) []driver.NamedValue {
	values := make([]driver.NamedValue, len(args))
	for i, value := range args {
		values[i] = driver.NamedValue{Ordinal: i + 1, Value: value}
	}
	return values
}

type sdkResult int64

func (sdkResult) LastInsertId() (int64, error) {
	return 0, errors.New("Couchbase does not support last insert IDs")
}

func (r sdkResult) RowsAffected() (int64, error) { return int64(r), nil }

type sdkRows struct {
	result  *gocb.QueryResultRaw
	pending []byte
	columns []string
	scalar  bool
}

func newSDKRows(result *gocb.QueryResult) *sdkRows {
	raw := result.Raw()
	first := raw.NextBytes()
	columns, scalar := columnsFromRow(first)
	return &sdkRows{result: raw, pending: first, columns: columns, scalar: scalar}
}

func columnsFromRow(row []byte) ([]string, bool) {
	if len(row) == 0 {
		return []string{"result"}, true
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(row, &object); err != nil || object == nil {
		return []string{"result"}, true
	}
	columns := make([]string, 0, len(object))
	for column := range object {
		columns = append(columns, column)
	}
	if len(columns) == 0 {
		return []string{"result"}, true
	}
	sort.Strings(columns)
	return columns, false
}

func (r *sdkRows) Columns() []string { return r.columns }

func (r *sdkRows) Close() error {
	if r.result == nil {
		return nil
	}
	err := r.result.Close()
	r.result = nil
	return err
}

func (r *sdkRows) Next(dest []driver.Value) error {
	if r.result == nil {
		return io.EOF
	}
	row := r.pending
	if row != nil {
		r.pending = nil
	} else {
		row = r.result.NextBytes()
	}
	if len(row) == 0 {
		if err := r.result.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	if r.scalar {
		value, err := jsonDriverValue(row)
		if err != nil {
			return err
		}
		dest[0] = value
		return nil
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal(row, &object); err != nil {
		return err
	}
	for i, column := range r.columns {
		value, ok := object[column]
		if !ok {
			dest[i] = nil
			continue
		}
		converted, err := jsonDriverValue(value)
		if err != nil {
			return err
		}
		dest[i] = converted
	}
	return nil
}

func jsonDriverValue(raw []byte) (driver.Value, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value interface{}
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	switch value := value.(type) {
	case nil, bool, string:
		return value, nil
	case json.Number:
		if i, err := value.Int64(); err == nil {
			return i, nil
		}
		return value.Float64()
	case map[string]interface{}, []interface{}:
		return []byte(raw), nil
	default:
		return fmt.Sprint(value), nil
	}
}

func isAuthenticationError(err error) bool {
	return errors.Is(err, gocb.ErrAuthenticationFailure) ||
		strings.Contains(strings.ToLower(err.Error()), "authentication")
}

var (
	_ driver.Driver             = (*sdkDriver)(nil)
	_ driver.Conn               = (*sdkConn)(nil)
	_ driver.ConnPrepareContext = (*sdkConn)(nil)
	_ driver.Pinger             = (*sdkConn)(nil)
	_ driver.QueryerContext     = (*sdkConn)(nil)
	_ driver.ExecerContext      = (*sdkConn)(nil)
	_ driver.Stmt               = (*sdkStmt)(nil)
	_ driver.StmtQueryContext   = (*sdkStmt)(nil)
	_ driver.StmtExecContext    = (*sdkStmt)(nil)
	_ driver.Rows               = (*sdkRows)(nil)
)
