package couchbase

import (
	"database/sql/driver"
	"reflect"
	"testing"
	"time"

	"github.com/couchbase/gocb/v2"
)

func TestParseDSNLDAP(t *testing.T) {
	cfg, err := parseDSN("http://meng.zhou:p%40ss@example.com:8091?allowed_sasl_mechanisms=PLAIN&network=external&connect_timeout=20s")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.connStr != "couchbase://example.com?network=external" {
		t.Fatalf("unexpected connection string: %s", cfg.connStr)
	}
	if cfg.username != "meng.zhou" || cfg.password != "p@ss" {
		t.Fatalf("unexpected credentials: user=%q password=%q", cfg.username, cfg.password)
	}
	if !reflect.DeepEqual(cfg.saslMechanisms, []gocb.SaslMechanism{gocb.PlainSaslMechanism}) {
		t.Fatalf("unexpected SASL mechanisms: %#v", cfg.saslMechanisms)
	}
	if cfg.connectTimeout != 20*time.Second {
		t.Fatalf("unexpected connect timeout: %s", cfg.connectTimeout)
	}
}

func TestParseDSNTLS(t *testing.T) {
	cfg, err := parseDSN("https://user:pass@example.com:18091?tls_skip_verify=true&ldap=true")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.connStr != "couchbases://example.com" {
		t.Fatalf("unexpected connection string: %s", cfg.connStr)
	}
	if !cfg.tlsSkipVerify {
		t.Fatal("expected TLS verification to be disabled")
	}
}

func TestColumnsFromRow(t *testing.T) {
	columns, scalar := columnsFromRow([]byte(`{"z":1,"a":"two"}`))
	if scalar {
		t.Fatal("object row detected as scalar")
	}
	if !reflect.DeepEqual(columns, []string{"a", "z"}) {
		t.Fatalf("unexpected columns: %#v", columns)
	}

	columns, scalar = columnsFromRow([]byte(`"value"`))
	if !scalar || !reflect.DeepEqual(columns, []string{"result"}) {
		t.Fatalf("unexpected scalar columns: %#v scalar=%v", columns, scalar)
	}
}

func TestJSONDriverValue(t *testing.T) {
	tests := []struct {
		input string
		want  driver.Value
	}{
		{`null`, nil},
		{`true`, true},
		{`42`, int64(42)},
		{`1.5`, float64(1.5)},
		{`"hello"`, "hello"},
		{`{"nested":true}`, []byte(`{"nested":true}`)},
	}
	for _, test := range tests {
		got, err := jsonDriverValue([]byte(test.input))
		if err != nil {
			t.Fatalf("jsonDriverValue(%s): %v", test.input, err)
		}
		if !reflect.DeepEqual(got, test.want) {
			t.Fatalf("jsonDriverValue(%s) = %#v, want %#v", test.input, got, test.want)
		}
	}
}
