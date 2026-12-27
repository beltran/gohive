package gohive

import (
	"net/url"
	"strings"
	"testing"
)

func TestParseDSN_Valid(t *testing.T) {
	tests := []struct {
		name   string
		dsn    string
		expect DSN
	}{
		{
			name: "basic with db",
			dsn:  "hive://host:10000/db?auth=NONE&transport=binary",
			expect: DSN{
				Host:          "host",
				Port:          10000,
				Database:      "db",
				Auth:          "NONE",
				TransportMode: "binary",
				Service:       "hive",
			},
		},
		{
			name: "with username and password",
			dsn:  "hive://user:pass@host:10000/db?auth=PLAIN",
			expect: DSN{
				Username:      "user",
				Password:      "pass",
				Host:          "host",
				Port:          10000,
				Database:      "db",
				Auth:          "PLAIN",
				TransportMode: "binary",
				Service:       "hive",
			},
		},
		{
			name: "with ssl and skipverify",
			dsn:  "hive://host:10000/db?auth=NONE&sslcert=cert.pem&sslkey=key.pem&sslinsecureskipverify=true",
			expect: DSN{
				Host:            "host",
				Port:            10000,
				Database:        "db",
				Auth:            "NONE",
				SSLCertFile:     "cert.pem",
				SSLKeyFile:      "key.pem",
				SSLInsecureSkip: true,
				TransportMode:   "binary",
				Service:         "hive",
			},
		},
		{
			name: "with service and transport",
			dsn:  "hive://host:10000/db?auth=NONE&service=impala&transport=http",
			expect: DSN{
				Host:          "host",
				Port:          10000,
				Database:      "db",
				Auth:          "NONE",
				Service:       "impala",
				TransportMode: "http",
			},
		},
		{
			name: "missing port (should default to 10000)",
			dsn:  "hive://host/db?auth=NONE",
			expect: DSN{
				Host:          "host",
				Port:          10000,
				Database:      "db",
				Auth:          "NONE",
				TransportMode: "binary",
				Service:       "hive",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dsn, err := ParseDSN(tc.dsn)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if dsn.Host != tc.expect.Host || dsn.Port != tc.expect.Port || dsn.Database != tc.expect.Database || dsn.Auth != tc.expect.Auth || dsn.Username != tc.expect.Username || dsn.Password != tc.expect.Password || dsn.SSLCertFile != tc.expect.SSLCertFile || dsn.SSLKeyFile != tc.expect.SSLKeyFile || dsn.SSLInsecureSkip != tc.expect.SSLInsecureSkip || dsn.TransportMode != tc.expect.TransportMode || dsn.Service != tc.expect.Service {
				t.Errorf("got %+v, want %+v", dsn, tc.expect)
			}
		})
	}
}

// The errors are usually logged
func TestParseDSN_ErrorsDoNotHaveThePassword(t *testing.T) {
	for _, password := range []string{"S3cret%Word", "S3cret#Word", "S3cret?Word", "S3cret/Word", "S3cret%Word/%", "S3cret@%Word", "S3cret:%Word", "S3cret Word", "S3cret\nWord", "S3cret[Word"} {
		_, err := ParseDSN("hive://myUser:" + password + "@host:10000/db?auth=NONE")
		if err == nil || strings.Contains(err.Error(), "S3cret") || strings.Contains(err.Error(), "Word") {
			t.Errorf("password %q: the error is %v", password, err)
			continue
		}
		if !strings.Contains(err.Error(), "url.UserPassword") {
			t.Errorf("password %q: the error should say how to fix it: %v", password, err)
		}

		dsn, err := ParseDSN("hive://" + url.UserPassword("myUser", password).String() + "@host:10000/db?auth=NONE")
		if err != nil || dsn.Password != password {
			t.Errorf("password %q: got %+v, error: %v", password, dsn, err)
		}
	}

	// The password is right, the problem is another one
	_, err := ParseDSN("hive://myUser:S3cretWord@host:abc/db")
	if err == nil || strings.Contains(err.Error(), "S3cretWord") || !strings.Contains(err.Error(), `invalid port ":abc"`) {
		t.Errorf("the error should be about the port: %v", err)
	}
	for _, address := range []string{"host", "myUser@host"} {
		_, err = ParseDSN("hive://" + address + ":abc/db")
		if err == nil || err.Error() != `invalid DSN format: parse "hive://`+address+`:abc/db": invalid port ":abc" after host` {
			t.Errorf("without a password the error should be the one of url.Parse: %v", err)
		}
	}
}

func TestParseDSN_Sizes(t *testing.T) {
	dsn, err := ParseDSN("hive://host:10000/db?fetchSize=5000&maxSize=4294967295&hive.exec.parallel=true")
	if err != nil {
		t.Fatal(err)
	}
	if dsn.FetchSize != 5000 || dsn.MaxSize != 4294967295 {
		t.Errorf("got fetchSize %d and maxSize %d", dsn.FetchSize, dsn.MaxSize)
	}
	if len(dsn.HiveConfiguration) != 1 {
		t.Errorf("only the Hive properties should be sent to the server: %v", dsn.HiveConfiguration)
	}
	for _, params := range []string{"fetchSize=0", "fetchSize=-1", "fetchSize=many", "maxSize=0", "maxSize=-1", "maxSize=16MB", "maxSize=4294967296"} {
		if _, err := ParseDSN("hive://host:10000/db?" + params); err == nil {
			t.Errorf("expected an error with %s", params)
		}
	}
}

func TestParseDSN_Invalid(t *testing.T) {
	tests := []struct {
		name string
		dsn  string
	}{
		{"missing scheme", "host:10000/db?auth=NONE"},
		{"missing db", "hive://host:10000?auth=NONE"},
		{"invalid port", "hive://host:abc/db?auth=NONE"},
		{"port too big", "hive://host:10000000000000000000/db?auth=NONE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseDSN(tc.dsn)
			if err == nil {
				t.Errorf("expected error for DSN: %s", tc.dsn)
			}
		})
	}
}
