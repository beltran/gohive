# GoHive
[![Build Status](https://api.travis-ci.com/beltran/gohive.svg?branch=master)](https://app.travis-ci.com/beltran/gohive) [![Coverage Status](https://img.shields.io/coverallsCoverage/github/beltran/gohive?branch=master)](https://coveralls.io/github/beltran/gohive?branch=master)


GoHive is a driver for Hive, the [Spark Distributed SQL Engine](https://spark.apache.org/docs/latest/sql-distributed-sql-engine.html), [Kyuubi](https://kyuubi.apache.org), [Flink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql-gateway/hiveserver2/) (only NOSASL with binary transport) and [Impala](https://impala.apache.org) in go that supports connection mechanisms KERBEROS(Gssapi Sasl), NONE(Plain Sasl), LDAP, CUSTOM and NOSASL, both for binary and HTTP transport, with and without SSL, compliant with the `database/sql` interface. The kerberos mechanism will pick a different authentication level depending on `hive.server2.thrift.sasl.qop`.

GoHive also offers support to query the Hive metastore with various authentication mechanisms, including KERBEROS.


## New Features in 2.0
- Full support of the `database/sql` interface

For detailed migration instructions, please see the [Migration Guide](MIGRATION.md).

## Installation
GoHive can be installed with:
```
go get github.com/beltran/gohive/v2
```

To add kerberos support GoHive requires header files to build against the GSSAPI C library. They can be installed with:
- Ubuntu: `sudo apt-get install libkrb5-dev`
- MacOS: `brew install krb5`
- Debian: `yum install -y krb5-devel`

Then:
```
go get -tags kerberos github.com/beltran/gohive/v2
```

## Quickstart

### Connection to Hive

GoHive supports the standard `database/sql` interface:

```go
import (
    "database/sql"
    _ "github.com/beltran/gohive/v2"
)

// Open a connection
// Format: hive://username:password@host:port/database?auth=NONE
// auth is NONE if it's not set
db, err := sql.Open("hive", "hive://username:password@hs2.example.com:10000/default")
if err != nil {
    log.Fatal(err)
}
defer db.Close()

// Execute a query
rows, err := db.Query("SELECT * FROM my_table LIMIT 10")
if err != nil {
    log.Fatal(err)
}
defer rows.Close()

// Process results
for rows.Next() {
    var id int
    var name string
    if err := rows.Scan(&id, &name); err != nil {
        log.Fatal(err)
    }
    fmt.Printf("id: %d, name: %s\n", id, name)
}
```

The special characters of the username and the password have to be percent-encoded. `url.UserPassword` does it:

```go
dsn := "hive://" + url.UserPassword("username", "p#ss%w/rd").String() + "@hs2.example.com:10000/default"
```

## Parameters
The values can go apart from the statement, with a `?` for each one:
``` go
rows, err := db.Query("SELECT name FROM users WHERE country = ? AND id IN (?, ?)", "it's quoted", 5, 7)
```
Use them for the data that comes from a user, instead of `fmt.Sprintf`. Hive's protocol doesn't have parameters, so the driver writes the values in the statement, escaped so that the server can only read them as values.

- They are only for values, not for the names of tables or columns, nor for commands like `SET`.
- The types are `bool`, integers, floats, `string`, `[]byte`, `time.Time`, `nil`, and any `driver.Valuer` that returns one of them.
- `[]byte` is written as a BINARY and `time.Time` as a TIMESTAMP, in the zone of the [next section](#dates-and-timestamps). If the server doesn't convert a value to the type of the column, use `CAST(? AS DECIMAL(10,2))`.
- `PARTITION (day = ?)` only accepts literals, so there a date or a negative number has to be a string, for example `day.Format(time.DateOnly)`.
- A `string` has to be UTF-8 text without NUL characters. For other data use `[]byte`.
- A `?` in a string, a quoted name or a comment isn't a parameter. Statements with something that not all the servers read in the same way, like a comment inside of another, can't have parameters.
- Named parameters, `sql.Named`, aren't supported.
- `db.Prepare` works, but it isn't faster, because Hive doesn't prepare statements.
- The server can write the statement in its logs, with the values.

## Dates and timestamps
The columns with a DATE or a TIMESTAMP are read as text. With `parseTime=true` they are `time.Time`:
``` go
db, err := sql.Open("hive", "hive://hs2.example.com:10000/default?parseTime=true&loc=Europe%2FMadrid")
```
`loc` is their time zone, UTC if it's not set. The `time.Time` parameters are also written in it.
- In Hive they don't have a zone, so it's the one that the data was written in. The type TIMESTAMP WITH LOCAL TIME ZONE does have one, and it's converted to `loc`.
- In Spark a TIMESTAMP is an instant that is shown in the zone of the session, so `loc` has to be the same as `spark.sql.session.timeZone`.

In `Config` (see [Programmatic Connection](#programmatic-connection-hiveconnector)) they are `ParseTime` and `Loc`.

## Supported connections
### Connect with SASL KERBEROS:
``` go
import (
    "database/sql"
    _ "github.com/beltran/gohive/v2"
)

db, err := sql.Open("hive", "hive://hs2.example.com:10000/default?auth=KERBEROS&service=hive")
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```
This implies setting in hive-site.xml:
- `hive.server2.authentication = KERBEROS`
- `hive.server2.authentication.kerberos.principal = hive/_HOST@EXAMPLE.COM`
- `hive.server2.authentication.kerberos.keytab = path/to/keytab.keytab`

### Connect using Plain SASL:
``` go
import (
    "database/sql"
    _ "github.com/beltran/gohive/v2"
)

db, err := sql.Open("hive", "hive://myUsername:myPassword@hs2.example.com:10000/default?auth=NONE")
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```
This implies setting in hive-site.xml:

- `hive.server2.authentication = NONE`

### Connect using NOSASL:
``` go
import (
    "database/sql"
    _ "github.com/beltran/gohive/v2"
)

db, err := sql.Open("hive", "hive://@hs2.example.com:10000/default?auth=NOSASL")
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```
This implies setting in hive-site.xml:

- `hive.server2.authentication = NOSASL`

### Connect using HTTP transport mode
Binary transport mode is supported for auth mechanisms PLAIN, KERBEROS and NOSASL. HTTP transport mode is supported for PLAIN and KERBEROS:
``` go
import (
    "database/sql"
    _ "github.com/beltran/gohive/v2"
)

db, err := sql.Open("hive", "hive://myUsername:myPassword@hs2.example.com:10001/default?auth=NONE&transport=http&httpPath=cliservice")
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```
This implies setting in hive-site.xml:

- `hive.server2.authentication = KERBEROS`, or `NONE`
- `hive.server2.transport.mode = http`
- `hive.server2.thrift.http.port = 10001`

### Connect using TLS
``` go
import (
    "database/sql"
    _ "github.com/beltran/gohive/v2"
)

db, err := sql.Open("hive", "hive://myUsername:myPassword@hs2.example.com:10000/default?ssl=true&sslca=/path/to/ca-cert.crt")
if err != nil {
    log.Fatal(err)
}
defer db.Close()
```
- `ssl=true` is enough if the system knows the CA that signed the certificate of the server. If not, `sslca` is the file with the CA.
- `sslcert` and `sslkey` are the files with the certificate and the key of the client, if the server asks for them.
- `sslinsecureskipverify=true` doesn't check the certificate of the server, so the connection isn't safe. It's only for testing.

Any of them turns on TLS, also without `ssl=true`.

### Connect through ZooKeeper
When several servers are registered in ZooKeeper (`hive.server2.support.dynamic.service.discovery = true`), the DSN has the addresses of ZooKeeper instead:
``` go
db, err := sql.Open("hive", "hive://myUsername:myPassword@zk1.example.com:2181,zk2.example.com:2181/default?serviceDiscoveryMode=zooKeeper&zooKeeperNamespace=hiveserver2")
```
- Each connection goes to one of the servers, chosen at random. If it can't be reached in 5 seconds, or in `connectTimeout`, the driver tries the others.
- The servers publish `auth` (only if it's KERBEROS or NOSASL), `transport`, `httpPath`, `service` and if they use TLS. The options in the DSN have priority, and the servers that don't have its `transport` are ignored.
- `zooKeeperNamespace` is `hive.server2.zookeeper.namespace`, `hiveserver2` by default.
- Kyuubi registers in `kyuubi`, but only its binary port. It publishes the options only with `kyuubi.ha.zookeeper.publish.configs=true`.
- The port of ZooKeeper is 2181 if the address doesn't have it.
- `serviceDiscoveryMode=zooKeeperHA` and a ZooKeeper that needs TLS aren't supported.

In `Config` (see [Programmatic Connection](#programmatic-connection-hiveconnector)) they are `ZooKeeper`, with a list of addresses, and `ZooKeeperNamespace`.

## Settings, query ID and logs of a statement
They go in the context of the statement:
``` go
ctx = gohive.WithSettings(ctx, map[string]string{"hive.exec.parallel": "true"})
ctx = gohive.WithQueryID(ctx, func(id string) { log.Println("running", id) })
ctx = gohive.WithLogs(ctx, func(line string) { log.Println(line) })
rows, err := db.QueryContext(ctx, "SELECT count(*) FROM my_table")
```
- `WithSettings` only changes that statement. In Impala they are the query options. Spark and Kyuubi ignore them without an error, so there use `SET` in a `sql.Conn`.
- `WithQueryID` gives the ID that finds the statement in the logs of the server, before it finishes. In Spark it's the same for all the statements of a connection, and Flink doesn't have it.
- `WithLogs` gives each line that the server logs while the statement runs, also if it fails. Hive and Kyuubi have them. They can take some seconds to arrive.
- The statement waits for the functions, so they shouldn't take long, and they can't use the same `sql.Conn`.

The settings for all the statements go in the DSN, like `?hive.exec.parallel=true`. Don't write `SET a=1; SELECT ...` in one string: Hive takes everything after the `=` as the value, so the query doesn't run and there's no error.

## Reading big results
The driver gets the rows in groups of 1000. When the network is slow, reading a big result is faster with bigger groups:
``` go
db, err := sql.Open("hive", "hive://myUsername:myPassword@hs2.example.com:10000/default?fetchSize=10000&maxSize=100000000")
```
- `fetchSize` is the number of rows in each group. Hive doesn't send more than `hive.server2.thrift.resultset.max.fetch.size`, which is 10000 by default.
- `maxSize` is the maximum size in bytes of the messages of the server, 16384000 by default. A query fails if a group is bigger, so it may have to be increased with `fetchSize`, or when the rows are big. It's only used in binary mode, and not with `auth=NOSASL`.

In `Config` (see [Programmatic Connection](#programmatic-connection-hiveconnector)) they are `FetchSize` and `MaxSize`.

## Timeouts
The context of each call limits how long it can take as a whole. To notice a server that has stopped replying there are also these limits, which aren't set by default:

| DSN | `Config` | Limit |
|---|---|---|
| `connectTimeout=10s` | `ConnectTimeout` | To open a connection, including TLS |
| `socketTimeout=1m` | `SocketTimeout` | For each reply of the server, in binary mode |
| `httpTimeout=1m` | `HTTPTimeout` | For each request, in HTTP mode |

A statement can take longer than `socketTimeout` or `httpTimeout`, because the driver asks from time to time if it has finished. They can't be too short: Hive can take 5 seconds to say that a statement is still running (`hive.server2.long.polling.timeout`), Impala 10 seconds to say that there aren't rows yet (`FETCH_ROWS_TIMEOUT_MS`), and a server doesn't reply while it compiles a statement.

`pollInterval=1s` (`PollInterval`) is how often the driver asks if a statement has finished, 200 ms by default.

### In the server
When the context of a statement ends, the driver cancels it. If the program dies or loses the network it can't, and the server may go on. With `serverTimeout=true` (`ServerTimeout`) the driver sends the time that the context has left, and the server stops the statement by itself. It works with Hive, Spark and Kyuubi. Impala ignores it, and Flink rejects the statements that have a limit.

## Retries
With `connectRetries=3` (`ConnectRetries`) the driver tries again up to 3 times when it can't connect because of the network, for example while a server restarts. It waits `connectRetryInterval` (`ConnectRetryInterval`) between them, `1s` by default. With ZooKeeper, each time it reads the servers again, and it also waits for one if there aren't any.

What the server rejects isn't repeated, because a wrong password could lock the account. A login that takes longer than `socketTimeout` or `httpTimeout` isn't either, because the server could open a session each time. And neither are the statements, because an `INSERT` could run twice.

## Proxies and tunnels
`DialContext` in `Config` opens the connections, for example through SSH:
``` go
db := gohive.OpenDB(gohive.Config{
    Host:        "hs2.example.com",
    Port:        10000,
    DialContext: sshClient.DialContext,
})
```
With ZooKeeper it also opens the connections to it.

## What Hive doesn't have
- `RowsAffected` only works with Hive 4. The other servers don't say how many rows a statement has changed, so it returns an error.
- `Begin` and `LastInsertId` always return an error. Each statement is committed by itself, and Hive doesn't generate IDs.

## Errors
When the server replies with an error, it can be read as a `HiveError`:
``` go
var hiveErr gohive.HiveError
if errors.As(err, &hiveErr) && hiveErr.SQLState == "42S02" {
    // The table doesn't exist
}
```
`Message`, `ErrorCode` and `SQLState` are what the server sent, so they depend on it. For a table that doesn't exist Hive sends the code 10001 and the SQLSTATE `42S02`, and Spark only the SQLSTATE `42P01`. With Impala, Kyuubi and Flink only the text says it.

## Programmatic Connection (HiveConnector)

Instead of building a DSN string, you can use `HiveConnector` with a structured `Config`. This is useful when integrating with GORM or when connection parameters come from application config.

### Basic usage
``` go
import gohive "github.com/beltran/gohive/v2"

db := gohive.OpenDB(gohive.Config{
    Host:     "hs2.example.com",
    Port:     10000,
    Auth:     "NONE",
    Username: "hive",
    Password: "hive",
    Database: "default",
})
defer db.Close()
```

### With CA certificate (server verification)
``` go
import gohive "github.com/beltran/gohive/v2"

db := gohive.OpenDB(gohive.Config{
    Host:      "hs2.example.com",
    Port:      10000,
    Auth:      "NONE",
    Username:  "hive",
    Password:  "hive",
    Database:  "default",
    SSLCAFile: "/path/to/ca-cert.crt",
})
defer db.Close()
```

### With client certificate and key (mutual TLS)
``` go
import gohive "github.com/beltran/gohive/v2"

db := gohive.OpenDB(gohive.Config{
    Host:            "hs2.example.com",
    Port:            10000,
    Auth:            "NONE",
    Username:        "hive",
    Password:        "hive",
    Database:        "default",
    SSLCertFile:     "/path/to/client-cert.pem",
    SSLKeyFile:      "/path/to/client-key.pem",
    SSLInsecureSkip: false,
})
defer db.Close()
```

### With custom TLS config
For full control over TLS settings, provide your own `*tls.Config`:
``` go
import (
    "crypto/tls"
    "crypto/x509"
    "os"

    gohive "github.com/beltran/gohive/v2"
)

caPEM, _ := os.ReadFile("/path/to/ca-cert.crt")
caPool := x509.NewCertPool()
caPool.AppendCertsFromPEM(caPEM)

clientCert, _ := tls.LoadX509KeyPair("/path/to/client-cert.pem", "/path/to/client-key.pem")

db := gohive.OpenDB(gohive.Config{
    Host:     "hs2.example.com",
    Port:     10000,
    Auth:     "NONE",
    Username: "hive",
    Password: "hive",
    Database: "default",
    TLSConfig: &tls.Config{
        RootCAs:            caPool,
        Certificates:       []tls.Certificate{clientCert},
        InsecureSkipVerify: false,
        MinVersion:         tls.VersionTLS12,
    },
})
defer db.Close()
```

> **Note:** When `TLSConfig` is provided directly, `SSL`, `SSLCertFile`, `SSLKeyFile`, `SSLCAFile`, and `SSLInsecureSkip` are ignored.

## Connection to the Hive Metastore

The thrift client is directly exposed, so the API exposed by the Hive metastore can be called directly.

```go
    configuration := gohive.NewMetastoreConnectConfiguration()
    connection, err := gohive.ConnectToMetastore("hm.example.com", 9083, "KERBEROS", configuration)
    if err != nil {
        log.Fatal(err)
    }
    database := hive_metastore.Database{
        Name:        "my_new_database",
        LocationUri: "/"}
    err = connection.Client.CreateDatabase(context.Background(), &database)
    if err != nil {
        log.Fatal(err)
    }
    databases, err := connection.Client.GetAllDatabases(context.Background())
    if err != nil {
        log.Fatal(err)
    }
    log.Println("databases ", databases)
    connection.Close()
```

If the context of a request ends, the metastore has 10 more seconds to reply. After that the request returns the error of the context and the connection is closed, so another one has to be opened. `ConnectToMetastoreContext` is like `ConnectToMetastore` with a context for connecting.

## Running tests
Tests can be run with:
```
bash scripts/integration.sh
```
This starts Hive, the Hive metastore and Kerberos in Docker, with the image defined in [scripts/hive](../scripts/hive). The first time the image is downloaded, or built if it can't be downloaded. `kinit`, `klist` and `kdestroy` have to be installed locally. `hs2.example.com`, `hm.example.com` and `kerberos.example.com` have to be an alias for 127.0.0.1 in `/etc/hosts`. The krb5 configuration file should be created with `bash scripts/create_krbconf.sh`.

To run some tests many times, leave Hive running (from the root of the repository):
```
bash scripts/hive.sh start binary-none
cd v2
TRANSPORT=binary AUTH=NONE SSL=0 METASTORE_SKIP=1 go test -tags integration -v -run TestSQLQuery .
cd ..
bash scripts/hive.sh stop
```
The other modes are `binary-kerberos` and `http-kerberos`.

The tests of `real_server_test.go` have to pass with every server. To run them with `hive`, `spark`, `kyuubi`, `flink` or `impala` (from the root of the repository):
```
bash scripts/servers.sh spark
```
This only needs Docker and Go. The images of Kyuubi and Impala are only for amd64.
