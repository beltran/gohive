# GoHive
[![Build Status](https://api.travis-ci.com/beltran/gohive.svg?branch=master)](https://app.travis-ci.com/beltran/gohive) [![Coverage Status](https://img.shields.io/coverallsCoverage/github/beltran/gohive?branch=master)](https://coveralls.io/github/beltran/gohive?branch=master)


GoHive is a driver for Hive, the [Spark Distributed SQL Engine](https://spark.apache.org/docs/latest/sql-distributed-sql-engine.html), [Kyuubi](https://kyuubi.apache.org), [Flink 1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql-gateway/hiveserver2/) (only NOSASL with binary transport) and [Impala](https://impala.apache.org) in go that supports connection mechanisms KERBEROS(Gssapi Sasl), NONE(Plain Sasl), LDAP, CUSTOM and NOSASL, both for binary and HTTP transport, with and without SSL. The kerberos mechanism will pick a different authentication level depending on `hive.server2.thrift.sasl.qop`.

GoHive also offers support to query the Hive metastore with various authentication mechanisms, including KERBEROS.

## Version 2.0

Version 2.0 provides full support for the standard Go `database/sql` interface.

```
go get -tags kerberos github.com/beltran/gohive/v2
```

> **Note:** For the most up-to-date documentation of version 2.0, please see the [README in the v2 folder](https://github.com/beltran/gohive/tree/master/v2).

## Installation
GoHive can be installed with:
```
go get github.com/beltran/gohive
```

To add kerberos support GoHive requires header files to build against the GSSAPI C library. They can be installed with:
- Ubuntu: `sudo apt-get install libkrb5-dev`
- MacOS: they are included in the Xcode command line tools, `xcode-select --install`
- Debian: `yum install -y krb5-devel`

Then:
```
go get -tags kerberos github.com/beltran/gohive
```

## Quickstart

### Connection to Hive (Version 1.x)

```go
    connection, errConn := gohive.Connect("hs2.example.com", 10000, "KERBEROS", configuration)
    if errConn != nil {
        log.Fatal(errConn)
    }
    cursor := connection.Cursor()

    cursor.Exec(ctx, "INSERT INTO myTable VALUES(1, '1'), (2, '2'), (3, '3'), (4, '4')")
    if cursor.Err != nil {
        log.Fatal(cursor.Err)
    }

    cursor.Exec(ctx, "SELECT * FROM myTable")
    if cursor.Err != nil {
        log.Fatal(cursor.Err)
    }

    var i int32
    var s string
    for cursor.HasMore(ctx) {
        cursor.FetchOne(ctx, &i, &s)
        if cursor.Err != nil {
            log.Fatal(cursor.Err)
        }
        log.Println(i, s)
    }

    cursor.Close()
    connection.Close()
```

`cursor.HasMore` may query Hive for more rows if not all of them have been received. Once the row is
read is discarded from memory so as long as the fetch size is not too big there's no limit to how much
data can be queried. It also returns `true` if fetching the rows fails, so `cursor.Err` has to be checked inside the loop.

A connection can be used by several goroutines, as long as each one has its own cursor. They send one request at a time.

### Connection to the Hive Metastore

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

## Supported connections
### Connect with Sasl kerberos:
``` go
configuration := NewConnectConfiguration()
configuration.Service = "hive"
// Previously kinit should have done: kinit -kt ./secret.keytab hive/hs2.example.com@EXAMPLE.COM
connection, errConn := Connect("hs2.example.com", 10000, "KERBEROS", configuration)
```
This implies setting in hive-site.xml:
- `hive.server2.authentication = KERBEROS`
- `hive.server2.authentication.kerberos.principal = hive/_HOST@EXAMPLE.COM`
- `hive.server2.authentication.kerberos.keytab = path/to/keytab.keytab`

### Connnect using Plain Sasl:
``` go
configuration := NewConnectConfiguration()
// If it's not set it will be picked up from the logged user
configuration.Username = "myUsername"
// This may not be necessary
configuration.Password = "myPassword"
connection, errConn := Connect("hs2.example.com", 10000, "NONE", configuration)
```
This implies setting in hive-site.xml:

- `hive.server2.authentication = NONE`

### Connnect using No Sasl:
``` go
connection, errConn := Connect("hs2.example.com", 10000, "NOSASL", NewConnectConfiguration())
```
This implies setting in hive-site.xml:

- `hive.server2.authentication = NOSASL`

### Connect using Http transport mode
Binary and http transport modes support the same auth mechanisms:
``` go
configuration := NewConnectConfiguration()
configuration.HTTPPath = "cliservice" // this is the default path in Hive configuration.
configuration.TransportMode = "http"
configuration.Service = "hive"

connection, errConn := Connect("hs2.example.com", 10000, "KERBEROS", configuration)
```
This implies setting in hive-site.xml:

- `hive.server2.authentication = KERBEROS`, or `NONE`
- `hive.server2.transport.mode = http`
- `hive.server2.thrift.http.port = 10001`

## Zookeeper
A connection can be made using zookeeper:

```go
connection, errConn := ConnectZookeeper("zk1.example.com:2181,zk2.example.com:2181", "NONE", configuration)
```
The last two parameters determine how the connection to Hive will be made once the Hive hosts are retrieved from zookeeper.

## NULL values
For example if a `NULL` value is in a row, the following operations would put `0` into `i`:
```
var i int32
cursor.FetchOne(context.Background(), &i)
```
To differentiate between these two values (`NULL` and `0`) the following will set `i` to `nil` or `*i` to `0`:
```
var i *int32 = new(int32)
cursor.FetchOne(context.Background(), &i)
```
which will produce the same result as:
```
var i *int32
cursor.FetchOne(context.Background(), &i)
```
Alternatively, using the rowmap API, `m := cursor.RowMap(context.Background())`,
 `m` would be `map[string]interface{}{"table_name.column_name": nil}` for a `NULL` value. It will return a map
where the keys are `table_name.column_name`. This works fine with Hive but using [Spark Thirft SQL server](https://spark.apache.org/docs/latest/sql-distributed-sql-engine.html) `table_name` is not present and the keys are `column_name` and it can [lead to problems](https://github.com/beltran/gohive/issues/120) if two tables have the same column name so the `FetchOne` API should be used in this case.

## Running tests
The tests that don't need any external service can be run with:
```
METASTORE_SKIP=1 go test .
```
All the tests can be run with:
```
bash scripts/integration.sh
```
This starts Hive, the Hive metastore and Kerberos in Docker, with the image defined in [scripts/hive](scripts/hive). The first time the image is downloaded, or built if it can't be downloaded. `kinit`, `klist` and `kdestroy` have to be installed locally. `hs2.example.com`, `hm.example.com` and `kerberos.example.com` have to be an alias for 127.0.0.1 in `/etc/hosts`. The krb5 configuration file should be created with `bash scripts/create_krbconf.sh`.

To run some tests many times, leave Hive running:
```
bash scripts/hive.sh start binary-none
TRANSPORT=binary AUTH=NONE SSL=0 METASTORE_SKIP=1 go test -tags integration -v -run TestSelect .
bash scripts/hive.sh stop
```
The other modes are `binary-kerberos` and `http-kerberos`.

The tests of `real_server_test.go` have to pass with every server. To run them with `hive`, `spark`, `kyuubi`, `flink` or `impala`:
```
bash scripts/servers.sh spark
```
This only needs Docker and Go. The images of Kyuubi and Impala are only for amd64.
