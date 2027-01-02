package gohive

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/beltran/gohive/v2/hiveserver"
)

// Driver is the interface that must be implemented by a database driver.
type Driver struct{}

// Open returns a new connection to the database.
// The name is a string in a driver-specific format.
func (d *Driver) Open(name string) (driver.Conn, error) {
	connector, err := d.OpenConnector(name)
	if err != nil {
		return nil, err
	}
	return connector.Connect(context.Background())
}

// OpenConnector implements driver.DriverContext
func (d *Driver) OpenConnector(name string) (driver.Connector, error) {
	// Parse the DSN
	dsn, err := ParseDSN(name)
	if err != nil {
		return nil, err
	}

	config := Config{
		Host:              dsn.Host,
		Port:              dsn.Port,
		Auth:              dsn.Auth,
		Username:          dsn.Username,
		Password:          dsn.Password,
		Database:          dsn.Database,
		TransportMode:     dsn.TransportMode,
		HTTPPath:          dsn.HTTPPath,
		Service:           dsn.Service,
		SSL:               dsn.SSL,
		SSLCAFile:         dsn.SSLCAFile,
		SSLCertFile:       dsn.SSLCertFile,
		SSLKeyFile:        dsn.SSLKeyFile,
		SSLInsecureSkip:   dsn.SSLInsecureSkip,
		HiveConfiguration: dsn.HiveConfiguration,
		FetchSize:         dsn.FetchSize,
		MaxSize:           dsn.MaxSize,
		ParseTime:         dsn.ParseTime,
		Loc:               dsn.Loc,
		ConnectTimeout:    dsn.ConnectTimeout,
		SocketTimeout:     dsn.SocketTimeout,
		HTTPTimeout:       dsn.HTTPTimeout,
		PollInterval:      dsn.PollInterval,

		ZooKeeper:            dsn.ZooKeeper,
		ZooKeeperNamespace:   dsn.ZooKeeperNamespace,
		ConnectRetries:       dsn.ConnectRetries,
		ConnectRetryInterval: dsn.ConnectRetryInterval,
		ServerTimeout:        dsn.ServerTimeout,
	}
	// The files are only read once
	if config.TLSConfig, err = config.tlsConfig(); err != nil {
		return nil, err
	}
	return &connector{config: config}, nil
}

// connector implements driver.Connector
type connector struct {
	config Config
}

// Connect returns a connection to the database.
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	// Connect to Hive
	conn, err := c.config.open(ctx)
	if err != nil {
		return nil, err
	}
	return &sqlConnection{conn: conn}, nil
}

// Driver returns the underlying Driver of the Connector.
func (c *connector) Driver() driver.Driver {
	return &Driver{}
}

// sqlConnection implements driver.Conn
type sqlConnection struct {
	conn *connection
}

// If the methods don't have the exact signature database/sql doesn't use them, and the context is lost
var (
	_ driver.ExecerContext   = (*sqlConnection)(nil)
	_ driver.QueryerContext  = (*sqlConnection)(nil)
	_ driver.Validator       = (*sqlConnection)(nil)
	_ driver.SessionResetter = (*sqlConnection)(nil)
	_ driver.Pinger          = (*sqlConnection)(nil)

	_ driver.StmtExecContext  = (*sqlStatement)(nil)
	_ driver.StmtQueryContext = (*sqlStatement)(nil)

	_ driver.RowsColumnTypePrecisionScale = (*rows)(nil)
	_ driver.RowsColumnTypeLength         = (*rows)(nil)
)

func namedValues(args []driver.Value) []driver.NamedValue {
	named := make([]driver.NamedValue, len(args))
	for i, value := range args {
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: value}
	}
	return named
}

// Close invalidates and potentially stops any current
// prepared statements and transactions, marking this
// connection as no longer in use.
func (c *sqlConnection) Close() error {
	return c.conn.close()
}

// IsValid implements driver.Validator. If it returns false database/sql closes the connection instead of reusing it.
func (c *sqlConnection) IsValid() bool {
	return !c.conn.broken.Load()
}

// ResetSession implements driver.SessionResetter. database/sql calls it before reusing a connection, and uses another
// one if it returns this error. In http mode there isn't a socket to check.
func (c *sqlConnection) ResetSession(ctx context.Context) error {
	if c.conn.netConn != nil && !c.conn.transport.IsOpen() {
		return driver.ErrBadConn
	}
	return nil
}

// Ping implements driver.Pinger. Without it database/sql doesn't check the connections that it reuses.
func (c *sqlConnection) Ping(ctx context.Context) error {
	return c.conn.ping(ctx)
}

// Begin starts and returns a new transaction.
func (c *sqlConnection) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts and returns a new transaction.
func (c *sqlConnection) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return nil, unsupportedError("transactions are not supported by Hive")
}

// Prepare returns a prepared statement, bound to this connection.
func (c *sqlConnection) Prepare(query string) (driver.Stmt, error) {
	return &sqlStatement{conn: c, query: query}, nil
}

// PrepareContext returns a prepared statement, bound to this connection.
func (c *sqlConnection) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return c.Prepare(query)
}

// sqlStatement implements driver.Stmt. Hive doesn't prepare statements, so it only keeps the text.
type sqlStatement struct {
	conn  *sqlConnection
	query string
}

// Close doesn't have anything to close.
func (s *sqlStatement) Close() error {
	return nil
}

// NumInput returns the number of parameters. With -1 database/sql doesn't check it, and executing it with parameters
// returns the error.
func (s *sqlStatement) NumInput() int {
	parts, err := splitParameters(s.query)
	if err != nil {
		return -1
	}
	return len(parts) - 1
}

// Exec executes a statement that doesn't return rows.
func (s *sqlStatement) Exec(args []driver.Value) (driver.Result, error) {
	return s.conn.Exec(s.query, args)
}

// ExecContext executes a statement that doesn't return rows.
func (s *sqlStatement) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.conn.ExecContext(ctx, s.query, args)
}

// Query executes a statement that may return rows.
func (s *sqlStatement) Query(args []driver.Value) (driver.Rows, error) {
	return s.conn.Query(s.query, args)
}

// QueryContext executes a statement that may return rows.
func (s *sqlStatement) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.conn.QueryContext(ctx, s.query, args)
}

// Exec executes a query that doesn't return rows.
// Implements driver.Execer
func (c *sqlConnection) Exec(query string, args []driver.Value) (driver.Result, error) {
	return c.ExecContext(context.Background(), query, namedValues(args))
}

// ExecContext executes a query that doesn't return rows.
func (c *sqlConnection) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	query, err := interpolate(query, args, c.conn.configuration.Loc)
	if err != nil {
		return nil, err
	}

	cursor := c.conn.cursor()
	cursor.options = statementOptionsFrom(ctx)
	cursor.exec(ctx, query)
	if cursor.error() != nil {
		return nil, cursor.error()
	}
	// The operation uses resources in the server until it's closed
	defer cursor.close(ctx)
	if !cursor.isAsync(ctx) {
		// Otherwise exec has already waited
		if err := cursor.waitForCompletion(ctx); err != nil {
			return nil, err
		}
	}
	modifiedRows := cursor.modifiedRows
	if modifiedRows == nil && cursor.operationHandle.ModifiedRowCount != nil {
		count := int64(*cursor.operationHandle.ModifiedRowCount)
		modifiedRows = &count
	}
	return &result{modifiedRows: modifiedRows}, nil
}

// Query executes a query that may return rows.
// Implements driver.Queryer
func (c *sqlConnection) Query(query string, args []driver.Value) (driver.Rows, error) {
	return c.QueryContext(context.Background(), query, namedValues(args))
}

// QueryContext executes a query that may return rows.
func (c *sqlConnection) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	query, err := interpolate(query, args, c.conn.configuration.Loc)
	if err != nil {
		return nil, err
	}

	cursor := c.conn.cursor()
	cursor.options = statementOptionsFrom(ctx)
	cursor.exec(ctx, query)
	if cursor.error() != nil {
		return nil, cursor.error()
	}
	if !cursor.operationHandle.HasResultSet {
		// The server may not know it until the statement has finished
		if err := cursor.waitForCompletion(ctx); err != nil {
			cursor.close(ctx)
			return nil, err
		}
	}
	return &rows{cursor: cursor, ctx: ctx, descriptionValid: false}, nil
}

// unsupportedError is for what can't be done with Hive. It's also a driver.ErrSkip, which is what was returned before.
type unsupportedError string

func (e unsupportedError) Error() string {
	return string(e)
}

func (e unsupportedError) Is(target error) bool {
	return target == driver.ErrSkip || target == errors.ErrUnsupported
}

// result implements driver.Result
type result struct {
	modifiedRows *int64
}

// LastInsertId always fails, Hive doesn't generate IDs.
func (r *result) LastInsertId() (int64, error) {
	return 0, unsupportedError("the ID of the last insert is not supported by Hive")
}

// RowsAffected returns the number of rows affected by the query. It fails if the server doesn't say how many, only
// Hive 4 does.
func (r *result) RowsAffected() (int64, error) {
	if r.modifiedRows == nil || *r.modifiedRows < 0 {
		return 0, unsupportedError("the server didn't say how many rows were affected, only Hive 4 does")
	}
	return *r.modifiedRows, nil
}

// rows implements driver.Rows
type rows struct {
	cursor           *cursor
	ctx              context.Context
	description      [][]string
	typeQualifiers   []map[string]*hiveserver.TTypeQualifierValue
	descriptionErr   error
	descriptionValid bool
}

// loadDescription gets the names and types of the columns from the server the first time it's called.
// The methods that need them can't return an error, so it's kept for Next to return it.
func (r *rows) loadDescription() {
	if r.descriptionValid {
		return
	}
	r.descriptionValid = true
	if r.cursor.operationHandle != nil && !r.cursor.operationHandle.HasResultSet {
		return
	}
	r.cursor.Err = nil
	r.description = r.cursor.description(r.ctx)
	r.typeQualifiers = r.cursor.typeQualifiers
	r.descriptionErr = r.cursor.Err
}

// Columns returns the names of the columns.
func (r *rows) Columns() []string {
	r.loadDescription()
	columns := make([]string, len(r.description))
	for i, col := range r.description {
		columns[i] = col[0]
	}
	return columns
}

// Close closes the rows iterator.
func (r *rows) Close() error {
	if r.cursor != nil {
		r.cursor.close(r.ctx)
	}
	return nil
}

// Next is called to populate the next row of data into
// the provided slice.
func (r *rows) Next(dest []driver.Value) error {
	if r.cursor == nil {
		return io.EOF
	}

	if r.descriptionErr != nil {
		return r.descriptionErr
	}

	hasMore := r.cursor.hasMore(r.ctx)
	if r.cursor.Err != nil {
		return r.cursor.Err
	}
	if !hasMore {
		return io.EOF
	}

	// Fetch the row directly into the destination slice
	r.cursor.fetchOneDriver(r.ctx, dest)
	if r.cursor.Err == nil && r.cursor.conn.configuration.ParseTime {
		return r.parseTimes(dest)
	}
	return r.cursor.Err
}

// parseTimes changes the text of the dates and timestamps of a row to time.Time.
func (r *rows) parseTimes(row []driver.Value) error {
	r.loadDescription()
	if r.descriptionErr != nil {
		return r.descriptionErr
	}
	for i, column := range r.description {
		if text, ok := row[i].(string); ok && isTime(column[1]) {
			value, err := parseTime(text, r.cursor.conn.configuration.Loc)
			if err != nil {
				return fmt.Errorf("can't read the column %q as a time.Time: %w", column[0], err)
			}
			row[i] = value
		}
	}
	return nil
}

func isTime(columnType string) bool {
	return columnType == "DATE_TYPE" || columnType == "TIMESTAMP_TYPE" || columnType == "TIMESTAMPLOCALTZ_TYPE"
}

// parseTime reads a date or a timestamp, with fractions of a second or not. The ones that don't have a zone are in loc.
func parseTime(text string, loc *time.Location) (time.Time, error) {
	if len(text) <= len(time.DateOnly) {
		date, err := time.ParseInLocation(time.DateOnly, text, loc)
		if err == nil && date.Format(time.DateOnly) != text {
			// That day doesn't have a 00:00 in loc, because the clock goes forward then, and this is an hour of the day before.
			// The day starts when the clock changes.
			_, date = date.ZoneBounds()
		}
		return date, err
	}
	day, hour, _ := strings.Cut(text, " ")
	hour, zone, hasZone := strings.Cut(hour, " ")
	if !hasZone {
		return time.ParseInLocation(time.DateTime, text, loc)
	}
	// The TIMESTAMP WITH LOCAL TIME ZONE of Hive ends in a zone, like UTC, Europe/Madrid, +01:00 or GMT+01:00
	timestamp := day + " " + hour
	if value, err := time.Parse(time.DateTime+" Z07:00", timestamp+" "+offsetPrefix.ReplaceAllString(zone, "$1")); err == nil {
		return value.In(loc), nil
	}
	location, err := loadLocation(zone)
	if err != nil {
		return time.Time{}, err
	}
	value, err := time.ParseInLocation(time.DateTime, timestamp, location)
	return value.In(loc), err
}

// offsetPrefix is what Java can write before an offset.
var offsetPrefix = regexp.MustCompile(`^(?:GMT|UTC|UT)([+-])`)

// locations has the time zones that loadLocation has already read.
var locations sync.Map

// loadLocation is time.LoadLocation, but it only reads the file of each zone once. All the rows of a result have the same.
func loadLocation(name string) (*time.Location, error) {
	if location, ok := locations.Load(name); ok {
		return location.(*time.Location), nil
	}
	location, err := time.LoadLocation(name)
	if err == nil {
		locations.Store(name, location)
	}
	return location, err
}

// ColumnTypeScanType returns the scan type for the given column index
func (r *rows) ColumnTypeScanType(index int) reflect.Type {
	if r.cursor == nil {
		return nil
	}
	r.loadDescription()
	if index >= len(r.description) {
		return nil
	}
	if r.cursor.conn.configuration.ParseTime && isTime(r.description[index][1]) {
		return reflect.TypeOf(time.Time{})
	}
	colType := strings.TrimSuffix(strings.ToUpper(r.description[index][1]), "_TYPE")
	switch colType {
	case "BOOLEAN":
		return reflect.TypeOf(false)
	case "TINYINT":
		return reflect.TypeOf(int8(0))
	case "SMALLINT":
		return reflect.TypeOf(int16(0))
	case "INT":
		return reflect.TypeOf(int32(0))
	case "BIGINT":
		return reflect.TypeOf(int64(0))
	case "FLOAT":
		return reflect.TypeOf(float32(0)) // Return float32 for FLOAT type
	case "DOUBLE":
		return reflect.TypeOf(float64(0))
	case "STRING", "VARCHAR", "CHAR":
		return reflect.TypeOf("")
	case "TIMESTAMP":
		return reflect.TypeOf("")
	case "DATE":
		return reflect.TypeOf("")
	case "BINARY":
		return reflect.TypeOf([]byte{})
	default:
		return reflect.TypeOf("")
	}
}

// ColumnTypeDatabaseTypeName returns the database system type name.
func (r *rows) ColumnTypeDatabaseTypeName(index int) string {
	r.loadDescription()
	if index >= len(r.description) {
		return ""
	}
	return strings.TrimSuffix(r.description[index][1], "_TYPE")
}

// ColumnTypePrecisionScale returns the precision and the scale of a DECIMAL, ok is false for the other types.
func (r *rows) ColumnTypePrecisionScale(index int) (precision, scale int64, ok bool) {
	precision, ok = r.typeQualifier(index, hiveserver.PRECISION)
	scale, _ = r.typeQualifier(index, hiveserver.SCALE)
	return precision, scale, ok
}

// ColumnTypeLength returns the maximum length of a VARCHAR or a CHAR, and math.MaxInt64 for a STRING or a BINARY because
// they don't have one. ok is false for the other types.
func (r *rows) ColumnTypeLength(index int) (length int64, ok bool) {
	switch r.ColumnTypeDatabaseTypeName(index) {
	case "VARCHAR", "CHAR":
		if length, ok = r.typeQualifier(index, hiveserver.CHARACTER_MAXIMUM_LENGTH); ok {
			return length, true
		}
		return math.MaxInt64, true
	case "STRING", "BINARY":
		return math.MaxInt64, true
	}
	return 0, false
}

// typeQualifier returns a number of the type of a column, like the 10 of a VARCHAR(10). ok is false if it doesn't have it.
func (r *rows) typeQualifier(index int, name string) (value int64, ok bool) {
	r.loadDescription()
	if index >= len(r.typeQualifiers) {
		return 0, false
	}
	qualifier := r.typeQualifiers[index][name]
	if qualifier == nil || qualifier.I32Value == nil {
		return 0, false
	}
	return int64(*qualifier.I32Value), true
}

func init() {
	sql.Register("hive", &Driver{})
}
