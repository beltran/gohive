package gohive

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"maps"
	"strings"

	"github.com/beltran/gohive/v2/hiveserver"
)

// statementOptions are the options of a statement that go in its context.
type statementOptions struct {
	settings  map[string]string
	onQueryID func(id string)
	onLog     func(line string)
}

type statementOptionsKey struct{}

func statementOptionsFrom(ctx context.Context) statementOptions {
	options, _ := ctx.Value(statementOptionsKey{}).(statementOptions)
	return options
}

// WithSettings returns a context for running statements with these settings, for example hive.exec.parallel. They are
// added to the ones that ctx already has, and they don't change the ones of the connection. Spark and Kyuubi ignore them.
func WithSettings(ctx context.Context, settings map[string]string) context.Context {
	options := statementOptionsFrom(ctx)
	merged := make(map[string]string, len(options.settings)+len(settings))
	maps.Copy(merged, options.settings)
	maps.Copy(merged, settings)
	options.settings = merged
	return context.WithValue(ctx, statementOptionsKey{}, options)
}

// WithQueryID returns a context for running statements that calls report with the ID that the server gives to each one,
// before waiting for it to finish. It isn't called if the server rejects the statement, or if it doesn't have IDs, like
// Flink. In Spark all the statements of a connection have the same one.
//
// The statement doesn't go on until report returns, so report can't use the same sql.Conn.
func WithQueryID(ctx context.Context, report func(id string)) context.Context {
	options := statementOptionsFrom(ctx)
	options.onQueryID = report
	return context.WithValue(ctx, statementOptionsKey{}, options)
}

// WithLogs returns a context for running statements that calls report with each line that the server logs about them,
// until they finish. It isn't called if the server doesn't send them, like Spark, Flink and Impala.
//
// The statement doesn't go on until report returns, so report can't use the same sql.Conn.
func WithLogs(ctx context.Context, report func(line string)) context.Context {
	options := statementOptionsFrom(ctx)
	options.onLog = report
	return context.WithValue(ctx, statementOptionsKey{}, options)
}

// reportQueryID gives the ID of the statement to the program, if it asked for it. A server that doesn't have it isn't
// an error, and if the connection fails the next request returns it.
func (c *cursor) reportQueryID(ctx context.Context) {
	if c.options.onQueryID == nil {
		return
	}
	id := ""
	if c.conn.isImpala(ctx) {
		// It doesn't have the request, but its handles are the ID
		if guid := c.operationHandle.GetOperationId().GetGUID(); len(guid) == 16 {
			id = fmt.Sprintf("%016x:%016x", binary.LittleEndian.Uint64(guid), binary.LittleEndian.Uint64(guid[8:]))
		}
	} else {
		request := hiveserver.NewTGetQueryIdReq()
		request.OperationHandle = c.operationHandle
		requestCtx, stop := c.conn.requestContext(ctx)
		c.conn.clientMu.Lock()
		response, err := c.conn.client.GetQueryId(requestCtx, request)
		c.conn.clientMu.Unlock()
		stop()
		if err == nil {
			id = response.GetQueryId()
		}
	}
	if id != "" {
		c.options.onQueryID(id)
	}
}

// reportLogs gives the new lines of the log to the program, if it asked for them. If the server fails to send them it
// doesn't ask again, and the statement goes on.
func (c *cursor) reportLogs(ctx context.Context, finished bool) {
	for c.options.onLog != nil && ctx.Err() == nil {
		lines, err := c.fetchLogs(ctx)
		if err != nil {
			c.options.onLog = nil
			return
		}
		for _, line := range lines {
			c.options.onLog(line)
		}
		if finished && len(lines) == 0 {
			c.options.onLog = nil
		}
		if !finished {
			return
		}
	}
}

// fetchLogs returns the lines that the server has logged about the statement since the last call.
func (c *cursor) fetchLogs(ctx context.Context) ([]string, error) {
	name, err := c.conn.serverName(ctx)
	if err != nil {
		return nil, err
	}
	if isImpala(name) {
		// It would send the rows of the statement, and they would be lost
		return nil, unsupportedError("Impala doesn't send its logs")
	}

	request := hiveserver.NewTFetchResultsReq()
	request.OperationHandle = c.operationHandle
	request.Orientation = hiveserver.TFetchOrientation_FETCH_NEXT
	request.MaxRows = c.conn.configuration.FetchSize
	request.FetchType = 1 // The logs, 0 is the rows
	requestCtx, stop := c.conn.requestContext(ctx)
	c.conn.clientMu.Lock()
	response, err := c.conn.client.FetchResults(requestCtx, request)
	c.conn.clientMu.Unlock()
	stop()
	if err != nil {
		return nil, err
	}
	if !success(safeStatus(response.GetStatus())) {
		return nil, newStatusError("Error fetching the logs", response.GetStatus())
	}
	if response.Results == nil {
		return nil, nil
	}
	var lines []string
	for _, column := range response.Results.Columns {
		if column.StringVal != nil {
			lines = append(lines, column.StringVal.Values...)
		}
	}
	return lines, nil
}

// serverName returns the name of the product, like "Apache Hive". It only asks the server the first time.
func (c *connection) serverName(ctx context.Context) (string, error) {
	if c.product != "" {
		return c.product, nil
	}
	request := hiveserver.NewTGetInfoReq()
	request.SessionHandle = c.sessionHandle
	request.InfoType = hiveserver.TGetInfoType_CLI_DBMS_NAME
	requestCtx, stop := c.requestContext(ctx)
	defer stop()
	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	response, err := c.client.GetInfo(requestCtx, request)
	if err != nil {
		return "", err
	}
	if !success(safeStatus(response.GetStatus())) {
		return "", newStatusError("Error getting the name of the server", response.GetStatus())
	}
	c.product = cmp.Or(response.GetInfoValue().GetStringValue(), "unknown")
	return c.product, nil
}

func (c *connection) isImpala(ctx context.Context) bool {
	name, err := c.serverName(ctx)
	return err == nil && isImpala(name)
}

func isImpala(name string) bool {
	return strings.Contains(strings.ToLower(name), "impala")
}
