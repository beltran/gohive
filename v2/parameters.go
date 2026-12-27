package gohive

import (
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The protocol of Hive doesn't have parameters, so the values are written in the statement. Two things are needed for the
// server to read them only as values:
//   - The driver has to find the strings, names and comments of the statement in the same places as the server. If the
//     servers don't agree with each other, it returns an error.
//   - A value can't end before its last quote. It never has another quote like that inside, nor a \ before the last one,
//     so also a server that doesn't know the escapes finds the end. It doesn't have a $ either, because the servers
//     replace ${...} inside of the strings too.

// token matches the first token of a statement. These are the rules of HiveLexer.g in Hive, SqlBaseLexer.g4 in Spark
// and sql-scanner.flex in Impala.
var token = regexp.MustCompile(`(?s)^(?:` + strings.Join([]string{
	`'(?:[^'\\]|\\.)*'`, `"(?:[^"\\]|\\.)*"`, // Strings
	`[rR]'[^']*'`, `[rR]"[^"]*"`, `\$\pL*\$`, // Strings of Spark without escapes. The last one is only the start
	"`[^`]*`",                 // Names
	`--[^\r\n]*`, `/\*.*?\*/`, // Comments
	`[\pL0-9_]+`, // Words. Without this, one that ends in r could be read as the start of a string
	`.`,
}, `|`) + `)`)

// splitParameters returns the text around the parameters, which are the ? outside of strings, names and comments.
func splitParameters(statement string) ([]string, error) {
	var parts []string
	start := 0
	for i := 0; i < len(statement); {
		rest := statement[i:]
		text := token.FindString(rest)
		switch {
		case text == "'", text == `"`, text == "`", text == "/" && strings.HasPrefix(rest, "/*"):
			return nil, fmt.Errorf("a string, name or comment doesn't end: %.40q", rest)
		case isAmbiguous(text):
			return nil, fmt.Errorf("not all the servers agree on where this ends: %.40q", rest)
		case text == "?":
			parts = append(parts, statement[start:i])
			start = i + 1
		}
		i += len(text)
	}
	return append(parts, statement[start:]), nil
}

// isAmbiguous returns whether the servers don't agree on where a token ends.
func isAmbiguous(text string) bool {
	switch text[0] {
	case '/':
		return strings.Contains(text[1:], "/*") // Impala doesn't nest the comments, the others do
	case '-':
		return strings.HasSuffix(text, `\`) // In Spark the comment goes on in the next line
	case '`':
		return strings.HasSuffix(text, "\\`") // In Impala it's an escape
	case '$':
		return len(text) > 1 // In Impala it's part of a name
	case 'r', 'R':
		return token.FindString(text[1:]) != text[1:] // Only Spark has r'...', for the others \ is an escape
	}
	return false
}

// interpolate returns the statement with the values in the place of its parameters.
func interpolate(statement string, args []driver.NamedValue, loc *time.Location) (string, error) {
	if len(args) == 0 {
		return statement, nil
	}
	parts, err := splitParameters(statement)
	if err != nil {
		return "", fmt.Errorf("can't look for the parameters of the statement: %w", err)
	}
	if len(args) != len(parts)-1 {
		return "", fmt.Errorf("the statement has %d parameters, but got %d values", len(parts)-1, len(args))
	}
	var result strings.Builder
	result.WriteString(parts[0])
	for i, arg := range args {
		if arg.Name != "" {
			return "", fmt.Errorf("the parameters can't have a name, like %q", arg.Name)
		}
		text, err := literal(arg.Value, loc)
		if err != nil {
			return "", fmt.Errorf("parameter %d: %w", i+1, err)
		}
		// The spaces separate it from what's around, for example from a quote or from another minus sign
		result.WriteString(" " + text + " " + parts[i+1])
	}
	return result.String(), nil
}

// All the servers know these escapes. The line breaks and */ don't need one, but without them a value can't end a comment.
var stringEscaper = strings.NewReplacer(
	`\`, `\u005c`, `'`, `\u0027`, `$`, `\u0024`, "\n", `\n`, "\r", `\r`, `*/`, `*\u002f`)

// literal returns the text of a value in a statement.
func literal(value driver.Value, loc *time.Location) (string, error) {
	switch value := value.(type) {
	case nil:
		return "NULL", nil
	case bool:
		return strings.ToUpper(strconv.FormatBool(value)), nil
	case int64:
		if value == math.MinInt64 {
			// As a number, Hive would read its digits before the sign, and they don't fit in a BIGINT
			return "CAST('-9223372036854775808' AS BIGINT)", nil
		}
		text := strconv.FormatInt(value, 10)
		if value < 0 {
			text = "(" + text + ")" // So what's around is applied to the number with its sign
		}
		return text, nil
	case float64:
		text := strconv.FormatFloat(value, 'E', -1, 64)
		switch {
		case math.IsNaN(value):
			text = "'NaN'"
		case math.IsInf(value, 1):
			text = "'Infinity'"
		case math.IsInf(value, -1):
			text = "'-Infinity'"
		}
		// The numbers with an exponent are DOUBLE, except in Impala, where most of them are DECIMAL
		return "CAST(" + text + " AS DOUBLE)", nil
	case string:
		// Hive changes a NUL that has digits after it, because it writes the string again as \0 and the digits
		if !utf8.ValidString(value) || strings.Contains(value, "\x00") {
			return "", fmt.Errorf("the string has a NUL or isn't valid UTF-8, use []byte for binary data")
		}
		return "'" + stringEscaper.Replace(value) + "'", nil
	case []byte:
		if value == nil {
			return "NULL", nil
		}
		return "unhex('" + hex.EncodeToString(value) + "')", nil
	case time.Time:
		value = value.In(loc)
		if value.Year() < 1 || value.Year() > 9999 {
			return "", fmt.Errorf("the year %d isn't between 1 and 9999", value.Year())
		}
		return "CAST('" + value.Format("2006-01-02 15:04:05.999999999") + "' AS TIMESTAMP)", nil
	}
	return "", fmt.Errorf("the type %T isn't supported", value)
}
