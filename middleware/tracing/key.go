package tracing

import (
	"fmt"
	"strings"

	"github.com/upfluence/redis"
	"github.com/upfluence/redis/internal/command"
)

const (
	// maxKeys bounds the size of the text of the commands taking a list of
	// keys, e.g. DEL.
	maxKeys = 10

	hiddenArgs    = "?"
	truncatedArgs = "..."
)

// FormatKeys formats a command with its keys and its tokens, for
// WithQueryTextFormatter. Each run of other arguments is replaced by a single
// question mark, e.g. "SET user:42 ? EX ?", and only the first 10 keys are
// kept.
//
// The commands the prefix middleware does not support out of the box have all
// their arguments hidden, e.g. "AUTH ?". Do not use it when the keys hold
// sensitive data, such as session IDs.
func FormatKeys(cmd string, vs []any) string {
	var (
		keys int

		parts = []string{cmd}
	)

	for i, v := range vs {
		if command.IsToken(cmd, i, v) {
			parts = append(parts, strings.ToUpper(fmt.Sprint(v)))

			continue
		}

		if !command.IsKey(cmd, i) {
			if parts[len(parts)-1] != hiddenArgs {
				parts = append(parts, hiddenArgs)
			}

			continue
		}

		if keys == maxKeys {
			parts = append(parts, truncatedArgs)

			break
		}

		keys++

		parts = append(parts, formatKey(v))
	}

	return strings.Join(parts, " ")
}

func formatKey(v any) string {
	switch vv := v.(type) {
	case []byte:
		return string(vv)
	case redis.Valuer:
		return hiddenArgs
	}

	return fmt.Sprint(v)
}
