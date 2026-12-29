package tracing_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	ttracing "github.com/upfluence/redis/middleware/tracing"
)

func TestFormatKeys(t *testing.T) {
	keys := make([]any, 11)

	for i := range keys {
		keys[i] = "k"
	}

	for _, tt := range []struct {
		name     string
		haveCmd  string
		haveArgs []any
		want     string
	}{
		{
			name:    "no arguments",
			haveCmd: "FLUSHDB",
			want:    "FLUSHDB",
		},
		{
			name:     "single key",
			haveCmd:  getCmd,
			haveArgs: []any{userKey},
			want:     "GET user:42",
		},
		{
			name:     "bytes key",
			haveCmd:  getCmd,
			haveArgs: []any{[]byte(userKey)},
			want:     "GET user:42",
		},
		{
			name:     "consecutive values",
			haveCmd:  setCmd,
			haveArgs: []any{userKey, secret, secret},
			want:     "SET user:42 ?",
		},
		{
			name:     "tokens",
			haveCmd:  setCmd,
			haveArgs: []any{userKey, secret, "ex", 10, "NX"},
			want:     "SET user:42 ? EX ? NX",
		},
		{
			name:     "value named after a token",
			haveCmd:  setCmd,
			haveArgs: []any{userKey, "EX"},
			want:     "SET user:42 ?",
		},
		{
			name:     "token following a list of keys",
			haveCmd:  "ZDIFF",
			haveArgs: []any{2, "foo", "buz", "WITHSCORES"},
			want:     "ZDIFF ? foo buz WITHSCORES",
		},
		{
			name:     "alternating keys and values",
			haveCmd:  "MSET",
			haveArgs: []any{"foo", secret, "buz", secret},
			want:     "MSET foo ? buz ?",
		},
		{
			name:     "keys pattern",
			haveCmd:  "KEYS",
			haveArgs: []any{"user:*"},
			want:     "KEYS user:*",
		},
		{
			name:     "unknown command",
			haveCmd:  "AUTH",
			haveArgs: []any{"user", secret},
			want:     "AUTH ?",
		},
		{
			name:     "too many keys",
			haveCmd:  "DEL",
			haveArgs: keys,
			want:     "DEL" + strings.Repeat(" k", 10) + " ...",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ttracing.FormatKeys(tt.haveCmd, tt.haveArgs))
		})
	}
}
