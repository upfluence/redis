package command

import (
	"slices"
	"strings"
)

const withScores = "WITHSCORES"

// tokenSet holds the tokens of a command and the index of the first argument
// which can be one.
type tokenSet struct {
	from   int
	tokens []string
}

var commandTokens = map[string]tokenSet{
	"FLUSHDB": {from: 0, tokens: []string{"ASYNC", "SYNC"}},
	"GETEX": {
		from:   1,
		tokens: []string{"EX", "PX", "EXAT", "PXAT", "PERSIST"},
	},
	"LCS": {
		from:   2,
		tokens: []string{"LEN", "IDX", "MINMATCHLEN", "WITHMATCHLEN"},
	},
	"SET": {
		from: 2,
		tokens: []string{
			"NX", "XX", "GET", "EX", "PX", "EXAT", "PXAT", "KEEPTTL",
		},
	},
	"ZADD": {
		from:   1,
		tokens: []string{"NX", "XX", "GT", "LT", "CH", "INCR"},
	},
	"ZDIFF":       {from: 2, tokens: []string{withScores}},
	"ZRANDMEMBER": {from: 2, tokens: []string{withScores}},
	"ZRANGE": {
		from:   3,
		tokens: []string{"BYSCORE", "BYLEX", "REV", "LIMIT", withScores},
	},
	"ZRANGESTORE": {
		from:   4,
		tokens: []string{"BYSCORE", "BYLEX", "REV", "LIMIT"},
	},
	"ZRANK":     {from: 2, tokens: []string{"WITHSCORE"}},
	"ZREVRANGE": {from: 3, tokens: []string{withScores}},
	"ZREVRANK":  {from: 2, tokens: []string{"WITHSCORE"}},
	"ZSCAN":     {from: 2, tokens: []string{"MATCH", "COUNT"}},
}

// IsToken reports whether v, the idx-th argument of cmd, is a keyword of the
// syntax of the command, e.g. NX or EX for SET, whatever its case. It is
// always false for the commands this package does not know.
//
// The arguments are looked at one by one: a member of ZADD named after one of
// its tokens is reported as a token.
func IsToken(cmd string, idx int, v any) bool {
	ts, ok := commandTokens[cmd]

	if !ok || idx < ts.from {
		return false
	}

	s, ok := v.(string)

	return ok && slices.ContainsFunc(
		ts.tokens,
		func(t string) bool { return strings.EqualFold(t, s) },
	)
}
