// Package command describes the arguments of the Redis commands.
package command

import "maps"

// KeyMatcher reports whether the argument of a command at the given index is
// a key or a pattern of keys.
type KeyMatcher func(int) bool

var (
	stringKeys = map[string]KeyMatcher{
		"APPEND":      firstArg,
		"DECR":        firstArg,
		"DECRBY":      firstArg,
		"GET":         firstArg,
		"GETDEL":      firstArg,
		"GETEX":       firstArg,
		"GETSET":      firstArg,
		"INCR":        firstArg,
		"INCRBY":      firstArg,
		"INCRBYFLOAT": firstArg,
		"LCS":         firstArg,
		"MGET":        everyArg,
		"MSET":        evenArgs,
		"MSETNX":      evenArgs,
		"PSETEX":      firstArg,
		"SET":         firstArg,
		"SETEX":       firstArg,
		"SETNX":       firstArg,
		"SETRANGE":    firstArg,
		"STRLEN":      firstArg,
		"SUBSTR":      firstArg,
		"DEL":         everyArg,
	}

	genericKeys = map[string]KeyMatcher{
		"PTTL": firstArg,
		"TTL":  firstArg,
	}
	listKeys      = map[string]KeyMatcher{}
	hashKeys      = map[string]KeyMatcher{}
	sortedSetKeys = map[string]KeyMatcher{
		"ZADD":             firstArg,
		"ZCOUNT":           firstArg,
		"ZRANGE":           firstArg,
		"ZREM":             firstArg,
		"ZCARD":            firstArg,
		"ZSCORE":           firstArg,
		"ZSCAN":            firstArg,
		"ZRANK":            firstArg,
		"ZREVRANK":         firstArg,
		"ZREMRANGEBYSCORE": firstArg,
		"ZREMRANGEBYRANK":  firstArg,
		"ZREMRANGEBYLEX":   firstArg,
		"ZRANDMEMBER":      firstArg,
		"ZPOPMIN":          firstArg,
		"ZPOPMAX":          firstArg,
		"ZINCRBY":          firstArg,
		"ZLEXCOUNT":        firstArg,
		"ZREVRANGE":        firstArg,
		"ZDIFF":            func(idx int) bool { return idx > 0 },
		"ZDIFFSTORE":       func(idx int) bool { return idx == 0 || idx > 1 },
		"ZRANGESTORE":      func(idx int) bool { return idx < 2 },
		"ZMSCORE":          firstArg,
	}

	serverKeys = map[string]KeyMatcher{
		"KEYS": firstArg,
	}

	// KeyMatchers holds the matcher of each known command taking keys. It
	// must not be modified.
	KeyMatchers = func() map[string]KeyMatcher {
		res := make(map[string]KeyMatcher)

		for _, kms := range []map[string]KeyMatcher{
			stringKeys,
			genericKeys,
			serverKeys,
			listKeys,
			hashKeys,
			sortedSetKeys,
		} {
			maps.Copy(res, kms)
		}

		return res
	}()
)

func firstArg(idx int) bool { return idx == 0 }
func everyArg(int) bool     { return true }
func evenArgs(idx int) bool { return idx%2 == 0 }

// IsKey reports whether the idx-th argument of cmd is a key or a pattern of
// keys. It is always false for the commands missing from KeyMatchers.
func IsKey(cmd string, idx int) bool {
	fn, ok := KeyMatchers[cmd]

	return ok && fn(idx)
}
