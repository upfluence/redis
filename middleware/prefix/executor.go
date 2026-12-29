package prefix

import (
	"context"
	"fmt"
	"strings"

	"github.com/upfluence/pkg/slices"

	"github.com/upfluence/redis"
	"github.com/upfluence/redis/internal/command"
	"github.com/upfluence/redis/internal/scanner"
)

var allExecutors = func() map[string]Executor {
	res := make(map[string]Executor, len(command.KeyMatchers))

	for cmd, fn := range command.KeyMatchers {
		res[cmd] = indexedRewriteExecutors(fn)
	}

	res["FLUSHDB"] = flushDBExecutor{}
	res["KEYS"] = keysExecutor{}

	return res
}()

type Executor interface {
	Execute(context.Context, redis.DB, string, string, []interface{}) redis.Scanner
}

type keysExecutor struct{}

func (keysExecutor) Execute(ctx context.Context, db redis.DB, prefix string, cmd string, vs []interface{}) redis.Scanner {
	if len(vs) != 1 {
		return &scanner.ErrScanner{Err: fmt.Errorf("invalid number of args: %+v", vs)}
	}

	return &keysScanner{
		sc:     db.Do(ctx, cmd, prefix+stringify(vs[0])),
		prefix: prefix,
	}
}

type keysScanner struct {
	sc     redis.Scanner
	prefix string
}

func (ks *keysScanner) Scan(vs ...interface{}) error {
	var keys []string

	if err := ks.sc.Scan(&keys); err != nil {
		return err
	}

	for i, k := range keys {
		keys[i] = strings.TrimPrefix(k, ks.prefix)
	}

	return scanner.Assign(keys, vs)
}

type flushDBExecutor struct{}

func (flushDBExecutor) Execute(ctx context.Context, db redis.DB, prefix string, cmd string, vs []interface{}) redis.Scanner {
	var keys []string

	if err := db.Do(ctx, "KEYS", prefix+"*").Scan(&keys); err != nil {
		return &scanner.ErrScanner{Err: err}
	}

	for _, batch := range slices.Batch(keys, 1024) {
		args := slices.Map(batch, func(v string) any { return v })

		if err := db.Do(ctx, "DEL", args...).Scan(); err != nil {
			return &scanner.ErrScanner{Err: err}
		}
	}

	return &scanner.StaticScanner{Val: "OK"}
}

type indexedRewriteExecutors func(int) bool

func (fn indexedRewriteExecutors) Execute(ctx context.Context, db redis.DB, prefix string, cmd string, vs []interface{}) redis.Scanner {
	vvs := make([]interface{}, len(vs))

	for i, v := range vs {
		if fn(i) {
			vvs[i] = prefix + stringify(v)
		} else {
			vvs[i] = v
		}
	}

	return db.Do(ctx, cmd, vvs...)
}

func stringify(v any) string {
	return fmt.Sprint(v)
}
