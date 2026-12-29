package tracing_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/upfluence/errors"
	"github.com/upfluence/errors/errtest"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/tracingtest"

	"github.com/upfluence/redis"
	"github.com/upfluence/redis/internal/scanner"
	"github.com/upfluence/redis/middleware/prefix"
	ttracing "github.com/upfluence/redis/middleware/tracing"
)

const (
	getCmd  = "GET"
	setCmd  = "SET"
	userKey = "user:42"
	secret  = "secret"
)

var (
	t0 = time.Date(2026, time.December, 29, 12, 0, 0, 0, time.UTC)

	parent = record.SpanContext{
		TraceID:    tracingtest.TraceID(42),
		SpanID:     tracingtest.SpanID(42),
		TraceFlags: record.FlagsSampled,
		Remote:     true,
	}
)

type redisError string

func (e redisError) Error() string { return string(e) }
func (redisError) RedisError()     {}

type testError struct{}

func (testError) Error() string { return "boom" }

type fakeDB struct {
	sc redis.Scanner

	spanContext record.SpanContext
}

func (*fakeDB) Close() error { return nil }

func (db *fakeDB) Do(ctx context.Context, _ string, _ ...any) redis.Scanner {
	db.spanContext = tracing.SpanContextFromContext(ctx)

	return db.sc
}

func newTracer(c *tracingtest.Collector) tracing.Tracer {
	return tracing.NewTracer(
		tracing.WithCollector(c),
		tracing.WithIDGenerator(tracingtest.NewIDGenerator()),
		tracing.WithClock(tracingtest.NewClock(t0)),
	)
}

func buildSpan(attrs ...record.Attribute) record.Span {
	return record.Span{
		Name: getCmd,
		Kind: record.KindClient,
		SpanContext: record.SpanContext{
			TraceID:    parent.TraceID,
			SpanID:     tracingtest.SpanID(1),
			TraceFlags: record.FlagsSampled,
		},
		Parent:    parent,
		StartTime: t0,
		EndTime:   t0,
		Attributes: append(
			[]record.Attribute{
				record.String("db.system.name", "redis"),
				record.String("db.operation.name", getCmd),
			},
			attrs...,
		),
	}
}

func buildErrorSpan(typ, excType, msg string) record.Span {
	s := buildSpan(record.String("error.type", typ))

	s.Status = record.Status{Code: record.StatusError, Description: msg}
	s.Events = []record.Event{
		{
			Name: "exception",
			Time: t0,
			Attributes: []record.Attribute{
				record.String("exception.message", msg),
				record.String("exception.type", excType),
			},
		},
	}

	return s
}

func formatKind(cmd string, vs []any) string {
	if cmd != getCmd {
		return ""
	}

	kind, _, _ := strings.Cut(fmt.Sprint(vs[0]), ":")

	return cmd + " " + kind + ":?"
}

func TestMiddleware(t *testing.T) {
	const unknownCommand = redisError(
		"ERR unknown command 'GET', with args beginning with: 'user:42' ",
	)

	for _, tt := range []struct {
		name string

		haveScanner redis.Scanner
		haveOpts    []ttracing.Option
		haveCmd     string
		haveDest    []any

		assertErr errtest.ErrorAssertion
		want      record.Span
	}{
		{
			name:        "success",
			haveScanner: &scanner.StaticScanner{Val: "bar"},
			haveCmd:     getCmd,
			haveDest:    []any{new(string)},
			assertErr:   errtest.NoError(),
			want:        buildSpan(),
		},
		{
			name:        "lowercase command",
			haveScanner: &scanner.StaticScanner{},
			haveCmd:     "get",
			assertErr:   errtest.NoError(),
			want:        buildSpan(),
		},
		{
			name:        "attributes",
			haveScanner: &scanner.StaticScanner{},
			haveOpts: []ttracing.Option{
				ttracing.WithAttributes(record.String("db.namespace", "0")),
			},
			haveCmd:   getCmd,
			assertErr: errtest.NoError(),
			want:      buildSpan(record.String("db.namespace", "0")),
		},
		{
			name:        "query text",
			haveScanner: &scanner.StaticScanner{},
			haveOpts: []ttracing.Option{
				ttracing.WithQueryTextFormatter(formatKind),
			},
			haveCmd:   "get",
			assertErr: errtest.NoError(),
			want:      buildSpan(record.String("db.query.text", "GET user:?")),
		},
		{
			name:        "empty query text",
			haveScanner: &scanner.StaticScanner{},
			haveOpts: []ttracing.Option{
				ttracing.WithQueryTextFormatter(
					func(string, []any) string { return "" },
				),
			},
			haveCmd:   getCmd,
			assertErr: errtest.NoError(),
			want:      buildSpan(),
		},
		{
			name:        "missing key",
			haveScanner: &scanner.ErrScanner{Err: redis.Empty},
			haveCmd:     getCmd,
			assertErr:   errtest.ErrorEqual(redis.Empty),
			want:        buildSpan(),
		},
		{
			name:        "missing key without destination",
			haveScanner: &scanner.ErrScanner{Err: goredis.Nil},
			haveCmd:     getCmd,
			assertErr:   errtest.ErrorEqual(goredis.Nil),
			want:        buildSpan(),
		},
		{
			name: "redis error",
			haveScanner: &scanner.ErrScanner{
				Err: redisError("WRONGTYPE Operation against a key"),
			},
			haveCmd: getCmd,
			assertErr: errtest.ErrorEqual(
				redisError("WRONGTYPE Operation against a key"),
			),
			want: buildErrorSpan(
				"WRONGTYPE",
				"tracing_test.redisError",
				"WRONGTYPE Operation against a key",
			),
		},
		{
			name:        "redis error without code",
			haveScanner: &scanner.ErrScanner{Err: redisError("user:42 is locked")},
			haveCmd:     getCmd,
			assertErr:   errtest.ErrorEqual(redisError("user:42 is locked")),
			want: buildErrorSpan(
				"ERR",
				"tracing_test.redisError",
				"user:42 is locked",
			),
		},
		{
			name:        "redis error quoting the arguments",
			haveScanner: &scanner.ErrScanner{Err: unknownCommand},
			haveCmd:     getCmd,
			assertErr:   errtest.ErrorEqual(unknownCommand),
			want: buildErrorSpan(
				"ERR",
				"tracing_test.redisError",
				"ERR unknown command 'GET'",
			),
		},
		{
			name:        "integer conversion error quoting the value",
			haveScanner: &scanner.StaticScanner{Val: secret},
			haveCmd:     getCmd,
			haveDest:    []any{new(int)},
			assertErr: errtest.ErrorAssertionFunc(
				func(t testing.TB, err error) {
					assert.EqualError(
						t,
						err,
						`converting driver.Value type string ("secret") to a int: invalid syntax`,
					)
				},
			),
			want: buildErrorSpan(
				"conversion_error",
				"*errors.errorString",
				"converting driver.Value type string to a int: invalid syntax",
			),
		},
		{
			name:        "boolean conversion error quoting the value",
			haveScanner: &scanner.StaticScanner{Val: secret},
			haveCmd:     getCmd,
			haveDest:    []any{new(bool)},
			assertErr: errtest.ErrorAssertionFunc(
				func(t testing.TB, err error) {
					assert.EqualError(
						t,
						err,
						`converting driver.Value type string ("secret") to a bool: invalid syntax`,
					)
				},
			),
			want: buildErrorSpan(
				"conversion_error",
				"*errors.errorString",
				"converting driver.Value type string to a bool: invalid syntax",
			),
		},
		{
			name: "other error",
			haveScanner: &scanner.ErrScanner{
				Err: errors.Wrap(testError{}, "dial"),
			},
			haveCmd:   getCmd,
			assertErr: errtest.ErrorCause(testError{}),
			want: buildErrorSpan(
				"tracing_test.testError",
				"tracing_test.testError",
				"dial: boom",
			),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				c    = tracingtest.NewCollector()
				next = &fakeDB{sc: tt.haveScanner}
				db   = ttracing.NewFactory(newTracer(c), tt.haveOpts...).Wrap(next)
				ctx  = tracing.ContextWithRemoteSpanContext(t.Context(), parent)
			)

			err := db.Do(ctx, tt.haveCmd, userKey).Scan(tt.haveDest...)

			tt.assertErr.Assert(t, err)
			assert.Equal(t, []record.Span{tt.want}, c.Spans())
			assert.Equal(t, tt.want.SpanContext, next.spanContext)
		})
	}
}

func TestQueryTextFormatterNotRecording(t *testing.T) {
	var (
		calls int

		c  = tracingtest.NewCollector()
		db = ttracing.NewFactory(
			newTracer(c),
			ttracing.WithQueryTextFormatter(
				func(string, []any) string {
					calls++

					return getCmd
				},
			),
		).Wrap(&fakeDB{sc: &scanner.StaticScanner{}})
	)

	// Without parent, the default sampler drops the client spans.
	err := db.Do(t.Context(), getCmd, userKey).Scan()

	errtest.NoError().Assert(t, err)
	assert.Empty(t, c.Spans())
	assert.Zero(t, calls)
}

func TestWrapWithoutTracer(t *testing.T) {
	for _, tt := range []struct {
		name       string
		haveTracer tracing.Tracer
	}{
		{name: "nil tracer"},
		{name: "noop tracer", haveTracer: tracing.NoopTracer},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db := &fakeDB{}

			assert.Same(t, db, ttracing.NewFactory(tt.haveTracer).Wrap(db))
		})
	}
}

func TestPrefix(t *testing.T) {
	db := ttracing.NewFactory(newTracer(tracingtest.NewCollector())).Wrap(
		prefix.NewFactory("foo").Wrap(&fakeDB{}),
	)

	assert.Equal(t, "foo:", prefix.Prefix(db))
}
