// Package tracing creates a client span for each Redis command.
//
// The spans follow the OpenTelemetry database conventions: they are named
// after the command, e.g. GET, and hold db.system.name and
// db.operation.name. They start when the command is sent and end when its
// result is scanned: a command whose result is never scanned has no span.
//
// The arguments of the commands and the values returned by Redis are left
// out of the spans since they can hold sensitive data. They are also removed
// from the messages of the unknown command and conversion errors. The other
// messages are recorded as is, including the ones written by the Lua scripts
// and the redis.Valuer and redis.ValueScanner implementations.
// WithQueryTextFormatter exposes a part of the arguments.
//
// Errors set error.type to the code of the error returned by Redis, e.g.
// WRONGTYPE, or to its stats status for the other errors. A missing key is a
// regular result, not an error.
package tracing

import (
	"context"
	"strings"

	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/redis"
)

const (
	systemName = "redis"

	attrSystemName       = "db.system.name"
	attrOperationName    = "db.operation.name"
	attrQueryText        = "db.query.text"
	attrErrorType        = "error.type"
	attrExceptionMessage = "exception.message"
	attrExceptionType    = "exception.type"
)

// Option configures the factory.
type Option func(*factory)

// WithAttributes adds attrs to all the spans, e.g. server.address or
// db.namespace.
func WithAttributes(attrs ...record.Attribute) Option {
	return func(f *factory) { f.attrs = append(f.attrs, attrs...) }
}

// WithQueryTextFormatter sets the function building the db.query.text
// attribute from the uppercased command and its arguments. By default, the
// attribute is not set since the arguments can hold sensitive data. An empty
// string leaves the attribute out.
//
// The function gets all the arguments, including the values and the
// passwords given to AUTH: it should only format the commands it knows and
// must not modify the arguments. It is only called for the recorded spans.
// FormatKeys is a ready to use function exposing the keys and
// the tokens, e.g. NX, only.
func WithQueryTextFormatter(fn func(string, []any) string) Option {
	return func(f *factory) { f.queryTextFn = fn }
}

type factory struct {
	tracer      tracing.Tracer
	attrs       []record.Attribute
	queryTextFn func(string, []any) string
}

// NewFactory returns a factory creating the spans with tracer. When tracer
// is nil or tracing.NoopTracer, the databases are left unwrapped.
func NewFactory(tracer tracing.Tracer, opts ...Option) redis.MiddlewareFactory {
	if tracer == nil {
		tracer = tracing.NoopTracer
	}

	f := factory{tracer: tracer}

	for _, opt := range opts {
		opt(&f)
	}

	return &f
}

func (f *factory) Wrap(next redis.DB) redis.DB {
	if f.tracer == tracing.NoopTracer {
		return next
	}

	return &db{next: next, f: f}
}

func (f *factory) start(ctx context.Context, cmd string, vs []any) (context.Context, tracing.Span) {
	op := strings.ToUpper(cmd)
	attrs := make([]record.Attribute, 0, len(f.attrs)+2)

	attrs = append(
		attrs,
		record.String(attrSystemName, systemName),
		record.String(attrOperationName, op),
	)
	attrs = append(attrs, f.attrs...)

	ctx, span := f.tracer.Start(
		ctx,
		op,
		tracing.WithKind(record.KindClient),
		tracing.WithAttributes(attrs...),
	)

	if f.queryTextFn != nil && span.IsRecording() {
		if text := f.queryTextFn(op, vs); text != "" {
			span.SetAttributes(record.String(attrQueryText, text))
		}
	}

	return ctx, span
}

type db struct {
	next redis.DB
	f    *factory
}

func (db *db) Unwrap() redis.DB { return db.next }
func (db *db) Close() error     { return db.next.Close() } //nolint:wrapcheck

func (db *db) Do(ctx context.Context, cmd string, vs ...any) redis.Scanner {
	ctx, span := db.f.start(ctx, cmd, vs)

	return &scanner{Scanner: db.next.Do(ctx, cmd, vs...), span: span}
}

type scanner struct {
	redis.Scanner

	span tracing.Span
}

func (s *scanner) Scan(vs ...any) error {
	err := s.Scanner.Scan(vs...)

	endSpan(s.span, err)

	return err //nolint:wrapcheck
}
