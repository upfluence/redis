package redisutil

import (
	"net/url"

	"github.com/upfluence/tracing"

	"github.com/upfluence/redis"
	"github.com/upfluence/redis/backend"
	"github.com/upfluence/redis/middleware/prefix"
	ttracing "github.com/upfluence/redis/middleware/tracing"
)

type Option func(*builder)

func WithConfig(fn func(*backend.Config)) Option {
	return func(b *builder) { fn(&b.cfg) }
}

func WithPrefix(prefix string) Option {
	return func(b *builder) { b.prefix = prefix }
}

func WithMiddleware(f redis.MiddlewareFactory) Option {
	return func(b *builder) { b.middlewares = append(b.middlewares, f) }
}

// WithTracer creates a span with t for each command sent to Redis. The
// commands are traced once prefixed: a FLUSHDB on a prefixed database shows
// as the KEYS and DEL commands it runs. A nil tracer or tracing.NoopTracer
// leaves the database opened as without WithTracer.
func WithTracer(t tracing.Tracer, opts ...ttracing.Option) Option {
	return WithMiddleware(ttracing.NewFactory(t, opts...))
}

func WithURL(v string) Option {
	var (
		cfg    backend.Config
		prefix string

		u, err = url.Parse(v)
	)

	if err == nil {
		qs := u.Query()
		prefix = qs.Get("prefix")
		qs.Del("prefix")
		u.RawQuery = qs.Encode()

		cfg, err = backend.ParseURL(u.String())
	}

	return func(b *builder) {
		if err != nil {
			b.err = err
			return
		}

		b.prefix = prefix
		b.cfg = cfg

	}
}

type builder struct {
	cfg backend.Config

	prefix      string
	middlewares []redis.MiddlewareFactory

	err error
}

func Open(opts ...Option) (redis.DB, error) {
	b := builder{
		cfg: backend.Config{
			Network: "tcp",
			Addr:    "localhost:6789",
			DB:      0,
		},
	}

	for _, opt := range opts {
		opt(&b)
	}

	if b.err != nil {
		return nil, b.err
	}

	db := backend.NewDBFromConfig(b.cfg)

	for _, m := range b.middlewares {
		db = m.Wrap(db)
	}

	if b.prefix != "" {
		db = prefix.NewFactory(b.prefix).Wrap(db)
	}

	return db, nil
}
