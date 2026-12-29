package redisutil_test

import (
	"fmt"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/upfluence/pkg/slices"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"
	"github.com/upfluence/tracing/sampler"
	"github.com/upfluence/tracing/tracingtest"

	ttracing "github.com/upfluence/redis/middleware/tracing"
	"github.com/upfluence/redis/redisutil"
)

func TestWithTracer(t *testing.T) {
	var (
		foo string

		ctx = t.Context()
		c   = tracingtest.NewCollector()
	)

	db, err := redisutil.Open(
		redisutil.WithURL(
			fmt.Sprintf("redis://%s/0?prefix=app", miniredis.RunT(t).Addr()),
		),
		redisutil.WithTracer(
			tracing.NewTracer(
				tracing.WithCollector(c),
				tracing.WithSampler(sampler.AlwaysOn),
			),
			ttracing.WithQueryTextFormatter(ttracing.FormatKeys),
		),
	)

	require.NoError(t, err)

	t.Cleanup(func() { assert.NoError(t, db.Close()) })

	require.NoError(t, db.Do(ctx, "SET", "foo", "bar").Scan())
	require.NoError(t, db.Do(ctx, "GET", "foo").Scan(&foo))
	require.NoError(t, db.Do(ctx, "FLUSHDB").Scan())

	assert.Equal(t, "bar", foo)
	assert.Equal(
		t,
		[][]record.Attribute{
			commandAttributes("SET", "SET app:foo ?"),
			commandAttributes("GET", "GET app:foo"),
			commandAttributes("KEYS", "KEYS app:*"),
			commandAttributes("DEL", "DEL app:foo"),
		},
		slices.Map(
			c.Spans(),
			func(s record.Span) []record.Attribute { return s.Attributes },
		),
	)
}

func commandAttributes(op, text string) []record.Attribute {
	return []record.Attribute{
		record.String("db.system.name", "redis"),
		record.String("db.operation.name", op),
		record.String("db.query.text", text),
	}
}
