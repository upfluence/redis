package tracing

import (
	"fmt"
	"strings"

	goredis "github.com/redis/go-redis/v9"
	"github.com/upfluence/errors"
	errstats "github.com/upfluence/errors/stats"
	"github.com/upfluence/tracing"
	"github.com/upfluence/tracing/record"

	"github.com/upfluence/redis"
	internal "github.com/upfluence/redis/internal/scanner"
)

const (
	defaultErrorCode = "ERR"

	// Redis quotes the arguments of the commands it does not know.
	unknownCommandArgs = ", with args beginning with:"
)

// endSpan records err, if any, on the span and ends it.
func endSpan(span tracing.Span, err error) {
	if err != nil && !isEmpty(err) && span.IsRecording() {
		typ, msg := describeError(err)

		span.RecordError(
			err,
			record.String(attrExceptionMessage, msg),
			record.String(attrExceptionType, fmt.Sprintf("%T", errors.Cause(err))),
		)

		span.SetAttributes(record.String(attrErrorType, typ))
		span.SetStatus(record.StatusError, msg)
	}

	span.End()
}

// isEmpty reports whether err stands for a missing key. The backend returns
// goredis.Nil, and not redis.Empty, when Scan is called without destination.
func isEmpty(err error) bool {
	return errors.Is(err, redis.Empty) || errors.Is(err, goredis.Nil)
}

// describeError returns the type and the message of err, without the
// arguments of the command nor the value returned by Redis.
func describeError(err error) (string, string) {
	var (
		redisErr goredis.Error
		convErr  *internal.ConversionError
	)

	switch {
	case errors.As(err, &redisErr):
		msg, _, _ := strings.Cut(err.Error(), unknownCommandArgs)

		return errorCode(redisErr), msg
	case errors.As(err, &convErr):
		return errstats.GetStatus(convErr), convErr.Redacted()
	}

	return errstats.GetStatus(err), err.Error()
}

// errorCode returns the uppercase word starting the errors of Redis. The
// errors raised by the scripts can lack one.
func errorCode(err goredis.Error) string {
	code, _, _ := strings.Cut(err.Error(), " ")

	if strings.Trim(code, "ABCDEFGHIJKLMNOPQRSTUVWXYZ_") != "" || code == "" {
		return defaultErrorCode
	}

	return code
}
