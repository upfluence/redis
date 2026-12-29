package scanner

import (
	"fmt"
	"reflect"
)

// ConversionError is returned when the value returned by Redis can not be
// parsed as the type of its destination.
type ConversionError struct {
	Src any
	Dst reflect.Kind
	Err error
}

func (ce *ConversionError) Error() string {
	return fmt.Sprintf(
		"converting driver.Value type %T (%q) to a %s: %v",
		ce.Src,
		asString(ce.Src),
		ce.Dst,
		ce.Err,
	)
}

// Redacted returns the error message without the value.
func (ce *ConversionError) Redacted() string {
	return fmt.Sprintf(
		"converting driver.Value type %T to a %s: %v",
		ce.Src,
		ce.Dst,
		ce.Err,
	)
}

func (ce *ConversionError) Status() string { return "conversion_error" }
func (ce *ConversionError) Unwrap() error  { return ce.Err }
