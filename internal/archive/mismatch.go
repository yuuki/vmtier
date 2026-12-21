package archive

import (
	"errors"
	"fmt"
)

// ErrVerificationMismatch marks a window attempt that failed because the data
// disagreed: the native export, the raw source or the oracle counts differ,
// or an uploaded object reads back different bytes. A failure to reach or
// parse a source is not a mismatch.
var ErrVerificationMismatch = errors.New("archive verification mismatch")

// mismatchError keeps the message of a mismatch and matches
// ErrVerificationMismatch with errors.Is.
type mismatchError string

func (e mismatchError) Error() string        { return string(e) }
func (e mismatchError) Is(target error) bool { return target == ErrVerificationMismatch }

func mismatch(message string) error { return mismatchError(message) }

func mismatchf(format string, args ...any) error {
	return mismatchError(fmt.Sprintf(format, args...))
}
