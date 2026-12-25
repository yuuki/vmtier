package pack

import "errors"

// ErrTooLarge matches with errors.Is the errors of an export that exceeds a
// limit because of its number of series or samples. An export of fewer series
// can stay within the limit. A limit that a single series, block or name
// exceeds is not one of them, and neither is the number of packs of a window.
var ErrTooLarge = errors.New("the series exceed a limit of the archiver")

// tooLargeError keeps the message of a limit and matches ErrTooLarge.
type tooLargeError string

func (e tooLargeError) Error() string        { return string(e) }
func (e tooLargeError) Is(target error) bool { return target == ErrTooLarge }

// TooLarge returns an error with this message that matches ErrTooLarge.
func TooLarge(message string) error { return tooLargeError(message) }

// ErrPackLimit reports that the packs of a window exceed their limit. Fewer
// series in one export do not help, so it does not match ErrTooLarge.
var ErrPackLimit = errors.New("archive window exceeds pack count limit")
