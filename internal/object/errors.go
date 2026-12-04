package object

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalid marks a version or object that breaks the format. Invalid
	// versions are never stored.
	ErrInvalid = errors.New("invalid object")
	// ErrUnknownKind marks a kind or apiVersion this binary does not know.
	// Such versions are refused and not stored.
	ErrUnknownKind = errors.New("unknown kind or apiVersion")
	// ErrUnknownField marks a spec with fields this binary does not know.
	// It is not a format error: the version is still stored and
	// relayed, but a target refuses to commit or act on it.
	ErrUnknownField = errors.New("unknown field")
	// ErrBadSignature marks a signature that does not verify.
	ErrBadSignature = errors.New("bad signature")
	// ErrTooLarge marks input over a size limit.
	ErrTooLarge = errors.New("too large")
)

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}
