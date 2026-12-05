//go:build !unix

package testfd

import "errors"

const canIdentify = false

func identify(fd int) (ID, error) { return ID{}, errors.New("not supported on this platform") }
