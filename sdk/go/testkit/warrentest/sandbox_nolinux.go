//go:build !linux

package warrentest

import "errors"

// There is no scope off Linux: the fallback, or nothing.
func enterScope(Limits) error { return errors.New("scopes need Linux and systemd") }

func setOOMScoreAdj(int) {}

func finishScope(code int) int { return code }
