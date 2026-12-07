package layerlint

import "strings"

func isSDK(p string) bool { return p == "sdk/go" || strings.HasPrefix(p, "sdk/go/") }
