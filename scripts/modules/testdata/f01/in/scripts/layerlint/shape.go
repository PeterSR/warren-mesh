package layerlint

import "strings"

func isSDK(p string) bool { return p == "sdk" || strings.HasPrefix(p, "sdk/") }
