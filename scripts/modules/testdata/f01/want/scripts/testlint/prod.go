package testlint

import "strings"

func sdkFile(rel string) bool { return strings.HasPrefix(rel, "sdk/go/") }
