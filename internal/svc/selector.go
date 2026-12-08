package svc

import "github.com/warren-mesh/warren-mesh/sdk/go/selector"

// Selector is a parsed label selector. The syntax lives in sdk/go/selector.
type Selector = selector.LabelSelector

// ParseSelector parses a label selector; the empty string matches everything.
func ParseSelector(s string) (Selector, error) { return selector.ParseLabels(s) }
