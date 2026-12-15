//go:build !asof

package main

import (
	"context"

	jazz "github.com/garden-co/jazz/packages/jazz-go/v2"
)

func updateTitle(context.Context, *jazz.DB, string, string, bool) error { return errUnsupported }

func readAsOf(context.Context, *jazz.DB, uint64) (any, error) { return nil, errUnsupported }
