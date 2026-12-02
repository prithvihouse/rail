//go:build !failpoints

// Package failpoint provides the ledger's crash points; they do nothing
// unless built with -tags failpoints.
package failpoint

// Inject does nothing in normal builds.
func Inject(name string) {}
