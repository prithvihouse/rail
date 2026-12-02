//go:build !failpoints

// Package failpoint provides named crash points for the crash-test harness.
// In normal builds Inject is an empty function the compiler inlines away.
package failpoint

// Inject does nothing unless built with -tags failpoints.
func Inject(name string) {}
