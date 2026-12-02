package storage

// Crash points for the crash-test harness. They do nothing unless the
// binary is built with -tags failpoints (see internal/failpoint).
func failpointAfterAppend() {}
func failpointAfterSync()   {}
