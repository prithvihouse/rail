// Package migrations holds the ledger's numbered SQL files.
package migrations

import "embed"

// FS contains every NNNN_name.sql file, applied in name order.
//
//go:embed *.sql
var FS embed.FS
