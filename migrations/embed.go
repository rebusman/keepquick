// Package migrations встраивает SQL-файлы схемы в бинарь.
package migrations

import "embed"

// FS содержит миграции схемы для goose; бинарь не зависит от рабочего каталога.
//
//go:embed *.sql
var FS embed.FS
