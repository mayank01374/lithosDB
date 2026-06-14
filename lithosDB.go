package lithosDB

import internal "github.com/mayank01374/lithosdb/internal/db"

type DB = internal.DB
type Options = internal.Options
type Snapshot = internal.Snapshot
type Iterator = internal.Iterator

var ErrNotFound = internal.ErrNotFound

func DefaultOptions(dir string) Options { return internal.DefaultOptions(dir) }
func Open(opt Options) (*DB, error)     { return internal.Open(opt) }
func Destroy(dir string) error          { return internal.Destroy(dir) }
