package delos

import (
	"errors"
	"sync"
)

var ErrSealed = errors.New("sealed")
var ErrNotWritten = errors.New("not written yet")
var ErrTrimmed = errors.New("trimmed")
var ErrBadOp = errors.New("unknown operation")

const (
	Append = 1
	CheckTail = 2
	ReadNext = 3
	PrefixTrim = 4
	Seal = 5
)

type notebook struct {
	mu sync.Mutex
	pos int64
	stopped int64
	data [][]byte
	sealed bool
}
