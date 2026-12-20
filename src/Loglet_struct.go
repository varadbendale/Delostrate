package delos

import (
	"encoding/binary"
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


var ErrBadBlob = errors.New("bad blob")
var ErrBadType = errors.New("column must be int64 or string")

const (
	CmdInsert = 1
	CmdUpdate = 2
	CmdDelete = 3
	CmdCreate = 4
)

const (
	TypeInt = 1
	TypeString = 2
)
