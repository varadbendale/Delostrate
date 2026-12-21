package delos

import (
	"encoding/binary"
	"errors"
	"sync"
	"strings"
)

var ErrSealed = errors.New("sealed")
var ErrNotWritten = errors.New("not written yet")
var ErrTrimmed = errors.New("trimmed")
var ErrBadOp = errors.New("unknown operation")

var ErrBadBlob = errors.New("bad blob")
var ErrBadType = errors.New("column must be int64 or string")

var ErrNoTable = errors.New("table does not exist")
var ErrBadRow = errors.New("wrong number or type of columns")
var ErrNoPrimary = errors.New("table has no primary key")
var ErrDuplicate = errors.New("already exists")
var ErrNotFound = errors.New("row not found")
var ErrOutOfOrder = errors.New("line applied out of order")
var ErrBadCmd = errors.New("unknown command")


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


type Column struct {
	Name string
	Type string
	IsPrimary bool
}

type Table struct {
	Columns []Column
	primary_key int   
	Rows map[any][]any 
}


type StateMachine struct {
	mu sync.Mutex
	catalog map[string]*Table  
	next int64 
}
