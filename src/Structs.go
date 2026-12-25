package main

import (
    "errors"
    "os"
    "sync"
    "time"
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

var ErrVersionMismatch = errors.New("config version changed")
var ErrNoSegment = errors.New("no segment for this position")
var ErrBadChain = errors.New("new chain is not valid")

var ErrNoLoglet = errors.New("loglet does not exist")
var ErrTimeout = errors.New("loglet did not answer")    
var ErrNoMajority = errors.New("majority not reachable")
var ErrTooBig = errors.New("data too big")        

var ErrNotHolder = errors.New("another server holds the lease")

const MaxLineSize = 1 << 20 
const AppendTimeout = 2 * time.Second

const (
    MaxRetries = 20  
    RetryWait  = 50 * time.Millisecond 
)


const (
	Append = 1
	CheckTail = 2
	ReadNext = 3
	PrefixTrim = 4
	Seal = 5
	Write = 6
	Fill = 7 
)

type notebook struct {
	mu sync.Mutex
	pos int64
	stopped int64
	data [][]byte
	sealed bool
	broken  bool 
	file *os.File 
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


type DB struct {
	mu sync.Mutex 
	note *notebook
	eng  Engine
	state *StateMachine
	snapPath string 
}



type Segment struct {
	LogletID string
	Start int64
	End int64
}


type Config struct {
	Version int64
	Segments []Segment  
}

type MetaStore struct {
	mu sync.Mutex
	cfg Config
	path string 
}


type VirtualLog struct {
    mu sync.Mutex
    meta *MetaStore
    loglets map[string]*NativeLoglet
	dir string 
}


type NativeLoglet struct {
    mu sync.Mutex
    servers []*notebook
    next int64  
    tail int64 
    done map[int64]bool 
    stopped int64
    sealed bool  
    dead bool  
}


type Engine interface {
    Propose(blob []byte) (int64 , error)  
    Tail() (int64 , error) 
    Read(pos int64) ([]byte , error)  
}

 
type BaseEngine struct {
    virt *VirtualLog
}

type SessionEngine struct {
    mu sync.Mutex
    next_eng Engine
    id uint64  
    seq uint64  
    seen  map[uint64]uint64 
}


const (
	MaxBatchEntries = 100
	MaxBatchSize = MaxLineSize
	BatchWait = 2 * time.Millisecond
)

type batchData struct {
    blobs [][]byte
    size int
    done chan struct{}  
    pos int64  
    err error
}

type BatchEngine struct {
    mu sync.Mutex
    next_eng Engine
    data *batchData  
    next int64  
    starts []int64  
    entries [][][]byte  
    total int64 
}

type BackupEngine struct {
    virt *VirtualLog      
    mu sync.Mutex
    dir string  
    saved int64  
}

const (
    LeaseDuration = 10 * time.Second
    Margin = 2 * time.Second  
)



type LeaseEngine struct {
    mu sync.Mutex
    next_eng Engine
    id uint64
    next int64   
    holder uint64  
    until int64  
    deadline int64  
    rejected map[int64]bool  
}



type System struct {
	DB *DB
	virt *VirtualLog
	lease *LeaseEngine
	stop chan struct{}
}