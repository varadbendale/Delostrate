package main

import (
    "encoding/binary"
    "fmt"
    "math/rand"
    "os"
    "sort"
    "time"
)

func (base *BaseEngine) Propose(blob []byte) (int64 , error) {
    return base.virt.operate(Append , blob)
}

func NewBaseEngine(virt *VirtualLog) *BaseEngine {
	return &BaseEngine{virt: virt}
}

func (base *BaseEngine) Tail() (int64 , error) {
    return base.virt.operate(CheckTail , nil)
}

func (base *BaseEngine) Read(pos int64) ([]byte , error) {
    return base.virt.Read(pos)
}


func NewSessionEngine(next_eng Engine) *SessionEngine {
    return &SessionEngine{next_eng: next_eng , id: rand.Uint64() , seen: map[uint64]uint64{}}
}

func (sess *SessionEngine) Propose(blob []byte) (int64, error) {
    sess.mu.Lock()
    sess.seq++
    seq := sess.seq
    sess.mu.Unlock()

    head := binary.BigEndian.AppendUint64(nil , sess.id)
    head = binary.BigEndian.AppendUint64(head , seq)
    return sess.next_eng.Propose(append(head , blob...))
}

func (sess *SessionEngine) Tail() (int64, error) {
    return sess.next_eng.Tail() 
}

func (sess *SessionEngine) Read(pos int64) ([]byte , error) {
    line , err := sess.next_eng.Read(pos)
    if err != nil || len(line) == 0 {
        return line , err  
    }
    if len(line) < 16 {
        return nil , ErrBadBlob
    }
    id := binary.BigEndian.Uint64(line[0:8])
    seq := binary.BigEndian.Uint64(line[8:16])

    sess.mu.Lock()
    defer sess.mu.Unlock()
    if seq <= sess.seen[id] {
        return nil , nil  
    }
    sess.seen[id] = seq
    return line[16:] , nil
}



func NewBatchEngine(next_eng Engine) *BatchEngine { 
	return &BatchEngine{next_eng : next_eng} 
}



func encodeBatch(blobs [][]byte) []byte {
	data := binary.BigEndian.AppendUint64(nil , uint64(time.Now().UnixNano()))
	data = binary.BigEndian.AppendUint32(data , uint32(len(blobs)))
	for _, blob := range blobs {
		data = binary.BigEndian.AppendUint32(data , uint32(len(blob)))
		data = append(data , blob...)
	}
	return data
}

func decodeBatch(data []byte) ([][]byte, error) {
    if len(data) == 0 {
        return nil , nil  
    }
    if len(data) < 12 {
        return nil , ErrBadBlob
    }
    count := int(binary.BigEndian.Uint32(data[8:]))
    pos := 12
    var blobs [][]byte
    for i := 0 ; i < count ; i++ {
        if pos + 4 > len(data) {
            return nil , ErrBadBlob
        }
        size := int(binary.BigEndian.Uint32(data[pos:]))
        pos += 4
        if pos + size > len(data) {
            return nil , ErrBadBlob
        }
        blobs = append(blobs , data[pos:pos+size])
        pos += size
    }
    return blobs, nil
}
 
func (batch *BatchEngine) Propose(blob []byte) (int64 , error) {
    if len(blob) + 16 > MaxBatchSize {
        return -1 , ErrTooBig
    }
    batch.mu.Lock()
	var current *batchData
	if batch.data != nil && batch.data.size + 4 + len(blob) > MaxBatchSize {
        current = batch.data  
        batch.data = nil
    }
	if batch.data == nil {
        batch.data = &batchData{size: 12 , done: make(chan struct{})}
        time.AfterFunc(BatchWait , batch.flush)  
    }
	batch_data := batch.data 
	index := len(batch_data.blobs) // my place inside the batch
	batch_data.blobs = append(batch_data.blobs , blob)
	batch_data.size += 4 + len(blob) 
	batch.mu.Unlock()
    if current != nil {
        batch.send(current)
    }
	<-batch_data.done 
	if batch_data.err != nil {
        return -1 , batch_data.err
    }
	batch.mu.Lock()
    defer batch.mu.Unlock()
    if err := batch.sync(batch_data.pos + 1) ; err != nil {
        return -1, err
    }
    return batch.starts[batch_data.pos] + int64(index) , nil
}


func (batch *BatchEngine) flush() {
    batch.mu.Lock()
    batch_data := batch.data
    batch.data = nil
    batch.mu.Unlock()
    if batch_data != nil {
        batch.send(batch_data)
    }
}

func (batch *BatchEngine) send(data *batchData) {
    data.pos , data.err = batch.next_eng.Propose(encodeBatch(data.blobs))
    close(data.done)
}

func (batch *BatchEngine) sync(upTo int64) error {
    for batch.next < upTo {
        line, err := batch.next_eng.Read(batch.next)
        if err != nil {
            return err
        }
        blobs, err := decodeBatch(line)
        if err != nil {
            return err
        }
        batch.starts = append(batch.starts , batch.total)
        batch.entries = append(batch.entries , blobs)
        batch.total += int64(len(blobs))
        batch.next++
    }
    return nil
}

func (batch *BatchEngine) Tail() (int64 , error) {
    tail , err := batch.next_eng.Tail()
    if err != nil {
        return -1 , err
    }
    batch.mu.Lock()
    defer batch.mu.Unlock()
    if err := batch.sync(tail) ; err != nil {
        return -1 , err
    }
    return batch.total , nil
}

func (batch *BatchEngine) Read(pos int64) ([]byte, error) {
    batch.mu.Lock()
    defer batch.mu.Unlock()
    if pos >= batch.total {  
        tail, err := batch.next_eng.Tail()
        if err != nil {
            return nil , err
        }
        if err := batch.sync(tail) ; err != nil {
            return nil , err
        }
        if pos >= batch.total {
            return nil , ErrNotWritten
        }
    }
    i := sort.Search(len(batch.starts) , func(i int) bool { return batch.starts[i] > pos }) - 1
    return batch.entries[i][pos-batch.starts[i]] , nil
}


func (backup *BackupEngine) trim_the_old_ones(keep int64) error {
    backup.mu.Lock()
    defer backup.mu.Unlock()

    tail , err := backup.virt.Tail()
    if err != nil {
        return err
    }
	upTo := tail - keep
    os.MkdirAll(backup.dir , 0o755)

	for backup.saved < upTo {
		line, err := backup.virt.Read(backup.saved)
        if err == ErrTrimmed {
            backup.saved++
            continue 
        }
        if err != nil {
            return err
        }
		if err == nil { 
			if err := os.WriteFile(fmt.Sprintf("%s/%d" , backup.dir , backup.saved) , line , 0o644) ; err != nil {
				return err
			}
		}
		backup.saved++
	}
	
	cfg , _ := backup.virt.meta.Access(0 , nil)
    for _ , seg := range cfg.Segments {
        if seg.Start >= upTo {
            break
        }
		end := upTo
		if seg.End != -1 && seg.End < upTo {
            end = seg.End  
        }
		loglet , err := backup.virt.getLoglet(seg.LogletID , false)
		if err != nil {
            return err
        }
		if _ , _ , err := loglet.log_operations(PrefixTrim , end-seg.Start , nil) ; err != nil {
            return err
        }
    }

	return nil
}


func (virt *VirtualLog) Propose(blob []byte) (int64, error) { 
    return virt.operate(Append, blob) 
}

func (virt *VirtualLog) Tail() (int64, error) {
     return virt.operate(CheckTail, nil) 
}

func NewLeaseEngine(next_eng Engine) *LeaseEngine {
    return &LeaseEngine{next_eng: next_eng , id: rand.Uint64() | 1 , rejected: map[int64]bool{}}  
}

func (lease *LeaseEngine) stamp(kind byte, time_stamp int64, blob []byte) []byte {
    line := binary.BigEndian.AppendUint64([]byte{kind}, lease.id)
    line = binary.BigEndian.AppendUint64(line, uint64(time_stamp))
    return append(line , blob...)
}

func (lease *LeaseEngine) sync(upTo int64) error {
    for lease.next < upTo {
        line , err := lease.next_eng.Read(lease.next)
        if err != nil {
            return err
        }
        if len(line) >= 17 {
            id := binary.BigEndian.Uint64(line[1:9])
            timestamp := int64(binary.BigEndian.Uint64(line[9:17]))
            switch line[0] {
                case 'A':  
                    if lease.holder == 0 || timestamp >= lease.until || id == lease.holder {
                        lease.holder , lease.until = id , timestamp + int64(LeaseDuration)
                    }
                case 'W':  
                    if lease.holder != 0 && id != lease.holder && timestamp < lease.until {
                        lease.rejected[lease.next] = true
                    }
            }
        }
        lease.next++
    }
    return nil
}

func (lease *LeaseEngine) Acquire() error {
    time_stamp := time.Now().UnixNano()  
    pos , err := lease.next_eng.Propose(lease.stamp('A' , time_stamp , nil))
    if err != nil {
        return err
    }
    lease.mu.Lock()
    defer lease.mu.Unlock()
    if err := lease.sync(pos + 1); err != nil {
        return err
    }
    if lease.holder != lease.id {
        return ErrNotHolder  
    }
    lease.deadline = time_stamp + int64(LeaseDuration-Margin)
    return nil
}



func (lease *LeaseEngine) Propose(blob []byte) (int64, error) {
    pos , err := lease.next_eng.Propose(lease.stamp('W' , time.Now().UnixNano() , blob))
    if err != nil {
        return -1 , err
    }
    lease.mu.Lock()
    defer lease.mu.Unlock()
    err = lease.sync(pos + 1)
    if  err != nil {
        return -1 , err
    }
    if lease.rejected[pos] {
        return -1 , ErrNotHolder  
    }
    return pos , nil
}


func (lease *LeaseEngine) Read(pos int64) ([]byte, error) {
    lease.mu.Lock()
    defer lease.mu.Unlock()
    err := lease.sync(pos + 1)
    if err != nil {
        return nil, err
    }
    line , err := lease.next_eng.Read(pos)
    if err != nil || len(line) == 0 {
        return line , err 
    }
    if len(line) < 17 {
        return nil , ErrBadBlob
    }
    if line[0] != 'W' || lease.rejected[pos] {
        return nil , nil  
    }
    return line[17:] , nil
}


func (lease *LeaseEngine) Tail() (int64, error) {
    lease.mu.Lock()
    if lease.holder == lease.id && time.Now().UnixNano() < lease.deadline {
        defer lease.mu.Unlock()
        return lease.next, nil 
    }
    lease.mu.Unlock()
    return lease.next_eng.Tail()
}

 