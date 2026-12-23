func (base *BaseEngine) Propose(blob []byte) (int64 , error) {
    return base.virt.operate(Append , blob)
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


func NewBatchingEngine(next_eng Engine) *BatchingEngine {
	batch := &BatchingEngine{next_eng : next_eng, reqs : make(chan *batchReq)}
	go batch.run()
	return batch
}



func encodeBatch(blobs [][]byte) []byte {
	out := binary.BigEndian.AppendUint32(nil, uint32(len(blobs)))
	for _, blob := range blobs {
		out = binary.BigEndian.AppendUint32(out, uint32(len(blob)))
		out = append(out, blob...)
	}
	return out
}

func decodeBatch(line []byte) [][]byte {
	if len(line) < 4 {
		return nil
	}
	count := int(binary.BigEndian.Uint32(line))
	pos := 4
	out := make([][]byte , 0 , count)
	for i := 0 ; i < count ; i++ {
		if pos + 4 > len(line) {
			return nil
		}
		size := int(binary.BigEndian.Uint32(line[pos:]))
		pos += 4
		if pos + size > len(line) {
			return nil
		}
		out = append(out, line[pos:pos + size])
		pos += size
	}
	return out
}

func (batch_eng *BatchingEngine) Propose(blob []byte) (int64, error) {
	if len(blob)+8 > MaxLineSize {
		return -1, ErrTooBig
	}
	batch := &batchReq{blob: blob , reply: make(chan batchResp , 1)}
	batch_eng.reqs <- batch
	resp := <-batch.reply
	return resp.pos , resp.err
}

