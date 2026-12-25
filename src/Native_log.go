package main

import (
    "fmt"
    "time"
)

func (nat *NativeLoglet) log_operations(op int , pos int64 , data []byte) (int64 , []byte , error) {
    nat.mu.Lock()
    dead := nat.dead
    nat.mu.Unlock()
    if dead && (op == Append || op == CheckTail) {
        return -1 , nil , ErrTimeout
    }

    switch op {
        case Append:
            linePos, err := nat.appendLine(data)
            return linePos, nil, err

        case CheckTail:
            nat.mu.Lock()
            defer nat.mu.Unlock()
            return nat.tail , nil , nil

        case ReadNext:
            nat.mu.Lock()
            tail, stopped := nat.tail , nat.stopped
            nat.mu.Unlock()
            if pos < stopped {
                return -1  , nil , ErrTrimmed
            }
            if pos >= tail {
                return -1 , nil , ErrNotWritten
            }
            sawError := false
            for _ ,  server := range nat.servers { 
                _ , line, err := server.log_operations(ReadNext , pos ,  nil)
                if err == nil {
                    return pos, line, nil
                }
                if err != ErrNotWritten {
                    sawError = true
                }
            }
            if sawError {
                return -1 , nil , ErrTimeout
            }
            return -1 , nil , ErrNotWritten  

        case PrefixTrim:
            nat.mu.Lock()
            if pos > nat.tail {
                pos = nat.tail
            }
            if pos > nat.stopped {
                nat.stopped = pos
            }
            stopped := nat.stopped
            nat.mu.Unlock()
            for _, s := range nat.servers {
                s.log_operations(PrefixTrim, stopped, nil)
            }
            return stopped, nil, nil

        case Seal:
            return nat.sealAll()
    }
    return -1 , nil , ErrBadOp
}




func (nat *NativeLoglet) appendLine(data []byte) (int64 , error) {
    if len(data) > MaxLineSize {  
        return -1 , ErrTooBig
    }
    nat.mu.Lock()
    if nat.sealed {
        nat.mu.Unlock()
        return -1 , ErrSealed
    }
    pos := nat.next
    nat.next++
    nat.mu.Unlock()

    results := make(chan error, len(nat.servers))
    for _ , note := range nat.servers {
        go func(note *notebook) {
            _ , _ , err := note.log_operations(Write , pos , data)
            results <- err
        }(note)
    }

    need := len(nat.servers)/2 + 1
    acks , fails := 0 , 0
    sawSealed := false
    timeout := time.After(AppendTimeout)
    for acks < need {
        if fails > len(nat.servers) - need { 
            if sawSealed {
                return -1 , ErrSealed
            }
            return -1 , ErrNoMajority
        }
        select {
            case err := <-results :
                if err == nil {
                    acks++
                } else {
                    fails++
                    if err == ErrSealed {
                        sawSealed = true
                    }
                }
            case <-timeout:
                return -1, ErrTimeout
        }
    }

    nat.mu.Lock()
    defer nat.mu.Unlock()
    if !nat.sealed { 
        nat.done[pos] = true
        for nat.done[nat.tail] {
            delete(nat.done , nat.tail)
            nat.tail++
        }
    }
 
    deadline := time.Now().Add(AppendTimeout)
    for !nat.sealed && nat.tail <= pos {
        if time.Now().After(deadline) {
            return -1 , ErrTimeout
        }
        nat.mu.Unlock()
        time.Sleep(time.Millisecond)
        nat.mu.Lock()
    }
    if pos >= nat.tail {  
        return -1 , ErrSealed
    }
    return pos, nil
}


func (nat *NativeLoglet) sealAll() (int64, []byte, error) {
    nat.mu.Lock()
    defer nat.mu.Unlock()

    if nat.sealed {
        return nat.tail, nil, nil  
    }

    need := len(nat.servers)/2 + 1
    count := 0
    var final int64
    for _ , server := range nat.servers {
        pos , _ ,  err := server.log_operations(Seal , 0 , nil)
        if err != nil {
            continue
        }
        count++
        if pos > final {
            final = pos 
        }
    }
    if count < need {
        return -1 , nil , ErrNoMajority  
    }

    for pos := nat.tail; pos < final; pos++ {
        line := []byte{}  
        for _ , server := range nat.servers {
            _ , data , err := server.log_operations(ReadNext , pos , nil)
            if err == nil {
                line = data  
                break
            }
        }
        stored := 0
        for _ , server := range nat.servers {
            _ , _ , err := server.log_operations(Fill , pos , line)
            if err == nil {
                stored++
            }
        }
        if stored < need {
            return -1 , nil , ErrNoMajority  
        }
    }

    nat.sealed = true
    nat.tail = final
    return final , nil , nil
}


func (nat *NativeLoglet) Crash() {
    nat.mu.Lock()
    defer nat.mu.Unlock()
    nat.dead = true
}

func NewNativeLoglet(count int, prefix string) (*NativeLoglet , error) { 
    n := &NativeLoglet{done: map[int64]bool{}}
    for i := 0; i < count; i++ {
        if prefix == "" {
            n.servers = append(n.servers, &notebook{} )
            continue
        }
        note, err := openNotebook(fmt.Sprintf("%s-server%d.log" , prefix , i))
        if err != nil {
            return nil , err
        }
        n.servers = append(n.servers , note)
    }
    return n , nil
}


func (nat *NativeLoglet) recoverState() error {
	var stopped, longest int64
	for _ , server := range nat.servers {
		server.mu.Lock()
		if server.stopped > stopped {
			stopped = server.stopped
		}
		if end := server.pos + int64(len(server.data)); end > longest {
			longest = end
		}
		server.mu.Unlock()
	}
	if longest == 0 && stopped == 0 {
		return nil  
	}
	nat.mu.Lock()
	nat.stopped = stopped
	nat.tail = stopped
	nat.next = stopped
	nat.mu.Unlock()
	_ , _ , err := nat.sealAll() 
	return err
}