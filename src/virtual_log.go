package main

import (
    "strconv"
    "time"
)

func NewVirtualLog(dir string) (*VirtualLog , error) {
    metaPath := ""   
    if dir != "" {  
        metaPath = dir + "/meta.json"   
    } 
    meta , err := openMetaStore(metaPath, "loglet-1") 
    if err != nil { 
        return nil , err
    }
    virt := &VirtualLog{ 
        meta: meta,
        loglets: map[string]*NativeLoglet{},
        dir: dir ,
    }
    cfg , _ := meta.Access(0, nil)  
    for _, seg := range cfg.Segments {
        loglet, err := virt.getLoglet(seg.LogletID, true)
        if err != nil {
            return nil, err
        }
        if err := loglet.recoverState(); err != nil {  
            return nil, err  
        }   
    }
    return virt , nil 
}

func (virt *VirtualLog) getLoglet(id string, create bool) (*NativeLoglet, error) { 
    virt.mu.Lock()
    defer virt.mu.Unlock()

    log , ok := virt.loglets[id]
    if !ok {
        if !create {
            return nil, ErrNoLoglet
        }
        var err error
        log , err = NewNativeLoglet(3 , prefixFor(virt.dir , id))  
        if err != nil {
            return nil, err
        }
        virt.loglets[id] = log
    }
    return log , nil
}

func (virt *VirtualLog) operate(op int, data []byte) (int64, error) {
    var lastErr error    
	for try := 0 ; try < MaxRetries ; try++ {   
        cfg , _ := virt.meta.Access(0 , nil)  
        last_variable := len(cfg.Segments) - 1
        last_seg := cfg.Segments[last_variable] 
        loglet , err := virt.getLoglet(last_seg.LogletID , false)

        if err != nil {
            return -1 , err
        }
		pos , _ , err := loglet.log_operations(op , 0 , data)
        if err == nil {
            return last_seg.Start + pos , nil 
        }

		if err != ErrSealed && err != ErrTimeout && err != ErrNoMajority {
            return -1 , err
        }
        lastErr = err
		tail , _ , err := loglet.log_operations(Seal , 0 , nil)  
        if err != nil {
            lastErr = err    
            time.Sleep(RetryWait)  
            continue
        }

		end_of_last_seg := last_seg.Start + tail
		newID := "loglet-" + strconv.Itoa(len(cfg.Segments)+1)
        if _ , err := virt.getLoglet(newID , true); err != nil {
            return -1 , err
        }

        newSegs := append([]Segment{}, cfg.Segments...)
        newSegs[last_variable].End = end_of_last_seg
        newSegs = append(newSegs, Segment{LogletID: newID, Start: end_of_last_seg, End: -1}) 

		_ , err = virt.meta.Access(cfg.Version, newSegs)
        if err != nil && err != ErrVersionMismatch {
            return -1, err
        }
	}
    return -1 , lastErr 
}

func (virt *VirtualLog) Read(pos int64) ([]byte, error) {
    cfg , _ := virt.meta.Access(0, nil)
    seg , err := cfg.Find(pos) 
    if err != nil {
        return nil , err
    }
    loglet , err := virt.getLoglet(seg.LogletID , false)
    if err != nil {
        return nil , err
    }
    _ , data , err := loglet.log_operations(ReadNext , pos-seg.Start , nil )
    return data , err
}


func prefixFor(dir, id string) string { 
    if dir == "" {
        return ""
    }
    return dir + "/" + id
}