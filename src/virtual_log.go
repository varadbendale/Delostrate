func NewVirtualLog() *VirtualLog {
    return &VirtualLog{
        meta: first_meta_store("loglet-1"),
        loglets: map[string]*notebook{"loglet-1": {}},
    }
}

func (virt *VirtualLog) getLoglet(id string, create bool) (*notebook, error) {
    virt.mu.Lock()
    defer virt.mu.Unlock()

    log , ok := virt.loglets[id]
    if !ok {
        if !create {
            return nil , ErrNoLoglet
        }
        log = &notebook{}
        virt.loglets[id] = log
    }
    return log , nil
}

func (virt *VirtualLog) operate(op int, data []byte) (int64, error) {
	for { 
        cfg , _ := virt.meta.Access(0 , nil)  
        last_variable := len(cfg.Segments) - 1
        last_seg := cfg.Segments[last_variable] 
        loglet , err := virt.getLoglet(last_seg.LogletID , false)

        if err != nil {
            return -1 , err
        }
		pos , _ , err := loglet.log_operations(op , 0 , data)
        if err == nil {
            return seg.Start + pos , nil 
        }

		if err != ErrSealed && err != ErrTimeout && err != ErrNoMajority {
            return -1 , err
        }
		tail , _ , err := loglet.log_operations(Seal , 0 , nil)  
        if err != nil {
            return -1 , err
        }

		end_of_last_seg := seg.Start + tail
		newID := "loglet-" + strconv.Itoa(len(cfg.Segments)+1)
        virt.getLoglet(newID , true)

        newSegs := append([]Segment{}, cfg.Segments...)
        newSegs[last_variable].End = end_of_last_seg
        newSegs = append(newSegs, Segment{LogletID: newID, Start: end , End: -1})

		_ , err = virt.meta.Access(cfg.Version, newSegs)
        if err != nil && err != ErrVersionMismatch {
            return -1, err
        }

	}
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