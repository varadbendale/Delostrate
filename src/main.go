package main

import (
    "bufio"
    "fmt"
    "os"
    "strings"
    "time"
)

 
func Open(dir string) (*System, error) {
	virt, err := NewVirtualLog(dir)
	if err != nil {
		return nil, err
	}

	var eng Engine = NewBaseEngine(virt)
	eng = NewBatchEngine(eng)
	lease := NewLeaseEngine(eng)
	eng = NewSessionEngine(lease)

	snap := ""
	if dir != "" {
		snap = dir + "/snapshot.bin"
	}
	lease.Acquire()

	db, err := NewDB(eng, snap)
	if err != nil {
		return nil, err
	}

	sys := &System{DB: db, virt: virt, lease: lease, stop: make(chan struct{})}
	go sys.background()
	return sys, nil
}

func (s *System) background() {
	renew := time.NewTicker(LeaseDuration / 3)
	snap := time.NewTicker(30 * time.Second)
	defer renew.Stop()
	defer snap.Stop()
	for {
		select {
		case <-renew.C:
			s.lease.Acquire()
		case <-snap.C:
			s.DB.TakeSnapshot()
		case <-s.stop:
			return
		}
	}
}

func (s *System) Close() error {
	close(s.stop)
	_, err := s.DB.TakeSnapshot()
	return err
}

func (s *System) CrashSequencer() error {
	cfg, _ := s.virt.meta.Access(0, nil)
	last := cfg.Segments[len(cfg.Segments)-1]
	loglet, err := s.virt.getLoglet(last.LogletID, false)
	if err != nil {
		return err
	}
	loglet.Crash()
	return nil
}

 
func main() {
	sys, err := Open("data")  
	if err != nil {
		fmt.Println("start failed:", err)
		return
	}
	defer sys.Close()

	fmt.Println("commands:")
	fmt.Println("  create users id INT PRIMARY KEY; name VARCHAR(20)")
	fmt.Println("  insert users 1 alice   |  update users 1 bob")
	fmt.Println("  delete users 1 bob     |  read users 1")
	fmt.Println("  snapshot | crash | quit")

	in := bufio.NewScanner(os.Stdin)
	for fmt.Print("> "); in.Scan(); fmt.Print("> ") {
		f := strings.Fields(in.Text())
		if len(f) == 0 {
			continue
		}
		var err error
		switch f[0] {
		case "create":
			if len(f) < 3 {
				fmt.Println("usage: create <table> <col def>; <col def>")
				continue
			}
			var defs []string
			for _, d := range strings.Split(strings.Join(f[2:], " "), ";") {
				defs = append(defs, strings.TrimSpace(d))
			}
			err = sys.DB.Write(CmdCreate, f[1], defs)  
		case "insert", "update", "delete":
			if len(f) < 3 {
				fmt.Println("usage:", f[0], "<table> <values...>")
				continue
			}
			op := map[string]byte{"insert": CmdInsert, "update": CmdUpdate, "delete": CmdDelete}[f[0]]  
			err = sys.DB.Write(op, f[1], f[2:])
		case "read":
			if len(f) != 3 {
				fmt.Println("usage: read <table> <key>")
				continue
			}
			var row []any
			row, err = sys.DB.Read(f[1], f[2])
			if err == nil {
				fmt.Println(row)
			}
		case "snapshot":
			var pos int64
			pos, err = sys.DB.TakeSnapshot()
			if err == nil {
				fmt.Println("snapshot covers lines before", pos)
			}
		case "crash":
			err = sys.CrashSequencer()
		case "quit":
			return
		default:
			fmt.Println("unknown command")
		}
		if err != nil {
			fmt.Println("error:", err)
		}
	}
}