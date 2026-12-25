package main

import (
    "encoding/binary"
    "os"
    "path/filepath"
)

func (state *StateMachine) Snapshot() ([]byte, error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	data := binary.BigEndian.AppendUint64(nil, uint64(state.next))
	add := func(blob []byte) {
		data = binary.BigEndian.AppendUint32(data, uint32(len(blob)))
		data = append(data, blob...)
	}
	for name , tab := range state.catalog {
		var defs []any
		for _ , col := range tab.Columns {
			def := col.Name + " " + col.Type
			if col.IsPrimary {
				def += " PRIMARY KEY"
			}
			defs = append(defs, def)
		}
		blob, err := Encode(CmdCreate , name , defs)
		if err != nil {
			return nil , err
		}
		add(blob)
		for _ , row := range tab.Rows {
			blob , err := Encode(CmdInsert , name , row)
			if err != nil {
				return nil, err
			}
			add(blob)
		}
	}
	return data , nil
}

func (state *StateMachine) Restore(data []byte) error {
	if len(data) < 8 {
		return ErrBadBlob
	}
	next := int64(binary.BigEndian.Uint64(data))
	state.mu.Lock()
	state.catalog = map[string]*Table{}
	state.next = 0
	state.mu.Unlock()
	off := 8
	var i int64
	for off < len(data) {
		if off + 4 > len(data) {
			return ErrBadBlob
		}
		size := int(binary.BigEndian.Uint32(data[off:]))
		off += 4
		if off+size > len(data) {
			return ErrBadBlob
		}
		if err := state.Update_state(i , data[off:off+size]) ; err != nil {
			return err
		}
		i++
		off += size
	}
	state.mu.Lock()
	state.next = next
	state.mu.Unlock()
	return nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	os.MkdirAll(dir, 0o755)
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	file.Close()
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	directory , err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func (db *DB) TakeSnapshot() (int64, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.snapPath == "" {
		return 0 , nil
	}
	tail , err := db.eng.Tail()
	if err != nil {
		return 0 , err
	}
	if err := db.state.CatchUp(db.eng , tail) ; err != nil {
		return 0 , err
	}
	data , err := db.state.Snapshot()
	if err != nil {
		return 0 , err
	}
	if err := writeFileAtomic(db.snapPath , data) ; err != nil {
		return 0 , err
	}
	return tail , nil
}