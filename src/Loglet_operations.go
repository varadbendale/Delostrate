package main

import (
    "encoding/binary"
    "errors"
    "io"
    "os"
    "path/filepath"
    "strconv"
)

func (note *notebook) log_operations(op int, pos int64, data []byte) (int64, []byte, error) {
	note.mu.Lock()
	defer note.mu.Unlock()
	if note.broken && op != Seal {
		return -1, nil, ErrTimeout
	}
	tail := note.pos + int64(len(note.data))

	switch op {

		case Append:
			if note.sealed {
				return -1 , nil , ErrSealed
			}
			if len(data) > MaxLineSize {
				return -1 , nil , ErrTooBig
			}
			if err := note.save(Append , tail , data); err != nil {
				return -1 , nil , err
			}
			note.data = append(note.data, data)
			return tail , nil , nil

		case CheckTail:
			return tail, nil, nil

		case ReadNext:
			if pos < note.stopped {
				return -1, nil, ErrTrimmed
			}
			if pos >= tail {
				return -1, nil, ErrNotWritten
			}
			if note.data[pos-note.pos] == nil {
				return -1, nil, ErrNotWritten
			}
			return pos , note.data[pos-note.pos] , nil

		case Seal:
			if !note.sealed {
				if err := note.save(Seal, 0, nil) ; err != nil {
					return -1 , nil , err
				}
				note.sealed = true
			}
			return tail , nil , nil

		case Write:
			if note.sealed {
				return -1, nil, ErrSealed
			}
			if len(data) > MaxLineSize {
				return -1, nil, ErrTooBig
			}
			if pos < note.pos {
				return -1, nil, ErrTrimmed
			}
			if pos < tail && note.data[pos-note.pos] != nil {
				if string(note.data[pos-note.pos]) == string(data) {
					return pos, nil, nil
				}
				return -1, nil, ErrDuplicate
			}
			if err := note.save(Write, pos, data); err != nil {
				return -1, nil, err
			}
			for note.pos+int64(len(note.data)) <= pos {
				note.data = append(note.data, nil)
			}
			note.data[pos-note.pos] = data
			return pos, nil, nil

		case Fill:
			if pos < note.pos {
				return -1, nil, ErrTrimmed
			}
			if pos < tail && note.data[pos-note.pos] != nil {
				return pos, nil, nil
			}
			if err := note.save(Fill, pos, data); err != nil {
				return -1, nil, err
			}
			for note.pos+int64(len(note.data)) <= pos {
				note.data = append(note.data, nil)
			}
			note.data[pos-note.pos] = data
			return pos, nil, nil

		case PrefixTrim:
			if pos > tail {
				pos = tail
			}
			if pos > note.stopped {
				if err := note.save(PrefixTrim , pos , nil) ; err != nil {
					return -1, nil, err
				}
				note.data = append([][]byte{} , note.data[pos-note.pos:]...)
				note.pos = pos
				note.stopped = pos
			}
			return note.stopped, nil, nil
	}

	return -1, nil, ErrBadOp
}

func Encode(op byte, table string, cols []any) ([]byte, error) {
	if len(table) > 65535 || len(cols) > 65535 {
		return nil, ErrTooBig
	}
	data := []byte{op}
	data = binary.BigEndian.AppendUint16(data, uint16(len(table)))
	data = append(data, table...)
	data = binary.BigEndian.AppendUint16(data, uint16(len(cols)))

	for _, col := range cols {
		switch value := col.(type) {
		case int64:
			data = append(data, TypeInt)
			data = binary.BigEndian.AppendUint64(data, uint64(value))

		case string:
			data = append(data, TypeString)
			data = binary.BigEndian.AppendUint32(data, uint32(len(value)))
			data = append(data, value...)

		default:
			return nil, ErrBadType
		}
	}
	return data, nil
}

func Decode(data []byte) (byte, string, []any, error) {
	if len(data) < 3 {
		return 0, "", nil, ErrBadBlob
	}

	op := data[0]
	pos := 1
	tableSize := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2

	if pos + tableSize + 2 > len(data) {
		return 0, "", nil, ErrBadBlob
	}

	table := string(data[pos : pos+tableSize])
	pos += tableSize
	colCount := int(binary.BigEndian.Uint16(data[pos:]))
	pos += 2
	cols := make([]any, 0, colCount)

	for i := 0 ; i < colCount ; i++ {
		if pos >= len(data) {
			return 0, "", nil, ErrBadBlob
		}
		colType := data[pos]
		pos++

		switch colType {
			case TypeInt:
				if pos + 8 > len(data) {
					return 0, "", nil, ErrBadBlob
				}
				value := int64(binary.BigEndian.Uint64(data[pos:]))
				cols = append(cols, value)
				pos += 8

			case TypeString:
				if pos + 4 > len(data) {
					return 0, "", nil, ErrBadBlob
				}
				size := int(binary.BigEndian.Uint32(data[pos:]))
				pos += 4
				if pos+size > len(data) {
					return 0, "", nil, ErrBadBlob
				}
				value := string(data[pos : pos+size])
				cols = append(cols, value)
				pos += size

			default:
				return 0, "", nil, ErrBadBlob
		}
	}

	return op, table, cols, nil
}

func ToCol(colType string , text string) (any , error) {
	if colType == "INT" || colType == "BIGINT" || colType == "SMALLINT" || colType == "TINYINT" {
		number, err := strconv.ParseInt(text , 10 , 64)
		if err != nil {
			return nil , ErrBadRow
		}
		return number , nil
	}
	return text , nil
}

func (db *DB) Write(op byte, table string, data []string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	var exists  = false
	if op < CmdInsert || op > CmdCreate {
		return ErrBadCmd
	}
	tail, err := db.eng.Tail()
	if err != nil {
		return err
	}
	err = db.state.CatchUp(db.eng, tail)
	if err != nil {
		return err
	}
	cols := []any{}
	columns , _ , err := db.state.Lookup(table, nil)

	if op == CmdCreate {
		if err == nil {
			return ErrDuplicate
		}
		for _ , dat := range data {
			cols = append(cols , dat)
		}
	} else {
		if err != nil {
			return err
		}
		if len(data) != len(columns) {
			return ErrBadRow
		}
		var primary_key any
		for i , dat := range data {
			column , err := ToCol( columns[i].Type, dat )
			if err != nil {
				return err
			}
			cols = append(cols, column)
			if columns[i].IsPrimary {
				primary_key = column
			}
		}
		if primary_key == nil {
			return ErrNoPrimary
		}
		_ , _ , err = db.state.Lookup(table , primary_key)
		if err == nil {
			exists = true
		}
		if op == CmdInsert && exists {
			return ErrDuplicate
		}
		if op != CmdInsert && !exists {
			return ErrNotFound
		}
	}
	blob , err := Encode(op , table , cols)
	if err != nil {
		return err
	}
	pos, err := db.eng.Propose(blob)
	if err != nil {
		return err
	}
	// apply our own line and report if the state machine rejected it
	if err = db.state.CatchUp(db.eng, pos); err != nil {
		return err
	}
	line, err := db.eng.Read(pos)
	if err != nil {
		return err
	}
	return db.state.Update_state(pos, line)
}

func (db *DB) Read(table string, key string) ([]any, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	tail, err := db.eng.Tail()
	if err != nil {
		return nil, err
	}

	err = db.state.CatchUp(db.eng , tail)
	if err != nil {
		return nil , err
	}

	columns , _ , err := db.state.Lookup(table , nil)
	if err != nil {
		return nil , err
	}

	var priamry_key any
	for i , column := range columns {
		if column.IsPrimary {
			priamry_key , err = ToCol(columns[i].Type, key)
			if err != nil {
				return nil , err
			}
		}
	}

	_ , row , err := db.state.Lookup(table , priamry_key)
	if err != nil {
		return nil , err
	}
	return row, nil
}

func NewDB(eng Engine , snapPath string) (*DB, error) {
	db := &DB{eng : eng , state : &StateMachine{} , snapPath : snapPath}
	if snapPath != "" {
		data , err := os.ReadFile(snapPath)
		if err == nil {
			err := db.state.Restore(data)
			if err != nil {
				return nil , err
			}
		} else if !errors.Is(err , os.ErrNotExist) {
			return nil , err
		}
	}
	tail, err := eng.Tail()
	if err != nil {
		return nil, err
	}
	if err := db.state.CatchUp(eng, tail); err != nil {
		return nil , err
	}
	return db , nil
}

func (note *notebook) save(op int , pos int64 , data []byte) error {
    if note.file == nil {
        return nil
    }
    rec := []byte{byte(op)}
    rec = binary.BigEndian.AppendUint64(rec , uint64(pos))
    rec = binary.BigEndian.AppendUint32(rec , uint32(len(data)))
    rec = append(rec , data...)
    if _, err := note.file.Write(rec); err != nil {
        note.broken = true
        return err
    }
    if err := note.file.Sync(); err != nil {
        note.broken = true
        return err
    }
    return nil
}

func openNotebook(path string) (*notebook, error) {
    os.MkdirAll(filepath.Dir(path) , 0o755)
    file , err := os.OpenFile(path , os.O_RDWR | os.O_CREATE | os.O_APPEND , 0o644)
    if err != nil {
        return nil , err
    }
    all , err := io.ReadAll(file)
    if err != nil {
        return nil , err
    }

    note := &notebook{}
    off := 0
    for off + 13 <= len(all) {
        op := int(all[off])
        pos := int64(binary.BigEndian.Uint64(all[off+1:]))
        size := int(binary.BigEndian.Uint32(all[off+9:]))
        if off + 13 + size > len(all) {
            break
        }
        if _, _, err := note.log_operations(op, pos, all[off+13:off+13+size]); err != nil {
            return nil, err
        }
        off += 13 + size
    }
    if err := file.Truncate(int64(off)); err != nil {
        return nil, err
    }
    note.file = file
    return note , nil
}