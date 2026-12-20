package delos

func (note *notebook) log_operations(op int, pos int64, data []byte) (int64, []byte, error) {
	note.mu.Lock()
	defer note.mu.Unlock()
	tail := note.pos + int64(len(note.data))

	switch op {
		case Append:
			if note.sealed {
				return -1, nil, ErrSealed
			}
			note.data = append(note.data, data)
			return tail, nil, nil
		case CheckTail:
			return tail, nil, nil
		case ReadNext:
			if pos < note.stopped {
				return -1, nil, ErrTrimmed
			}
			if pos >= tail {
				return -1, nil, ErrNotWritten
			}
			return pos, note.data[pos-note.pos], nil
		case PrefixTrim:
			if pos > note.stopped {
				note.stopped = pos
			}
			return note.stopped ,  nil , nil
		case Seal:
			note.sealed = true
			return tail , nil , nil
		}

	return -1, nil, ErrBadOp
}




func Encode(op byte, table string, cols []any) ([]byte, error) {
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
				if pos+8 > len(data) {
					return 0, "", nil, ErrBadBlob
				}
				value := int64(binary.BigEndian.Uint64(data[pos:]))
				cols = append(cols, value)
				pos += 8

			case TypeString:
				if pos+4 > len(data) {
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
