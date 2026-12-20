
package delos

func (note *notebook) Do(op int, pos int64, data []byte) (int64, []byte, error) {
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
