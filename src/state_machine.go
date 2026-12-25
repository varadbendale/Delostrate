package main

import (
    "errors"
    "strings"
)

func (state *StateMachine) Update_state(pos int64, blob []byte) error {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.catalog == nil {
		state.catalog = map[string]*Table{}
	}
	if pos != state.next {
		return ErrOutOfOrder
	}
 	if len(blob) == 0 { 
        state.next++
        return nil
    }
	op, table, cols, err := Decode(blob)
	if err != nil {
		return err
	}
	state.next++

	switch op {
		case CmdCreate :
			if state.catalog[table] != nil {
				return ErrDuplicate
			}
			current_data := &Table{primary_key: -1, Rows: map[any][]any{}}

			for i, column := range cols {
				text, is_it_string := column.(string)
				if !is_it_string {
					return ErrBadRow
				}
				words := strings.Fields(text)
				if len(words) < 2 {
					return ErrBadRow
				}
				col := Column{Name: words[0], Type: strings.ToUpper(strings.Split(words[1], "(")[0])}
				rest := strings.ToUpper(strings.Join(words[2:], " "))
				if strings.Contains(rest, "PRIMARY") {
					col.IsPrimary = true
					current_data.primary_key = i
				}
				current_data.Columns = append(current_data.Columns, col)
			}

			if current_data.primary_key == -1 {
				return ErrNoPrimary
			}
			state.catalog[table] = current_data
			return nil

		case CmdInsert:
			current_data := state.catalog[table]
			if current_data == nil {
				return ErrNoTable
			}
			if len(cols) != len(current_data.Columns) {
				return ErrBadRow
			}
			key := cols[current_data.primary_key]
			_ , exists := current_data.Rows[key]
			if exists {
				return ErrDuplicate
			}
			current_data.Rows[key] = cols

		case CmdUpdate:
			current_data := state.catalog[table]
			if current_data == nil {
				return ErrNoTable
			}
			if len(cols) != len(current_data.Columns) {
				return ErrBadRow
			}
			key := cols[current_data.primary_key]
			_, exists := current_data.Rows[key]
			if !exists {
				return ErrNotFound
			}
			current_data.Rows[key] = cols

		case CmdDelete:
			current_data := state.catalog[table]
			if current_data == nil {
				return ErrNoTable
			}
			if len(cols) != len(current_data.Columns) {
				return ErrBadRow
			}
			key := cols[current_data.primary_key]
			_ , exists := current_data.Rows[key]
			if !exists {
				return ErrNotFound
			}
			delete(current_data.Rows , key)

		default:
			return ErrBadCmd
	}

	return nil
}


func (state *StateMachine) CatchUp(eng Engine, upTo int64) error {  
    for {
        state.mu.Lock()
        pos := state.next
        state.mu.Unlock()

        if pos >= upTo {
            return nil
        }
        blob, err := eng.Read(pos)  
        if err != nil {
            return err
        }
        err = state.Update_state(pos, blob)
        if errors.Is(err, ErrBadBlob) || errors.Is(err, ErrOutOfOrder) {
            return err
        }
    }
}


func (state *StateMachine) Lookup(table string, primary_key any) ([]Column, []any, error) {
    state.mu.Lock()
    defer state.mu.Unlock()

    tab := state.catalog[table]
    if tab == nil {
        return nil , nil , ErrNoTable
    }
    columns := append([]Column{} , tab.Columns...)  
    if primary_key == nil {
        return columns , nil , nil
    }
    data, ok := tab.Rows[primary_key]
    if !ok {
        return columns , nil, ErrNotFound
    }
    return columns, append([]any{} , data...) , nil 
}