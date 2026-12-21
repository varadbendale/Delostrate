func (state *StateMachine) Update_state(pos int64, blob []byte) error {
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.catalog == nil {
		state.catalog = map[string]*Table{}
	}
	if pos != state.next {
		return ErrOutOfOrder
	}
	state.next++

	op, table, cols, err := Decode(blob)
	if err != nil {
		return err
	}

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
				current_data := strings.Fields(text)
				if len(current_data) < 2 {
					return ErrBadRow
				}
				col := Column{Name: current_data[0], Type: strings.ToUpper(strings.Split(current_data[1], "(")[0])}
				rest := strings.ToUpper(strings.Join(current_data[2:], " "))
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


func (state *StateMachine) CatchUp(loglet *notebook, upTo int64) error {
	for {
		state.mu.Lock()
		pos := state.next
		state.mu.Unlock()

		if pos >= upTo {
			return nil
		}
		_ , blob , err := notebook.log_operations(OpReadNext, pos, nil)
		if err != nil {
			return err 
		}
		state.Update_state(pos , blob) 
	}
}

func (state *StateMachine) Lookup(table string , primary_key any) ([]Column , []any , error) {
	state.mu.Lock()
	defer state.mu.Unlock()

	tab := state.catalog[table]
	if tab == nil {
		return nil , nil , ErrNoTable
	}
	if primary_key == nil {
		return tab.Columns , nil, nil
	}
	data , ok := tab.Rows[primary_key]
	if !ok {
		return tab.Columns , nil , ErrNotFound
	}
	return tab.Columns , data , nil
}