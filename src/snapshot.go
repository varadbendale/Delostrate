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

