func (nat *NativeLoglet) appendLine(data []byte) (int64 , error) {
    nat.mu.Lock()
    if nat.sealed {
        nat.mu.Unlock()
        return -1 , ErrSealed
    }
    pos := nat.next
    nat.next++
    nat.mu.Unlock()

    results := make(chan error, len(nat.servers))
    for _ , note := range nat.servers {
        go func(note *notebook) {
            _ , _ , err := note.log_operations(Append , pos , data)
            results <- err
        }(note)
    }