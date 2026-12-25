package main

import (
    "encoding/json"
    "errors"
    "os"
    "path/filepath"
)

func (meta *MetaStore) Access(version_read int64, data_to_put []Segment) (Config, error) {
    meta.mu.Lock()
    defer meta.mu.Unlock()

    var err error
    if data_to_put != nil {
        old := meta.cfg.Segments
        if meta.cfg.Version != version_read {
            err = ErrVersionMismatch
        } else {
            ok := false  
            if len(data_to_put) >= len(old) && data_to_put[0].Start == 0 {
                ok = true
            }
            last := false  
            for i , seg := range data_to_put {
                if i == len(data_to_put)-1 {
                    last = true
                }

                if i > 0 && seg.Start != data_to_put[i-1].End {
                    ok = false
                }

                if last && seg.End != -1 {
                    ok = false
                }

                if last == false && seg.End < seg.Start {  
                    ok = false
                }

                if i < len(old) {
                    if seg.LogletID != old[i].LogletID || seg.Start != old[i].Start {
                        ok = false
                    }
                    if old[i].End != -1 && seg.End != old[i].End {
                        ok = false
                    }
                }
            }
            if ok == false {
                err = ErrBadChain
            } else {
                newCfg := Config{
                    Version:  version_read + 1 ,
                    Segments: append([]Segment{} , data_to_put...) ,
                }
                if saveErr := meta.save(newCfg) ; saveErr != nil {
                    err = saveErr
                } else {
                    meta.cfg = newCfg
                }
            }
        }
    }

    segs := append([]Segment{}, meta.cfg.Segments...)
    return Config{Version: meta.cfg.Version, Segments: segs}, err
}
func first_meta_store( id string) *MetaStore {
	return &MetaStore{
		cfg: Config{
			Version: 1 ,
			Segments: []Segment{{LogletID: id , Start: 0 ,  End: -1}} ,
		},
	}
}

func (cfg Config) Find(pos int64) (Segment , error) {
	for _ , seg := range cfg.Segments {
		if pos >= seg.Start && (seg.End == -1 || pos < seg.End) {
			return seg , nil
		}
	}
	return Segment{} , ErrNoSegment
}

func (meta *MetaStore) save(cfg Config) error {
	if meta.path == "" {
		return nil
	}
	data , err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	dir := filepath.Dir(meta.path)
	os.MkdirAll(dir, 0o755)
	tmp := meta.path + ".tmp"
	file , err := os.OpenFile(tmp ,  os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _ , err := file.Write(data) ; err != nil {
		file.Close()
		return err
	}
	if err := file.Sync() ; err != nil {
		file.Close()
		return err
	}
	file.Close()
	if err := os.Rename(tmp , meta.path); err != nil {
		return err
	}
	directory , err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func openMetaStore(path string , firstID string) (*MetaStore, error) {
	meta := &MetaStore{path: path}
	if path != "" {
		data, err := os.ReadFile(path)
		if err == nil {
			if err := json.Unmarshal(data, &meta.cfg); err != nil {
				return nil , err
			}
			if len(meta.cfg.Segments) == 0 {
				return nil, ErrBadChain
			}
			return meta , nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil , err
		}
	}
	meta.cfg = Config{Version: 1, Segments: []Segment{{LogletID: firstID, Start: 0, End: -1}}}
	if err := meta.save(meta.cfg); err != nil {
		return nil, err
	}
	return meta , nil
}