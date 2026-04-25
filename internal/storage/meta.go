package storage

import (
	"encoding/json"
	"os"
	"path/filepath"

	"raftkv/internal/raft"
)

type FileMetaStore struct {
	path string
}

func NewFileMetaStore(dataDir string) *FileMetaStore {
	return &FileMetaStore{path: filepath.Join(dataDir, "raft-meta.json")}
}

func (s *FileMetaStore) Load() (raft.MetaState, error) {
	b, err := os.ReadFile(s.path)
	if err != nil {
		return raft.MetaState{}, err
	}
	var st raft.MetaState
	if err := json.Unmarshal(b, &st); err != nil {
		return raft.MetaState{}, err
	}
	return st, nil
}

func (s *FileMetaStore) Save(st raft.MetaState) error {
	tmp := s.path + ".tmp"
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

