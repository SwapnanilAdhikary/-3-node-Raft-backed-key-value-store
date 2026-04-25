package raft

import (
	"errors"
	"sync"
)

type KVCommand struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

type KVStateMachine struct {
	mu sync.Mutex
	m  map[string]string
}

func NewKV() *KVStateMachine {
	return &KVStateMachine{m: map[string]string{}}
}

func (k *KVStateMachine) Apply(cmd KVCommand) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	switch cmd.Op {
	case "put":
		k.m[cmd.Key] = cmd.Value
		return nil
	case "del":
		delete(k.m, cmd.Key)
		return nil
	default:
		return errors.New("unknown op")
	}
}

func (k *KVStateMachine) Get(key string) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.m[key]
}

func (k *KVStateMachine) Has(key string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	_, ok := k.m[key]
	return ok
}

