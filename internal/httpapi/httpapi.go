package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"raftkv/internal/raft"
)

type Node interface {
	Status() raft.Status
	Get(key string) (string, bool, error)
	Propose(cmd raft.KVCommand) error
	LeaderHint() (leaderID, leaderAPI string)
}

func NewHandler(n Node) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(n.Status())
	})

	mux.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		if key == "" || strings.Contains(key, "/") {
			http.Error(w, "bad key", http.StatusBadRequest)
			return
		}

		switch r.Method {
		case http.MethodGet:
			val, found, err := n.Get(key)
			if err != nil {
				writeLeaderRedirect(w, r, n, err)
				return
			}
			if !found {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]any{"found": false})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"found": true, "value": val})
		case http.MethodPut:
			var body struct {
				Value string `json:"value"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			err := n.Propose(raft.KVCommand{Op: "put", Key: key, Value: body.Value})
			if err != nil {
				writeLeaderRedirect(w, r, n, err)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case http.MethodDelete:
			err := n.Propose(raft.KVCommand{Op: "del", Key: key})
			if err != nil {
				writeLeaderRedirect(w, r, n, err)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	return mux
}

func writeLeaderRedirect(w http.ResponseWriter, r *http.Request, n Node, err error) {
	if !errors.Is(err, raft.ErrNotLeader) {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	leaderID, leaderAPI := n.LeaderHint()
	if leaderID != "" {
		w.Header().Set("X-Raft-Leader-Id", leaderID)
	}
	if leaderAPI != "" {
		w.Header().Set("X-Raft-Leader-Api", leaderAPI)
		if r.URL != nil {
			http.Redirect(w, r, "http://"+leaderAPI+r.URL.Path, http.StatusTemporaryRedirect)
			return
		}
	}
	http.Error(w, "not leader", http.StatusServiceUnavailable)
}

