package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"raftkv/internal/raft"
)

type HTTPClient struct {
	hc *http.Client
}

func NewHTTPClient(timeout time.Duration) *HTTPClient {
	return &HTTPClient{
		hc: &http.Client{Timeout: timeout},
	}
}

func (c *HTTPClient) RequestVote(peerAddr string, req raft.RequestVoteRequest) (raft.RequestVoteResponse, error) {
	var resp raft.RequestVoteResponse
	err := c.postJSON(context.Background(), "http://"+peerAddr+"/raft/request-vote", req, &resp)
	return resp, err
}

func (c *HTTPClient) AppendEntries(peerAddr string, req raft.AppendEntriesRequest) (raft.AppendEntriesResponse, error) {
	var resp raft.AppendEntriesResponse
	err := c.postJSON(context.Background(), "http://"+peerAddr+"/raft/append-entries", req, &resp)
	return resp, err
}

func (c *HTTPClient) postJSON(ctx context.Context, url string, in any, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	r.Header.Set("Content-Type", "application/json")
	res, err := c.hc.Do(r)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	return json.NewDecoder(res.Body).Decode(out)
}

type HandlerNode interface {
	HandleRequestVote(raft.RequestVoteRequest) raft.RequestVoteResponse
	HandleAppendEntries(raft.AppendEntriesRequest) raft.AppendEntriesResponse
}

func NewHTTPHandler(n HandlerNode) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/raft/request-vote", func(w http.ResponseWriter, r *http.Request) {
		var req raft.RequestVoteRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp := n.HandleRequestVote(req)
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("/raft/append-entries", func(w http.ResponseWriter, r *http.Request) {
		var req raft.AppendEntriesRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		resp := n.HandleAppendEntries(req)
		_ = json.NewEncoder(w).Encode(resp)
	})
	return mux
}

