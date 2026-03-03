package godistributedcache

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

const replicationHeader = "X-Replication-Request"

type CacheServer struct {
	Cache *Cache
	// P2P communication field
	peers []string
	mu    sync.Mutex
}

func NewCacheServer(peers []string) *CacheServer {
	return &CacheServer{
		Cache: NewCache(10),
		peers: peers,
	}
}

func (cs *CacheServer) replicateSet(key, value string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	req := struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}{
		Key:   key,
		Value: value,
	}
	data, _ := json.Marshal(req)
	hostname, _ := os.Hostname()
	for _, peer := range cs.peers {
		go func(peer string) {
			cs.displayEvent("REPLICATE->", key, fmt.Sprintf("to %s", peer))
			client := &http.Client{}
			req, err := http.NewRequest("POST", peer+"/set", bytes.NewReader(data))
			if err != nil {
				log.Printf("Failed to create replication request: %v", err)
				cs.displayEvent("REPLICATE_ERR", key, err.Error())
				return
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(replicationHeader, "true")
			_, err = client.Do(req)
			if err != nil {
				log.Printf("Failed to replicate to peer %s: %v", peer, err)
				cs.displayEvent("REPLICATE_ERR", key, err.Error())
				return
			}
			log.Println("replication successful to", peer)
			cs.displayEvent("REPLICATE_OK", key, fmt.Sprintf("to %s (from %s)", peer, hostname))
		}(peer)
	}
}

func (cs *CacheServer) SetHandler(w http.ResponseWriter, r *http.
	Request) {
	var req struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cs.Cache.Set(req.Key, req.Value, 1*time.Hour)
	cs.displayEvent("SET", req.Key, req.Value)
	if r.Header.Get(replicationHeader) == "" {
		go cs.replicateSet(req.Key, req.Value)
	}
	w.WriteHeader(http.StatusOK)
}

func (cs *CacheServer) GetHandler(w http.ResponseWriter, r *http.
	Request) {
	key := r.URL.Query().Get("key")
	value, found := cs.Cache.Get(key)
	if !found {
		cs.displayEvent("GET_MISS", key, "")
		http.NotFound(w, r)
		return
	}
	cs.displayEvent("GET_HIT", key, value)
	json.NewEncoder(w).Encode(map[string]string{"value": value})
}

// displayEvent prints a simple, human-readable event to stdout for easy
// terminal visualization of cache operations and replication activity.
func (cs *CacheServer) displayEvent(action, key, info string) {
	now := time.Now().Format(time.RFC3339)
	hostname, _ := os.Hostname()
	fmt.Printf("[%s] %s | node=%s | key=%s | %s\n", now, action, hostname, key, info)
}
