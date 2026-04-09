// Command kvstore-gateway is an HTTP/JSON → gRPC proxy for the KV store.
//
// It lets any HTTP client (curl, browser, Postman) talk to the cluster without
// needing a gRPC client or protobuf definitions.
//
// Usage:
//
//	kvstore-gateway --http-addr=:8080 --grpc-addr=localhost:7001
//
// # API
//
//	GET    /keys/{key}                      → Get a key
//	PUT    /keys/{key}                      → Set a key (body: {"value":"…","ttl_seconds":0})
//	DELETE /keys/{key}                      → Delete a key
//	GET    /keys?prefix=user:&limit=100     → List keys by prefix
//	GET    /health                          → Node info
//
// # Design decision: manual handlers vs grpc-gateway
//
// grpc-gateway auto-generates HTTP handlers from proto annotations. It is the
// standard approach in production (used by Google Cloud APIs). We chose manual
// handlers here because:
//  1. Zero proto changes — proto annotations couple the HTTP API to the proto.
//  2. Full control over request/response shapes — we use plain string values
//     instead of base64, which is friendlier for curl and browser clients.
//  3. Transparent — every line of HTTP handling is explicit and explainable.
//
// For a production system with many RPCs, grpc-gateway would be the right
// call — it scales better. For a focused portfolio project, manual is fine.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	kvstorev1 "github.com/SaikrishnanShankar/distributed-kv-store/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	httpAddr := flag.String("http-addr", ":8080",          "HTTP listen address")
	grpcAddr := flag.String("grpc-addr", "localhost:7001", "upstream gRPC server address")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lshortfile)

	conn, err := grpc.NewClient(*grpcAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("dial gRPC %s: %v", *grpcAddr, err)
	}
	defer conn.Close()

	gw := &gateway{
		client:   kvstorev1.NewKVStoreServiceClient(conn),
		internal: kvstorev1.NewInternalServiceClient(conn),
	}

	// Go 1.22 enhanced ServeMux: method + path pattern in one string.
	// {key} is a path parameter retrieved via r.PathValue("key").
	mux := http.NewServeMux()
	mux.HandleFunc("GET /keys/{key}",    gw.getKey)
	mux.HandleFunc("PUT /keys/{key}",    gw.putKey)
	mux.HandleFunc("DELETE /keys/{key}", gw.deleteKey)
	mux.HandleFunc("GET /keys",          gw.listKeys)
	mux.HandleFunc("GET /health",        gw.health)

	handler := loggingMiddleware(corsMiddleware(mux))

	log.Printf("[info] gateway listening on %s → gRPC %s", *httpAddr, *grpcAddr)
	if err := http.ListenAndServe(*httpAddr, handler); err != nil {
		log.Fatalf("http serve: %v", err)
	}
}

// gateway holds gRPC clients to the upstream KV store node.
type gateway struct {
	client   kvstorev1.KVStoreServiceClient
	internal kvstorev1.InternalServiceClient
}

// ── Handlers ──────────────────────────────────────────────────────────────────

// GET /keys/{key}
func (gw *gateway) getKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	resp, err := gw.client.Get(ctx, &kvstorev1.GetRequest{Key: key})
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if !resp.Found {
		writeError(w, http.StatusNotFound, "key not found")
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"key":       resp.Key,
		"value":     string(resp.Value), // bytes → string for human-friendly API
		"served_by": resp.ServedBy,
	})
}

// PUT /keys/{key}
// Body: {"value": "hello", "ttl_seconds": 60}
func (gw *gateway) putKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	var body struct {
		Value      string `json:"value"`
		TTLSeconds int64  `json:"ttl_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	resp, err := gw.client.Put(ctx, &kvstorev1.PutRequest{
		Key:        key,
		Value:      []byte(body.Value),
		TtlSeconds: body.TTLSeconds,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"success":       resp.Success,
		"primary_node":  resp.PrimaryNode,
		"replica_nodes": resp.ReplicaNodes,
	})
}

// DELETE /keys/{key}
func (gw *gateway) deleteKey(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	resp, err := gw.client.Delete(ctx, &kvstorev1.DeleteRequest{Key: key})
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"deleted": resp.Deleted,
	})
}

// GET /keys?prefix=user:&limit=50
func (gw *gateway) listKeys(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	limit  := int32(100)
	if l := r.URL.Query().Get("limit"); l != "" {
		if n, err := strconv.Atoi(l); err == nil && n > 0 {
			limit = int32(n)
		}
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	resp, err := gw.client.List(ctx, &kvstorev1.ListRequest{
		Prefix: prefix,
		Limit:  limit,
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	keys := resp.Keys
	if keys == nil {
		keys = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"keys":        keys,
		"count":       len(keys),
		"next_cursor": resp.NextCursor,
	})
}

// GET /health
func (gw *gateway) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	resp, err := gw.internal.NodeInfo(ctx, &kvstorev1.NodeInfoRequest{})
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"node_id":   resp.NodeId,
		"address":   resp.Address,
		"status":    resp.Status,
		"key_count": resp.KeyCount,
	})
}

// ── Middleware ────────────────────────────────────────────────────────────────

// loggingMiddleware logs every request: method, path, status, duration.
func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &responseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)
		log.Printf("[http] %s %s %d %s", r.Method, r.URL.Path, rw.status, time.Since(start))
	})
}

// corsMiddleware adds permissive CORS headers so browser clients work.
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// responseWriter wraps http.ResponseWriter to capture the status code.
type responseWriter struct {
	http.ResponseWriter
	status int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.status = code
	rw.ResponseWriter.WriteHeader(code)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{
		"error": strings.TrimSpace(msg),
	})
}
