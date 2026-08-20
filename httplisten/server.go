package httplisten

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/Bz-Lxt/minikafka/broker"
	"github.com/Bz-Lxt/minikafka/logger"
)

type Server struct {
	b         *broker.Broker
	staticDir string
	started   time.Time
}

func New(b *broker.Broker, staticDir string) *Server {
	return &Server{b: b, staticDir: staticDir, started: time.Now()}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("GET /api/v1/metrics", s.metrics)
	mux.HandleFunc("GET /api/v1/topics", s.listTopics)
	mux.HandleFunc("POST /api/v1/topics", s.createTopic)
	mux.HandleFunc("GET /api/v1/topics/{name}", s.topicDetail)
	mux.HandleFunc("GET /api/v1/topics/{name}/messages", s.messages)
	mux.HandleFunc("POST /api/v1/produce", s.produce)
	mux.HandleFunc("POST /api/v1/produce/batch", s.produceBatch)
	mux.HandleFunc("POST /api/v1/consume", s.consume)
	mux.HandleFunc("GET /api/v1/groups", s.listGroups)
	mux.HandleFunc("GET /api/v1/groups/{group}", s.groupDetail)
	mux.HandleFunc("POST /api/v1/groups/{group}/commit", s.commit)
	mux.HandleFunc("POST /api/v1/groups/{group}/reset", s.reset)
	mux.HandleFunc("/", s.spa)
	return withConn(s.b, withLog(mux))
}

func withConn(b *broker.Broker, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b.IncConn()
		defer b.DecConn()
		next.ServeHTTP(w, r)
	})
}

func withLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		logger.L().Debug("http", "method", r.Method, "path", r.URL.Path, "ms", time.Since(start).Milliseconds())
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeData(w http.ResponseWriter, status int, data any) {
	writeJSON(w, status, map[string]any{"data": data})
}

type apiErr struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

func writeErr(w http.ResponseWriter, status int, code, msg string, details any) {
	writeJSON(w, status, map[string]any{"error": apiErr{Code: code, Message: msg, Details: details}})
}

func mapErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrNotFound):
		writeErr(w, 404, "not_found", err.Error(), nil)
	case errors.Is(err, broker.ErrAlreadyExists):
		writeErr(w, 409, "already_exists", err.Error(), nil)
	case errors.Is(err, broker.ErrInvalid):
		writeErr(w, 422, "validation_error", err.Error(), nil)
	default:
		logger.L().Error("internal", "err", err)
		writeErr(w, 500, "internal_error", "internal error", nil)
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(io.LimitReader(r.Body, 8<<20))
	if err := dec.Decode(dst); err != nil {
		writeErr(w, 400, "invalid_json", "请求体不是合法 JSON", nil)
		return false
	}
	return true
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]any{"status": "ok", "uptime_sec": int64(time.Since(s.started).Seconds())})
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	writeData(w, 200, s.b.Snapshot())
}

func (s *Server) listTopics(w http.ResponseWriter, _ *http.Request) {
	writeData(w, 200, s.b.ListTopics())
}

func (s *Server) createTopic(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Name       string `json:"name"`
		Partitions int    `json:"partitions"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	var details []map[string]string
	if req.Name == "" {
		details = append(details, map[string]string{"field": "name", "message": "必填"})
	}
	if req.Partitions == 0 {
		req.Partitions = 1
	}
	if req.Partitions < 1 || req.Partitions > 16 {
		details = append(details, map[string]string{"field": "partitions", "message": "须为 1–16"})
	}
	if len(details) > 0 {
		writeErr(w, 422, "validation_error", "字段校验失败", details)
		return
	}
	t, err := s.b.CreateTopic(req.Name, req.Partitions)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 201, map[string]any{
		"name": t.Name, "partitions": t.PartitionCount(), "created_at": t.CreatedAtText(),
	})
}

func (s *Server) topicDetail(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	n, parts, err := s.b.TopicDetail(name)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 200, map[string]any{"name": n, "partitions": parts})
}

func (s *Server) messages(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	p, _ := strconv.Atoi(r.URL.Query().Get("partition"))
	off, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	msgs, next, err := s.b.ReadMessages(name, p, off, limit)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 200, map[string]any{"messages": msgs, "next_offset": next})
}

func (s *Server) produce(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic     string `json:"topic"`
		Key       string `json:"key"`
		Value     string `json:"value"`
		Partition *int   `json:"partition"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Topic == "" {
		writeErr(w, 422, "validation_error", "topic 必填", []map[string]string{{"field": "topic", "message": "必填"}})
		return
	}
	msg, err := s.b.Produce(req.Topic, req.Key, req.Value, req.Partition)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 201, msg)
}

func (s *Server) produceBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic    string `json:"topic"`
		Messages []struct {
			Key   string `json:"key"`
			Value string `json:"value"`
		} `json:"messages"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Topic == "" || len(req.Messages) == 0 {
		writeErr(w, 422, "validation_error", "topic 与 messages 必填", nil)
		return
	}
	if len(req.Messages) > 10000 {
		writeErr(w, 422, "validation_error", "单批最多 10000 条", nil)
		return
	}
	pairs := make([][2]string, len(req.Messages))
	for i, m := range req.Messages {
		pairs[i] = [2]string{m.Key, m.Value}
	}
	msgs, err := s.b.ProduceBatch(req.Topic, pairs)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 201, map[string]any{"count": len(msgs), "messages": msgs})
}

func (s *Server) consume(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Topic       string `json:"topic"`
		Group       string `json:"group"`
		ClientID    string `json:"client_id"`
		MaxMessages int    `json:"max_messages"`
		AutoCommit  bool   `json:"auto_commit"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Topic == "" || req.Group == "" {
		writeErr(w, 422, "validation_error", "topic 与 group 必填", nil)
		return
	}
	assigned, msgs, err := s.b.Consume(req.Topic, req.Group, req.ClientID, req.MaxMessages, req.AutoCommit)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 200, map[string]any{"assignments": assigned, "messages": msgs})
}

func (s *Server) listGroups(w http.ResponseWriter, _ *http.Request) {
	writeData(w, 200, s.b.ListGroups())
}

func (s *Server) groupDetail(w http.ResponseWriter, r *http.Request) {
	g := r.PathValue("group")
	parts, err := s.b.GroupDetail(g)
	if err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 200, map[string]any{"group": g, "members": s.b.GroupMembers(g), "partitions": parts})
}

func (s *Server) commit(w http.ResponseWriter, r *http.Request) {
	g := r.PathValue("group")
	var req struct {
		Topic     string `json:"topic"`
		Partition int    `json:"partition"`
		Offset    int64  `json:"offset"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Topic == "" {
		writeErr(w, 422, "validation_error", "topic 必填", nil)
		return
	}
	if err := s.b.Commit(g, req.Topic, req.Partition, req.Offset); err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 200, map[string]any{"ok": true})
}

func (s *Server) reset(w http.ResponseWriter, r *http.Request) {
	g := r.PathValue("group")
	var req struct {
		Topic string `json:"topic"`
		To    string `json:"to"`
	}
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Topic == "" || (req.To != "earliest" && req.To != "latest") {
		writeErr(w, 422, "validation_error", "topic 必填且 to 须为 earliest|latest", nil)
		return
	}
	if err := s.b.Reset(g, req.Topic, req.To); err != nil {
		mapErr(w, err)
		return
	}
	writeData(w, 200, map[string]any{"ok": true})
}

func (s *Server) spa(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/") {
		writeErr(w, 404, "not_found", "unknown endpoint", nil)
		return
	}
	if s.staticDir == "" {
		writeJSON(w, 200, map[string]any{"service": "minikafka", "ui": "not mounted"})
		return
	}
	p := path.Clean(r.URL.Path)
	if p == "/" {
		p = "/index.html"
	}
	full := path.Join(s.staticDir, p)
	if _, err := os.Stat(full); err == nil {
		http.ServeFile(w, r, full)
		return
	}
	index := path.Join(s.staticDir, "index.html")
	if _, err := os.Stat(index); errors.Is(err, fs.ErrNotExist) {
		writeJSON(w, 200, map[string]any{"service": "minikafka", "ui": "index missing"})
		return
	}
	http.ServeFile(w, r, index)
}
