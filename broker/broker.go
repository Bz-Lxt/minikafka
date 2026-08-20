package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	clock "github.com/Bz-Lxt/minikafka/beijing"
	config "github.com/Bz-Lxt/minikafka/settings"
	"github.com/Bz-Lxt/minikafka/logger"
	"github.com/Bz-Lxt/minikafka/offset"
	"github.com/Bz-Lxt/minikafka/wal"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrAlreadyExists = errors.New("already exists")
	ErrInvalid       = errors.New("invalid")
)

var nameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)

type Broker struct {
	cfg     config.Config
	mu      sync.RWMutex
	topics  map[string]*Topic
	groups  *groupHub
	offsets *offset.Store
	metrics *Metrics
	started time.Time
	conns   atomic.Int64
}

type Topic struct {
	Name      string
	CreatedAt int64
	parts     []*Partition
	rr        atomic.Uint64
}

type Partition struct {
	ID  int
	log *wal.Log
}

type Message struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Timestamp string `json:"timestamp"`
}

func Open(cfg config.Config) (*Broker, error) {
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	off, err := offset.Open(filepath.Join(cfg.DataDir, "offsets"))
	if err != nil {
		return nil, err
	}
	b := &Broker{
		cfg:     cfg,
		topics:  map[string]*Topic{},
		groups:  newGroupHub(),
		offsets: off,
		metrics: newMetrics(),
		started: clock.Now(),
	}
	if err := b.loadTopics(); err != nil {
		return nil, err
	}
	return b, nil
}

type topicMeta struct {
	Partitions int   `json:"partitions"`
	CreatedAt  int64 `json:"created_at"`
}

func (b *Broker) loadTopics() error {
	root := filepath.Join(b.cfg.DataDir, "topics")
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	ents, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(root, e.Name(), "meta.json"))
		if err != nil {
			continue
		}
		var meta topicMeta
		if err := json.Unmarshal(raw, &meta); err != nil {
			return fmt.Errorf("topic %s meta: %w", e.Name(), err)
		}
		if meta.Partitions < 1 || meta.Partitions > 16 {
			return fmt.Errorf("topic %s invalid partition count", e.Name())
		}
		t := &Topic{Name: e.Name(), CreatedAt: meta.CreatedAt, parts: make([]*Partition, meta.Partitions)}
		for i := 0; i < meta.Partitions; i++ {
			lg, err := wal.Open(wal.Options{
				Dir:                filepath.Join(root, e.Name(), fmt.Sprintf("p-%d", i)),
				SegmentMaxBytes:    b.cfg.SegmentMaxBytes,
				IndexIntervalBytes: b.cfg.IndexIntervalBytes,
				SyncMode:           wal.SyncMode(b.cfg.SyncMode),
				SyncInterval:       time.Duration(b.cfg.SyncIntervalMS) * time.Millisecond,
			})
			if err != nil {
				return err
			}
			t.parts[i] = &Partition{ID: i, log: lg}
		}
		b.topics[e.Name()] = t
		logger.L().Info("recovered topic", "name", e.Name(), "partitions", meta.Partitions)
	}
	return nil
}

func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, t := range b.topics {
		for _, p := range t.parts {
			_ = p.log.Close()
		}
	}
	return nil
}

func (b *Broker) IncConn() { b.conns.Add(1) }
func (b *Broker) DecConn() { b.conns.Add(-1) }

func (b *Broker) CreateTopic(name string, partitions int) (*Topic, error) {
	if !nameRe.MatchString(name) {
		return nil, fmt.Errorf("%w: topic name", ErrInvalid)
	}
	if partitions <= 0 {
		partitions = 1
	}
	if partitions > 16 {
		return nil, fmt.Errorf("%w: partitions 1-16", ErrInvalid)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.topics[name]; ok {
		return nil, ErrAlreadyExists
	}
	dir := filepath.Join(b.cfg.DataDir, "topics", name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	meta := topicMeta{Partitions: partitions, CreatedAt: clock.NowMilli()}
	raw, _ := json.Marshal(meta)
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), raw, 0o644); err != nil {
		return nil, err
	}
	t := &Topic{Name: name, CreatedAt: meta.CreatedAt, parts: make([]*Partition, partitions)}
	for i := 0; i < partitions; i++ {
		lg, err := wal.Open(wal.Options{
			Dir:                filepath.Join(dir, fmt.Sprintf("p-%d", i)),
			SegmentMaxBytes:    b.cfg.SegmentMaxBytes,
			IndexIntervalBytes: b.cfg.IndexIntervalBytes,
			SyncMode:           wal.SyncMode(b.cfg.SyncMode),
			SyncInterval:       time.Duration(b.cfg.SyncIntervalMS) * time.Millisecond,
		})
		if err != nil {
			return nil, err
		}
		t.parts[i] = &Partition{ID: i, log: lg}
	}
	b.topics[name] = t
	logger.L().Info("topic created", "name", name, "partitions", partitions)
	return t, nil
}

func (t *Topic) PartitionCount() int { return len(t.parts) }

func (t *Topic) CreatedAtText() string { return clock.Format(t.CreatedAt) }

func (b *Broker) ListTopics() []TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]TopicInfo, 0, len(b.topics))
	for _, t := range b.topics {
		info := TopicInfo{
			Name:       t.Name,
			Partitions: len(t.parts),
			CreatedAt:  clock.Format(t.CreatedAt),
		}
		for _, p := range t.parts {
			info.Messages += p.log.NextOffset() - p.log.Earliest()
			info.Bytes += p.log.Bytes()
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

type TopicInfo struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
	Messages   int64  `json:"messages"`
	Bytes      int64  `json:"bytes"`
	CreatedAt  string `json:"created_at"`
}

type PartitionInfo struct {
	ID        int   `json:"id"`
	Earliest  int64 `json:"earliest"`
	LEO       int64 `json:"leo"`
	Bytes     int64 `json:"bytes"`
	Segments  int   `json:"segments"`
}

func (b *Broker) TopicDetail(name string) (string, []PartitionInfo, error) {
	t, err := b.topic(name)
	if err != nil {
		return "", nil, err
	}
	parts := make([]PartitionInfo, 0, len(t.parts))
	for _, p := range t.parts {
		parts = append(parts, PartitionInfo{
			ID:       p.ID,
			Earliest: p.log.Earliest(),
			LEO:      p.log.NextOffset(),
			Bytes:    p.log.Bytes(),
			Segments: p.log.SegmentCount(),
		})
	}
	return t.Name, parts, nil
}

func (b *Broker) topic(name string) (*Topic, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, ok := b.topics[name]
	if !ok {
		return nil, ErrNotFound
	}
	return t, nil
}

func (b *Broker) pickPartition(t *Topic, key string, forced *int) (int, error) {
	n := len(t.parts)
	if forced != nil {
		if *forced < 0 || *forced >= n {
			return 0, fmt.Errorf("%w: partition", ErrInvalid)
		}
		return *forced, nil
	}
	if key != "" {
		h := fnv.New32a()
		_, _ = h.Write([]byte(key))
		return int(h.Sum32() % uint32(n)), nil
	}
	return int(t.rr.Add(1) % uint64(n)), nil
}

func (b *Broker) Produce(topic, key, value string, partition *int) (Message, error) {
	t, err := b.topic(topic)
	if err != nil {
		return Message{}, err
	}
	pid, err := b.pickPartition(t, key, partition)
	if err != nil {
		return Message{}, err
	}
	p := t.parts[pid]
	ts := clock.NowMilli()
	off, err := p.log.Append(wal.Record{Timestamp: ts, Key: []byte(key), Value: []byte(value)})
	if err != nil {
		return Message{}, err
	}
	b.metrics.AddProduce(1)
	return Message{
		Topic: topic, Partition: pid, Offset: off,
		Key: key, Value: value, Timestamp: clock.Format(ts),
	}, nil
}

func (b *Broker) ProduceBatch(topic string, msgs [][2]string) ([]Message, error) {
	t, err := b.topic(topic)
	if err != nil {
		return nil, err
	}
	grouped := make(map[int][]wal.Record)
	meta := make(map[int][][2]string)
	for _, m := range msgs {
		pid, err := b.pickPartition(t, m[0], nil)
		if err != nil {
			return nil, err
		}
		ts := clock.NowMilli()
		grouped[pid] = append(grouped[pid], wal.Record{Timestamp: ts, Key: []byte(m[0]), Value: []byte(m[1])})
		meta[pid] = append(meta[pid], m)
	}
	var out []Message
	for pid, recs := range grouped {
		offs, err := t.parts[pid].log.AppendBatch(recs)
		if err != nil {
			return out, err
		}
		b.metrics.AddProduce(uint64(len(offs)))
		for i, off := range offs {
			out = append(out, Message{
				Topic: topic, Partition: pid, Offset: off,
				Key: meta[pid][i][0], Value: meta[pid][i][1],
				Timestamp: clock.Format(recs[i].Timestamp),
			})
		}
	}
	return out, nil
}

func (b *Broker) Consume(topic, group, clientID string, max int, autoCommit bool) ([]int, []Message, error) {
	if !nameRe.MatchString(group) {
		return nil, nil, fmt.Errorf("%w: group", ErrInvalid)
	}
	if clientID == "" {
		clientID = "anonymous"
	}
	if max <= 0 || max > 500 {
		max = 50
	}
	t, err := b.topic(topic)
	if err != nil {
		return nil, nil, err
	}
	assigned := b.groups.assign(group, clientID, topic, len(t.parts))
	var msgs []Message
	for _, pid := range assigned {
		if len(msgs) >= max {
			break
		}
		p := t.parts[pid]
		from, ok := b.offsets.Get(group, topic, pid)
		if !ok {
			from = p.log.Earliest()
		}
		recs, _, err := p.log.Read(from, max-len(msgs))
		if err != nil {
			return assigned, msgs, err
		}
		var last int64 = from
		for _, r := range recs {
			msgs = append(msgs, Message{
				Topic: topic, Partition: pid, Offset: r.Offset,
				Key: string(r.Key), Value: string(r.Value),
				Timestamp: clock.Format(r.Timestamp),
			})
			last = r.Offset + 1
		}
		if autoCommit && last != from {
			if err := b.offsets.Commit(group, topic, pid, last); err != nil {
				return assigned, msgs, err
			}
		}
	}
	b.metrics.AddConsume(uint64(len(msgs)))
	return assigned, msgs, nil
}

func (b *Broker) Commit(group, topic string, partition int, off int64) error {
	if _, err := b.topic(topic); err != nil {
		return err
	}
	return b.offsets.Commit(group, topic, partition, off)
}

func (b *Broker) Reset(group, topic, to string) error {
	t, err := b.topic(topic)
	if err != nil {
		return err
	}
	for _, p := range t.parts {
		var target int64
		switch to {
		case "earliest":
			target = p.log.Earliest()
		case "latest":
			target = p.log.NextOffset()
		default:
			return fmt.Errorf("%w: to must be earliest|latest", ErrInvalid)
		}
		if err := b.offsets.Commit(group, topic, p.ID, target); err != nil {
			return err
		}
	}
	return nil
}

func (b *Broker) ReadMessages(topic string, partition int, from int64, limit int) ([]Message, int64, error) {
	t, err := b.topic(topic)
	if err != nil {
		return nil, 0, err
	}
	if partition < 0 || partition >= len(t.parts) {
		return nil, 0, fmt.Errorf("%w: partition", ErrInvalid)
	}
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	recs, _, err := t.parts[partition].log.Read(from, limit)
	if err != nil {
		return nil, 0, err
	}
	out := make([]Message, 0, len(recs))
	next := from
	for _, r := range recs {
		out = append(out, Message{
			Topic: topic, Partition: partition, Offset: r.Offset,
			Key: string(r.Key), Value: string(r.Value), Timestamp: clock.Format(r.Timestamp),
		})
		next = r.Offset + 1
	}
	if len(out) == 0 {
		next = from
	}
	return out, next, nil
}

type GroupInfo struct {
	Group    string   `json:"group"`
	Members  []string `json:"members"`
	LagTotal int64    `json:"lag_total"`
	Topics   []string `json:"topics"`
}

type GroupPartition struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Committed int64  `json:"committed"`
	LEO       int64  `json:"leo"`
	Lag       int64  `json:"lag"`
}

func (b *Broker) ListGroups() []GroupInfo {
	names := map[string]struct{}{}
	for _, g := range b.offsets.Groups() {
		names[g] = struct{}{}
	}
	for _, g := range b.groups.names() {
		names[g] = struct{}{}
	}
	var out []GroupInfo
	for name := range names {
		info, _ := b.GroupDetail(name)
		out = append(out, GroupInfo{
			Group:    name,
			Members:  b.groups.members(name),
			LagTotal: lagSum(info),
			Topics:   uniqueTopics(info),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Group < out[j].Group })
	return out
}

func lagSum(ps []GroupPartition) int64 {
	var n int64
	for _, p := range ps {
		n += p.Lag
	}
	return n
}

func uniqueTopics(ps []GroupPartition) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, p := range ps {
		if _, ok := seen[p.Topic]; ok {
			continue
		}
		seen[p.Topic] = struct{}{}
		out = append(out, p.Topic)
	}
	return out
}

func (b *Broker) GroupDetail(group string) ([]GroupPartition, error) {
	committed := b.offsets.ByGroup(group)
	b.mu.RLock()
	defer b.mu.RUnlock()
	topics := map[string]struct{}{}
	for k := range committed {
		topics[k.Topic] = struct{}{}
	}
	for _, t := range b.groups.topicsOf(group) {
		topics[t] = struct{}{}
	}
	var out []GroupPartition
	for name := range topics {
		t, ok := b.topics[name]
		if !ok {
			continue
		}
		for _, p := range t.parts {
			leo := p.log.NextOffset()
			c, ok := committed[offset.Key{Group: group, Topic: name, Partition: p.ID}]
			if !ok {
				c = p.log.Earliest()
			}
			lag := leo - c
			if lag < 0 {
				lag = 0
			}
			out = append(out, GroupPartition{
				Topic: name, Partition: p.ID, Committed: c, LEO: leo, Lag: lag,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic == out[j].Topic {
			return out[i].Partition < out[j].Partition
		}
		return out[i].Topic < out[j].Topic
	})
	return out, nil
}

func (b *Broker) Snapshot() MetricsSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var msgs, bytes int64
	parts := 0
	for _, t := range b.topics {
		parts += len(t.parts)
		for _, p := range t.parts {
			msgs += p.log.NextOffset() - p.log.Earliest()
			bytes += p.log.Bytes()
		}
	}
	s := b.metrics.Snapshot()
	s.Topics = len(b.topics)
	s.Partitions = parts
	s.MessagesTotal = msgs
	s.BytesOnDisk = bytes
	s.ActiveConnections = b.conns.Load()
	s.Groups = len(b.ListGroupsUnlocked())
	s.UptimeSec = int64(time.Since(b.started).Seconds())
	return s
}

func (b *Broker) GroupMembers(group string) []string {
	return b.groups.members(group)
}

func (b *Broker) ListGroupsUnlocked() []string {
	names := map[string]struct{}{}
	for _, g := range b.offsets.Groups() {
		names[g] = struct{}{}
	}
	for _, g := range b.groups.names() {
		names[g] = struct{}{}
	}
	out := make([]string, 0, len(names))
	for n := range names {
		out = append(out, n)
	}
	return out
}
