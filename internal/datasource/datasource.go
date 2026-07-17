package datasource

import (
	"encoding/csv"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"btester/internal/config"
)

type Row map[string]string

type Source struct {
	Name string
	Spec config.DataSourceSpec
	Rows []Row
	rank []int
	mu   sync.Mutex
	next int
}

type Manager struct {
	Sources map[string]*Source
	Root    string
}

type Worker struct {
	Manager *Manager
	AgentID string
	ID      int
	Rand    *rand.Rand
	Seq     map[string]int64
	Active  []ActiveOrder
}

type ActiveOrder struct {
	ClientOrderID  string
	InstrumentCode string
}

func LoadManager(root string, specs map[string]config.DataSourceSpec) (*Manager, error) {
	m := &Manager{Sources: map[string]*Source{}, Root: root}
	for name, spec := range specs {
		src := &Source{Name: name, Spec: spec}
		if spec.Type == "csv_rows" {
			rows, err := loadCSV(filepath.Join(root, spec.File))
			if err != nil {
				return nil, fmt.Errorf("load %s: %w", name, err)
			}
			if len(rows) == 0 {
				return nil, fmt.Errorf("data source %s is empty", name)
			}
			src.Rows = rows
			src.rank = hotspotRank(rows, spec)
		}
		m.Sources[name] = src
	}
	return m, nil
}

// NewWorker derives an isolated random stream and sequence namespace for one agent worker.
func (m *Manager) NewWorker(globalSeed int64, agentID string, workerID int) *Worker {
	seed := WorkerSeed(globalSeed, agentID, workerID)
	return &Worker{
		Manager: m,
		AgentID: agentID,
		ID:      workerID,
		Rand:    rand.New(rand.NewSource(seed)),
		Seq:     map[string]int64{},
	}
}

// WorkerSeed makes generated traffic reproducible across runs for the same worker identity.
func WorkerSeed(globalSeed int64, agentID string, workerID int) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(fmt.Sprintf("%d:%s:%d", globalSeed, agentID, workerID)))
	return int64(h.Sum64() & math.MaxInt64)
}

func loadCSV(path string) ([]Row, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.TrimLeadingSpace = true
	records, err := r.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(records) < 2 {
		return nil, nil
	}
	var rows []Row
	header := records[0]
	for _, rec := range records[1:] {
		row := Row{}
		for i, h := range header {
			if i < len(rec) {
				row[h] = rec[i]
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (w *Worker) PickRow(sourceName, selection string) (Row, error) {
	src := w.Manager.Sources[sourceName]
	if src == nil {
		return nil, fmt.Errorf("data source %s not found", sourceName)
	}
	if len(src.Rows) == 0 {
		return nil, fmt.Errorf("data source %s has no rows", sourceName)
	}
	if selection == "" {
		selection = src.Spec.Selection
	}
	switch selection {
	case "", "round_robin":
		// Round-robin is guarded by Source.mu because multiple workers may share the source.
		src.mu.Lock()
		row := src.Rows[src.next%len(src.Rows)]
		src.next++
		src.mu.Unlock()
		return row, nil
	case "uniform_random":
		return src.Rows[w.Rand.Intn(len(src.Rows))], nil
	case "weighted":
		return pickWeighted(w.Rand, src.Rows, src.Spec.WeightColumn)
	case "hotspot":
		return pickHotspot(w.Rand, src.Rows, src.rank, src.Spec), nil
	default:
		return nil, fmt.Errorf("unsupported selection %s", selection)
	}
}

func pickWeighted(rng *rand.Rand, rows []Row, weightColumn string) (Row, error) {
	if weightColumn == "" {
		return nil, fmt.Errorf("weighted selection requires weight_column")
	}
	var total int64
	weights := make([]int64, len(rows))
	for i, row := range rows {
		w, _ := strconv.ParseInt(row[weightColumn], 10, 64)
		if w < 0 {
			w = 0
		}
		weights[i] = w
		total += w
	}
	if total <= 0 {
		return rows[rng.Intn(len(rows))], nil
	}
	n := rng.Int63n(total)
	for i, w := range weights {
		if n < w {
			return rows[i], nil
		}
		n -= w
	}
	return rows[len(rows)-1], nil
}

func hotspotRank(rows []Row, spec config.DataSourceSpec) []int {
	out := make([]int, len(rows))
	for i := range out {
		out[i] = i
	}
	return out
}

func pickHotspot(rng *rand.Rand, rows []Row, rank []int, spec config.DataSourceSpec) Row {
	hotspotRatio := spec.HotspotRatio
	if hotspotRatio <= 0 {
		hotspotRatio = 0.01
	}
	trafficRatio := spec.HotspotTrafficRatio
	if trafficRatio <= 0 {
		trafficRatio = 0.8
	}
	hotN := int(math.Ceil(float64(len(rows)) * hotspotRatio))
	if hotN < 1 {
		hotN = 1
	}
	if hotN > len(rows) {
		hotN = len(rows)
	}
	if rng.Float64() < trafficRatio || hotN == len(rows) {
		return rows[rank[rng.Intn(hotN)]]
	}
	return rows[rank[hotN+rng.Intn(len(rows)-hotN)]]
}

// Sequence returns a worker-scoped monotonically increasing id with a stable prefix.
func (w *Worker) Sequence(name, prefix string, start int64, width int) string {
	if start == 0 {
		start = 1
	}
	if w.Seq[name] == 0 {
		w.Seq[name] = start
	} else {
		w.Seq[name]++
	}
	if width > 0 {
		return fmt.Sprintf("%s-%s-%02d-%0*d", prefix, w.AgentID, w.ID, width, w.Seq[name])
	}
	return fmt.Sprintf("%s-%s-%02d-%d", prefix, w.AgentID, w.ID, w.Seq[name])
}

// RandomInt returns a value in [min, max] aligned to step.
func (w *Worker) RandomInt(min, max, step int64) int64 {
	if step <= 0 {
		step = 1
	}
	if max <= min {
		return min
	}
	n := ((max - min) / step) + 1
	return min + w.Rand.Int63n(n)*step
}

// Timestamp returns the current wall-clock timestamp in the requested unit.
func Timestamp(unit string) int64 {
	now := time.Now()
	switch unit {
	case "second":
		return now.Unix()
	case "millisecond":
		return now.UnixMilli()
	case "microsecond":
		return now.UnixMicro()
	default:
		return now.UnixNano()
	}
}
