package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"
)

type Scenario struct {
	Test        TestConfig                `yaml:"test"`
	Network     NetworkConfig             `yaml:"network"`
	DataSources map[string]DataSourceSpec `yaml:"data_sources"`
	Templates   map[string]TemplateSpec   `yaml:"templates"`
	Agents      AgentConfig               `yaml:"agents"`
	Performance PerformanceConfig         `yaml:"performance"`
}

// PerformanceConfig controls the static-protobuf, multi-connection load path.
// TargetTPS is the aggregate target across InstanceCount processes.
type PerformanceConfig struct {
	Warmup            time.Duration `yaml:"warmup"`
	Duration          time.Duration `yaml:"duration"`
	ReportInterval    time.Duration `yaml:"report_interval"`
	TargetTPS         int64         `yaml:"target_tps"`
	RateHeadroom      float64       `yaml:"rate_headroom"`
	Workers           int           `yaml:"workers"`
	BatchMessages     int           `yaml:"batch_messages"`
	MaxInflight       int           `yaml:"max_inflight"`
	SocketBufferBytes int           `yaml:"socket_buffer_bytes"`
	ReadBufferBytes   int           `yaml:"read_buffer_bytes"`
	LatencySampleRate uint64        `yaml:"latency_sample_rate"`
	InstanceID        int           `yaml:"instance_id"`
	InstanceCount     int           `yaml:"instance_count"`
	SubscribeAll      bool          `yaml:"subscribe_all"`
}

// TestConfig controls the size and identity of one scenario run.
type TestConfig struct {
	RandomSeed int64  `yaml:"random_seed"`
	Mode       string `yaml:"mode"`
	Messages   int    `yaml:"messages"`
	AgentID    string `yaml:"agent_id"`
	Workers    int    `yaml:"workers"`
}

// NetworkConfig defines the order/market-data HTTP URLs and admin address.
type NetworkConfig struct {
	OrderEntry string `yaml:"order_entry"`
	MarketData string `yaml:"market_data"`
	Admin      string `yaml:"admin"`
}

// AgentConfig controls runtime behavior of template generation.
type AgentConfig struct {
	RuntimeMode string `yaml:"runtime_mode"`
}

// DataSourceSpec describes one reusable source of generated field values.
type DataSourceSpec struct {
	Type                string  `yaml:"type"`
	File                string  `yaml:"file"`
	Selection           string  `yaml:"selection"`
	WeightColumn        string  `yaml:"weight_column"`
	HotspotRatio        float64 `yaml:"hotspot_ratio"`
	HotspotTrafficRatio float64 `yaml:"hotspot_traffic_ratio"`
	Prefix              string  `yaml:"prefix"`
	Start               int64   `yaml:"start"`
	Width               int     `yaml:"width"`
	Scope               string  `yaml:"scope"`
	Unit                string  `yaml:"unit"`
	Min                 int64   `yaml:"min"`
	Max                 int64   `yaml:"max"`
	Step                int64   `yaml:"step"`
}

// TemplateSpec binds a protobuf message type, a base template file, and field mutations.
type TemplateSpec struct {
	MessageType string                    `yaml:"message_type"`
	Format      string                    `yaml:"format"`
	File        string                    `yaml:"file"`
	RowContexts map[string]RowContextSpec `yaml:"row_contexts"`
	Mutations   []MutationSpec            `yaml:"mutations"`
}

// RowContextSpec selects one data-source row before generating a message.
type RowContextSpec struct {
	Source    string `yaml:"source"`
	Selection string `yaml:"selection"`
}

// MutationSpec describes how one protobuf field should be overwritten.
type MutationSpec struct {
	Field  string                 `yaml:"field"`
	Source map[string]interface{} `yaml:"source"`
}

// LoadScenario parses a YAML scenario and fills defaults used by the MVP runner.
func LoadScenario(path string) (*Scenario, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s Scenario
	if err := yaml.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	if s.Test.AgentID == "" {
		s.Test.AgentID = "agent-1"
	}
	if s.Test.Workers <= 0 {
		s.Test.Workers = 1
	}
	if s.Test.Messages <= 0 {
		s.Test.Messages = 1
	}
	if s.Agents.RuntimeMode == "" {
		s.Agents.RuntimeMode = "correctness"
	}
	if s.Performance.Warmup <= 0 {
		s.Performance.Warmup = 10 * time.Second
	}
	if s.Performance.Duration <= 0 {
		s.Performance.Duration = 60 * time.Second
	}
	if s.Performance.ReportInterval <= 0 {
		s.Performance.ReportInterval = time.Second
	}
	if s.Performance.RateHeadroom < 0 {
		s.Performance.RateHeadroom = 0
	}
	if s.Performance.Workers <= 0 {
		s.Performance.Workers = s.Test.Workers
	}
	if s.Performance.BatchMessages <= 0 {
		s.Performance.BatchMessages = 128
	}
	if s.Performance.MaxInflight <= 0 {
		s.Performance.MaxInflight = 65536
	}
	if s.Performance.SocketBufferBytes <= 0 {
		s.Performance.SocketBufferBytes = 8 << 20
	}
	if s.Performance.ReadBufferBytes <= 0 {
		s.Performance.ReadBufferBytes = 256 << 10
	}
	if s.Performance.LatencySampleRate == 0 {
		s.Performance.LatencySampleRate = 100
	}
	if s.Performance.InstanceCount <= 0 {
		s.Performance.InstanceCount = 1
	}
	if err := applyPerformanceEnv(&s.Performance); err != nil {
		return nil, err
	}
	return &s, nil
}

func applyPerformanceEnv(p *PerformanceConfig) error {
	ints := []struct {
		name string
		dst  *int
	}{
		{"BTESTER_WORKERS", &p.Workers},
		{"BTESTER_BATCH_MESSAGES", &p.BatchMessages},
		{"BTESTER_INSTANCE_ID", &p.InstanceID},
		{"BTESTER_INSTANCE_COUNT", &p.InstanceCount},
	}
	for _, item := range ints {
		if raw := os.Getenv(item.name); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil {
				return fmt.Errorf("%s: %w", item.name, err)
			}
			*item.dst = value
		}
	}
	if raw := os.Getenv("BTESTER_TARGET_TPS"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return fmt.Errorf("BTESTER_TARGET_TPS: %w", err)
		}
		p.TargetTPS = value
	}
	durations := []struct {
		name string
		dst  *time.Duration
	}{
		{"BTESTER_WARMUP", &p.Warmup},
		{"BTESTER_DURATION", &p.Duration},
	}
	for _, item := range durations {
		if raw := os.Getenv(item.name); raw != "" {
			value, err := time.ParseDuration(raw)
			if err != nil {
				return fmt.Errorf("%s: %w", item.name, err)
			}
			*item.dst = value
		}
	}
	return nil
}
