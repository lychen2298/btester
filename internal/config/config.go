package config

import (
	"os"

	"gopkg.in/yaml.v3"
)

type Scenario struct {
	Test        TestConfig                `yaml:"test"`
	Network     NetworkConfig             `yaml:"network"`
	DataSources map[string]DataSourceSpec `yaml:"data_sources"`
	Templates   map[string]TemplateSpec   `yaml:"templates"`
	Agents      AgentConfig               `yaml:"agents"`
}

type TestConfig struct {
	RandomSeed int64  `yaml:"random_seed"`
	Mode       string `yaml:"mode"`
	Messages   int    `yaml:"messages"`
	AgentID    string `yaml:"agent_id"`
	Workers    int    `yaml:"workers"`
}

type NetworkConfig struct {
	OrderEntry string `yaml:"order_entry"`
	MarketData string `yaml:"market_data"`
	Admin      string `yaml:"admin"`
}

type AgentConfig struct {
	RuntimeMode string `yaml:"runtime_mode"`
}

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

type TemplateSpec struct {
	MessageType string                   `yaml:"message_type"`
	Format      string                   `yaml:"format"`
	File        string                   `yaml:"file"`
	RowContexts map[string]RowContextSpec `yaml:"row_contexts"`
	Mutations   []MutationSpec           `yaml:"mutations"`
}

type RowContextSpec struct {
	Source    string `yaml:"source"`
	Selection string `yaml:"selection"`
}

type MutationSpec struct {
	Field  string                 `yaml:"field"`
	Source map[string]interface{} `yaml:"source"`
}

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
	return &s, nil
}
