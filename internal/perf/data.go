package perf

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"btester/internal/config"
)

type participant struct {
	institution string
	trader      string
	account     string
}

type instrument struct {
	code      string
	market    string
	tickSize  int64
	basePrice int64
}

type staticData struct {
	participants []participant
	instruments  []instrument
	hotCount     int
	hotTraffic   uint64
}

func loadStaticData(root string, sc *config.Scenario) (*staticData, error) {
	participantSpec, ok := sc.DataSources["participants"]
	if !ok {
		return nil, fmt.Errorf("performance mode requires data_sources.participants")
	}
	instrumentSpec, ok := sc.DataSources["instruments"]
	if !ok {
		return nil, fmt.Errorf("performance mode requires data_sources.instruments")
	}
	participants, err := loadParticipants(filepath.Join(root, participantSpec.File))
	if err != nil {
		return nil, err
	}
	instruments, err := loadInstruments(filepath.Join(root, instrumentSpec.File))
	if err != nil {
		return nil, err
	}
	hotRatio := instrumentSpec.HotspotRatio
	if hotRatio <= 0 {
		hotRatio = 0.25
	}
	hotCount := int(float64(len(instruments)) * hotRatio)
	if hotCount < 1 {
		hotCount = 1
	}
	if hotCount > len(instruments) {
		hotCount = len(instruments)
	}
	hotTraffic := instrumentSpec.HotspotTrafficRatio
	if hotTraffic <= 0 {
		hotTraffic = 0.8
	}
	return &staticData{
		participants: participants,
		instruments:  instruments,
		hotCount:     hotCount,
		hotTraffic:   uint64(hotTraffic * 10000),
	}, nil
}

func loadParticipants(path string) ([]participant, error) {
	rows, err := readCSV(path)
	if err != nil {
		return nil, fmt.Errorf("load participants: %w", err)
	}
	out := make([]participant, 0, len(rows))
	for _, row := range rows {
		out = append(out, participant{
			institution: row["institution_code"],
			trader:      row["trader_code"],
			account:     row["account_code"],
		})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("participants data source is empty")
	}
	return out, nil
}

func loadInstruments(path string) ([]instrument, error) {
	rows, err := readCSV(path)
	if err != nil {
		return nil, fmt.Errorf("load instruments: %w", err)
	}
	out := make([]instrument, 0, len(rows))
	for _, row := range rows {
		tick, err := strconv.ParseInt(row["tick_size"], 10, 64)
		if err != nil || tick <= 0 {
			return nil, fmt.Errorf("invalid tick_size %q for %s", row["tick_size"], row["instrument_code"])
		}
		base, err := strconv.ParseInt(row["base_price"], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid base_price %q for %s", row["base_price"], row["instrument_code"])
		}
		out = append(out, instrument{code: row["instrument_code"], market: row["market"], tickSize: tick, basePrice: base})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("instruments data source is empty")
	}
	return out, nil
}

func readCSV(path string) ([]map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(records) < 2 {
		return nil, nil
	}
	header := records[0]
	out := make([]map[string]string, 0, len(records)-1)
	for _, record := range records[1:] {
		row := make(map[string]string, len(header))
		for i, name := range header {
			if i < len(record) {
				row[name] = record[i]
			}
		}
		out = append(out, row)
	}
	return out, nil
}

type fastRand struct{ state uint64 }

func (r *fastRand) next() uint64 {
	x := r.state
	if x == 0 {
		x = 0x9e3779b97f4a7c15
	}
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	r.state = x
	return x
}

func (d *staticData) pickInstrument(rng *fastRand) instrument {
	n := rng.next()
	if len(d.instruments) == d.hotCount || n%10000 < d.hotTraffic {
		return d.instruments[int(n%uint64(d.hotCount))]
	}
	return d.instruments[d.hotCount+int(n%uint64(len(d.instruments)-d.hotCount))]
}
