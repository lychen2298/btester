package datasource

import "testing"

func TestWorkerSeedReplay(t *testing.T) {
	a := WorkerSeed(20260629, "agent-a", 1)
	b := WorkerSeed(20260629, "agent-a", 1)
	c := WorkerSeed(20260629, "agent-a", 2)
	if a != b {
		t.Fatalf("same input should produce same seed")
	}
	if a == c {
		t.Fatalf("different worker should produce different seed")
	}
}

func TestSequenceUniqueAcrossWorkers(t *testing.T) {
	m := &Manager{Sources: map[string]*Source{}}
	w1 := m.NewWorker(1, "agent-a", 1)
	w2 := m.NewWorker(1, "agent-a", 2)
	if w1.Sequence("client_order_id", "LT", 1, 4) == w2.Sequence("client_order_id", "LT", 1, 4) {
		t.Fatalf("sequence should include worker identity")
	}
}

func TestRandomIntStep(t *testing.T) {
	m := &Manager{Sources: map[string]*Source{}}
	w := m.NewWorker(1, "agent-a", 1)
	for i := 0; i < 100; i++ {
		v := w.RandomInt(100, 1000, 100)
		if v < 100 || v > 1000 || v%100 != 0 {
			t.Fatalf("bad stepped random value: %d", v)
		}
	}
}
