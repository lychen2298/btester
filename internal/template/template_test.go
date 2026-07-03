package template

import (
	"testing"

	"btester/internal/config"
	"btester/internal/datasource"
	"btester/internal/protocol"
)

func TestTemplateLoadAndNestedMutation(t *testing.T) {
	sc, err := config.LoadScenario("../../scenarios/local.yaml")
	if err != nil {
		t.Fatal(err)
	}
	reg := protocol.MustRegistry()
	mgr, err := datasource.LoadManager("../..", sc.DataSources)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := CompilePlan("../..", "quote", sc.Templates["quote"], reg)
	if err != nil {
		t.Fatal(err)
	}
	w := mgr.NewWorker(sc.Test.RandomSeed, sc.Test.AgentID, 0)
	ctx, err := plan.NewContext(w)
	if err != nil {
		t.Fatal(err)
	}
	_, msg, err := plan.Generate(ctx, Correctness)
	if err != nil {
		t.Fatal(err)
	}
	pm := msg.ProtoReflect()
	if got := protocol.FieldString(pm, "header.institution_code"); got == "ORG_TEMPLATE" || got == "" {
		t.Fatalf("institution not mutated: %q", got)
	}
	if got := protocol.FieldString(pm, "account_code"); got == "ACCOUNT_TEMPLATE" || got == "" {
		t.Fatalf("account not mutated: %q", got)
	}
	price := protocol.FieldInt64(pm, "price")
	row := ctx.Rows["instrument"]
	if row == nil {
		t.Fatal("missing instrument row context")
	}
	_ = price
}

func BenchmarkTemplateGenerate(b *testing.B) {
	sc, err := config.LoadScenario("../../scenarios/local.yaml")
	if err != nil {
		b.Fatal(err)
	}
	reg := protocol.MustRegistry()
	mgr, err := datasource.LoadManager("../..", sc.DataSources)
	if err != nil {
		b.Fatal(err)
	}
	plan, err := CompilePlan("../..", "quote", sc.Templates["quote"], reg)
	if err != nil {
		b.Fatal(err)
	}
	w := mgr.NewWorker(sc.Test.RandomSeed, sc.Test.AgentID, 0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, err := plan.NewContext(w)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, err := plan.Generate(ctx, Correctness); err != nil {
			b.Fatal(err)
		}
	}
}
