package template

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"btester/internal/config"
	"btester/internal/datasource"
	"btester/internal/protocol"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type RuntimeMode string

const (
	Correctness RuntimeMode = "correctness"
	Performance RuntimeMode = "performance"
)

type Plan struct {
	Name string
	Spec config.TemplateSpec
	// Template is the parsed base protobuf message. Mutators overwrite selected fields.
	Template *dynamicpb.Message
	// Mutators are precompiled field writers derived from YAML mutation specs.
	Mutators    []FieldMutator
	MessageType uint16
}

type GenerationContext struct {
	Worker *datasource.Worker
	// Rows contains the CSV rows selected for the current message generation.
	Rows map[string]datasource.Row
	// ActiveOrder is populated by mutators that choose an existing active order.
	ActiveOrder *datasource.ActiveOrder
}

type FieldMutator func(ctx *GenerationContext, msg protoreflect.Message) error

// CompilePlan loads the base template and compiles YAML mutation specs into
// reusable field-writing functions.
func CompilePlan(root, name string, spec config.TemplateSpec, reg *protocol.Registry) (*Plan, error) {
	tpl, err := loadTemplate(root, spec, reg)
	if err != nil {
		return nil, err
	}
	msgType, ok := protocol.MessageTypeByName[spec.MessageType]
	if !ok {
		return nil, fmt.Errorf("no frame message type for %s", spec.MessageType)
	}
	plan := &Plan{Name: name, Spec: spec, Template: tpl, MessageType: msgType}
	for _, m := range spec.Mutations {
		mut, err := compileMutator(tpl.Descriptor(), m)
		if err != nil {
			return nil, fmt.Errorf("mutation %s: %w", m.Field, err)
		}
		plan.Mutators = append(plan.Mutators, mut)
	}
	return plan, nil
}

func loadTemplate(root string, spec config.TemplateSpec, reg *protocol.Registry) (*dynamicpb.Message, error) {
	raw, err := os.ReadFile(filepath.Join(root, spec.File))
	if err != nil {
		return nil, err
	}
	switch spec.Format {
	case "binary":
		return reg.Unmarshal(spec.MessageType, raw)
	case "protojson", "json":
		return reg.DecodeJSON(spec.MessageType, raw)
	case "textproto":
		return reg.DecodeText(spec.MessageType, raw)
	default:
		return nil, fmt.Errorf("unsupported template format %s", spec.Format)
	}
}

// NewContext chooses the row contexts declared by the template spec for one message.
func (p *Plan) NewContext(w *datasource.Worker) (*GenerationContext, error) {
	ctx := &GenerationContext{Worker: w, Rows: map[string]datasource.Row{}}
	for name, rc := range p.Spec.RowContexts {
		row, err := w.PickRow(rc.Source, rc.Selection)
		if err != nil {
			return nil, err
		}
		ctx.Rows[name] = row
	}
	return ctx, nil
}

// Generate applies compiled mutators to a template instance and marshals it to protobuf bytes.
func (p *Plan) Generate(ctx *GenerationContext, mode RuntimeMode) ([]byte, proto.Message, error) {
	var msg proto.Message
	switch mode {
	case Performance:
		// Performance mode reuses the template object to reduce allocation. It is
		// suitable for throughput runs where the caller accepts in-place mutation.
		msg = p.Template
	default:
		// Correctness mode isolates every generated message from previous mutations.
		msg = proto.Clone(p.Template)
	}
	pm := msg.ProtoReflect()
	for _, m := range p.Mutators {
		if err := m(ctx, pm); err != nil {
			return nil, nil, err
		}
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	return payload, msg, err
}

type fieldPath struct {
	Parents []protoreflect.FieldDescriptor
	Leaf    protoreflect.FieldDescriptor
}

// compilePath resolves a dot path such as "header.institution_code" once at plan build time.
func compilePath(md protoreflect.MessageDescriptor, path string) (fieldPath, error) {
	parts := strings.Split(path, ".")
	var parents []protoreflect.FieldDescriptor
	cur := md
	for i, p := range parts {
		fd := cur.Fields().ByName(protoreflect.Name(p))
		if fd == nil {
			return fieldPath{}, fmt.Errorf("field %s not found on %s", p, cur.FullName())
		}
		if i == len(parts)-1 {
			return fieldPath{Parents: parents, Leaf: fd}, nil
		}
		if fd.Kind() != protoreflect.MessageKind {
			return fieldPath{}, fmt.Errorf("field %s is not a nested message", p)
		}
		parents = append(parents, fd)
		cur = fd.Message()
	}
	return fieldPath{}, fmt.Errorf("empty field path")
}

func (fp fieldPath) target(msg protoreflect.Message) protoreflect.Message {
	cur := msg
	for _, fd := range fp.Parents {
		cur = cur.Mutable(fd).Message()
	}
	return cur
}

// compileMutator converts one YAML mutation item into a closure that writes the target field.
func compileMutator(md protoreflect.MessageDescriptor, spec config.MutationSpec) (FieldMutator, error) {
	fp, err := compilePath(md, spec.Field)
	if err != nil {
		return nil, err
	}
	typ := stringValue(spec.Source, "type")
	if typ == "" && stringValue(spec.Source, "context") != "" {
		typ = "row_column"
	}
	switch typ {
	case "row_column":
		context, column := stringValue(spec.Source, "context"), stringValue(spec.Source, "column")
		if context == "" || column == "" {
			return nil, fmt.Errorf("row_column requires context and column")
		}
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			row := ctx.Rows[context]
			if row == nil {
				return fmt.Errorf("row context %s not found", context)
			}
			val, ok := row[column]
			if !ok {
				return fmt.Errorf("column %s not found in context %s", column, context)
			}
			return setValue(fp.target(msg), fp.Leaf, val)
		}, nil
	case "sequence":
		prefix, width := stringValue(spec.Source, "prefix"), intValue(spec.Source, "width")
		start := int64Value(spec.Source, "start")
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			return setValue(fp.target(msg), fp.Leaf, ctx.Worker.Sequence(spec.Field, prefix, start, width))
		}, nil
	case "timestamp":
		unit := stringValue(spec.Source, "unit")
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			return setValue(fp.target(msg), fp.Leaf, datasource.Timestamp(unit))
		}, nil
	case "random_int":
		min, max, step := int64Value(spec.Source, "min"), int64Value(spec.Source, "max"), int64Value(spec.Source, "step")
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			return setValue(fp.target(msg), fp.Leaf, ctx.Worker.RandomInt(min, max, step))
		}, nil
	case "weighted_enum":
		choices := map[string]float64{}
		raw, ok := spec.Source["values"].(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("weighted_enum requires values")
		}
		var total float64
		for k, v := range raw {
			weight := floatValue(v)
			// Validate enum names at startup so bad scenario files fail before traffic starts.
			if fp.Leaf.Enum().Values().ByName(protoreflect.Name(k)) == nil {
				return nil, fmt.Errorf("enum value %s not found on %s", k, fp.Leaf.Enum().FullName())
			}
			if weight > 0 {
				choices[k] = weight
				total += weight
			}
		}
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			n := ctx.Worker.Rand.Float64() * total
			for name, weight := range choices {
				if n < weight {
					ev := fp.Leaf.Enum().Values().ByName(protoreflect.Name(name))
					fp.target(msg).Set(fp.Leaf, protoreflect.ValueOfEnum(ev.Number()))
					return nil
				}
				n -= weight
			}
			return nil
		}, nil
	case "price_around_base":
		context := stringValue(spec.Source, "context")
		baseCol := stringValue(spec.Source, "base_column")
		tickCol := stringValue(spec.Source, "tick_column")
		minOff := int64Value(spec.Source, "min_tick_offset")
		maxOff := int64Value(spec.Source, "max_tick_offset")
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			row := ctx.Rows[context]
			if row == nil {
				return fmt.Errorf("row context %s not found", context)
			}
			base, err := strconv.ParseInt(row[baseCol], 10, 64)
			if err != nil {
				return fmt.Errorf("invalid base price %q", row[baseCol])
			}
			tick, err := strconv.ParseInt(row[tickCol], 10, 64)
			if err != nil || tick <= 0 {
				return fmt.Errorf("invalid tick size %q", row[tickCol])
			}
			// Prices stay aligned to the instrument tick size by generating an integer tick offset.
			return setValue(fp.target(msg), fp.Leaf, base+ctx.Worker.RandomInt(minOff, maxOff, 1)*tick)
		}, nil
	case "constant":
		value := spec.Source["value"]
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			return setValue(fp.target(msg), fp.Leaf, value)
		}, nil
	case "active_order":
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			if len(ctx.Worker.Active) == 0 {
				return fmt.Errorf("no active order available")
			}
			o := ctx.Worker.Active[ctx.Worker.Rand.Intn(len(ctx.Worker.Active))]
			ctx.ActiveOrder = &o
			return setValue(fp.target(msg), fp.Leaf, o.ClientOrderID)
		}, nil
	case "instrument_list":
		sourceName := stringValue(spec.Source, "source_name")
		selection := stringValue(spec.Source, "selection")
		count := intValue(spec.Source, "count")
		if count <= 0 {
			count = 1
		}
		return func(ctx *GenerationContext, msg protoreflect.Message) error {
			list := fp.target(msg).Mutable(fp.Leaf).List()
			list.Truncate(0)
			for i := 0; i < count; i++ {
				row, err := ctx.Worker.PickRow(sourceName, selection)
				if err != nil {
					return err
				}
				list.Append(protoreflect.ValueOfString(row["instrument_code"]))
			}
			return nil
		}, nil
	default:
		return nil, fmt.Errorf("unsupported source type %s", typ)
	}
}

// setValue performs protobuf kind-aware conversion before writing a dynamic field.
func setValue(msg protoreflect.Message, fd protoreflect.FieldDescriptor, raw interface{}) error {
	if fd.IsList() {
		return fmt.Errorf("field %s is repeated; use a list mutator", fd.FullName())
	}
	switch fd.Kind() {
	case protoreflect.StringKind:
		msg.Set(fd, protoreflect.ValueOfString(fmt.Sprint(raw)))
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		v, err := toInt64(raw)
		if err != nil {
			return err
		}
		msg.Set(fd, protoreflect.ValueOfInt64(v))
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		v, err := toInt64(raw)
		if err != nil {
			return err
		}
		msg.Set(fd, protoreflect.ValueOfUint64(uint64(v)))
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		v, err := toInt64(raw)
		if err != nil {
			return err
		}
		msg.Set(fd, protoreflect.ValueOfUint32(uint32(v)))
	case protoreflect.BoolKind:
		msg.Set(fd, protoreflect.ValueOfBool(fmt.Sprint(raw) == "true"))
	case protoreflect.EnumKind:
		if s, ok := raw.(string); ok {
			ev := fd.Enum().Values().ByName(protoreflect.Name(s))
			if ev == nil {
				return fmt.Errorf("enum value %s not found on %s", s, fd.Enum().FullName())
			}
			msg.Set(fd, protoreflect.ValueOfEnum(ev.Number()))
			return nil
		}
		v, err := toInt64(raw)
		if err != nil {
			return err
		}
		msg.Set(fd, protoreflect.ValueOfEnum(protoreflect.EnumNumber(v)))
	default:
		return fmt.Errorf("unsupported field kind %s for %s", fd.Kind(), fd.FullName())
	}
	return nil
}

func stringValue(m map[string]interface{}, k string) string {
	if v, ok := m[k]; ok {
		return fmt.Sprint(v)
	}
	return ""
}

func intValue(m map[string]interface{}, k string) int {
	return int(int64Value(m, k))
}

func int64Value(m map[string]interface{}, k string) int64 {
	if v, ok := m[k]; ok {
		n, _ := toInt64(v)
		return n
	}
	return 0
}

func floatValue(v interface{}) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int:
		return float64(x)
	case int64:
		return float64(x)
	default:
		f, _ := strconv.ParseFloat(fmt.Sprint(v), 64)
		return f
	}
}

func toInt64(raw interface{}) (int64, error) {
	switch v := raw.(type) {
	case int:
		return int64(v), nil
	case int64:
		return v, nil
	case int32:
		return int64(v), nil
	case uint64:
		return int64(v), nil
	case float64:
		return int64(v), nil
	case string:
		return strconv.ParseInt(v, 10, 64)
	default:
		return strconv.ParseInt(fmt.Sprint(raw), 10, 64)
	}
}
