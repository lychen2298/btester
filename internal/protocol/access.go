package protocol

import (
	"fmt"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func FieldString(msg protoreflect.Message, path string) string {
	v, ok := fieldValue(msg, path)
	if !ok {
		return ""
	}
	return v.String()
}

func FieldInt64(msg protoreflect.Message, path string) int64 {
	v, ok := fieldValue(msg, path)
	if !ok {
		return 0
	}
	return v.Int()
}

func FieldUint64(msg protoreflect.Message, path string) uint64 {
	v, ok := fieldValue(msg, path)
	if !ok {
		return 0
	}
	return v.Uint()
}

func FieldBool(msg protoreflect.Message, path string) bool {
	v, ok := fieldValue(msg, path)
	if !ok {
		return false
	}
	return v.Bool()
}

func FieldEnum(msg protoreflect.Message, path string) protoreflect.EnumNumber {
	v, ok := fieldValue(msg, path)
	if !ok {
		return 0
	}
	return v.Enum()
}

func RepeatedStrings(msg protoreflect.Message, path string) []string {
	fd := msg.Descriptor().Fields().ByName(protoreflect.Name(path))
	if fd == nil || !fd.IsList() {
		return nil
	}
	list := msg.Get(fd).List()
	out := make([]string, 0, list.Len())
	for i := 0; i < list.Len(); i++ {
		out = append(out, list.Get(i).String())
	}
	return out
}

func Set(msg protoreflect.Message, path string, value interface{}) error {
	fd := msg.Descriptor().Fields().ByName(protoreflect.Name(path))
	if fd == nil {
		return fmt.Errorf("field %s not found", path)
	}
	switch fd.Kind() {
	case protoreflect.StringKind:
		msg.Set(fd, protoreflect.ValueOfString(fmt.Sprint(value)))
	case protoreflect.Int64Kind:
		msg.Set(fd, protoreflect.ValueOfInt64(value.(int64)))
	case protoreflect.Uint64Kind:
		msg.Set(fd, protoreflect.ValueOfUint64(value.(uint64)))
	case protoreflect.Uint32Kind:
		msg.Set(fd, protoreflect.ValueOfUint32(value.(uint32)))
	case protoreflect.BoolKind:
		msg.Set(fd, protoreflect.ValueOfBool(value.(bool)))
	case protoreflect.EnumKind:
		msg.Set(fd, protoreflect.ValueOfEnum(value.(protoreflect.EnumNumber)))
	default:
		return fmt.Errorf("unsupported set kind %s", fd.Kind())
	}
	return nil
}

func fieldValue(msg protoreflect.Message, path string) (protoreflect.Value, bool) {
	cur := msg
	parts := splitDot(path)
	for i, part := range parts {
		fd := cur.Descriptor().Fields().ByName(protoreflect.Name(part))
		if fd == nil {
			return protoreflect.Value{}, false
		}
		v := cur.Get(fd)
		if i == len(parts)-1 {
			return v, true
		}
		cur = v.Message()
	}
	return protoreflect.Value{}, false
}

func splitDot(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '.' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}
