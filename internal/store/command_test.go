package store

import (
	"bytes"
	"errors"
	"testing"
)

func TestCommandRoundTrip(t *testing.T) {
	long := string(bytes.Repeat([]byte("x"), 300)) // length needs a 2-byte uvarint
	tests := []struct {
		name    string
		encoded []byte
		want    Command
	}{
		{"put", EncodePut("greeting", "hello"), Command{Op: OpPut, Key: "greeting", Value: "hello"}},
		{"put empty value", EncodePut("k", ""), Command{Op: OpPut, Key: "k"}},
		{"put empty key", EncodePut("", "v"), Command{Op: OpPut, Value: "v"}},
		{"put long value", EncodePut("k", long), Command{Op: OpPut, Key: "k", Value: long}},
		{"put long key", EncodePut(long, "v"), Command{Op: OpPut, Key: long, Value: "v"}},
		{"put invalid UTF-8", EncodePut("\xff\xfe", "\x00\xc3\x28"), Command{Op: OpPut, Key: "\xff\xfe", Value: "\x00\xc3\x28"}},
		{"delete", EncodeDelete("greeting"), Command{Op: OpDelete, Key: "greeting"}},
		{"delete empty key", EncodeDelete(""), Command{Op: OpDelete}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DecodeCommand(tt.encoded)
			if err != nil {
				t.Fatalf("DecodeCommand: %v", err)
			}
			if got != tt.want {
				t.Fatalf("DecodeCommand = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// TestCommandEncoding pins the documented wire format, so a change to it
// is a deliberate test change rather than a silent one. Commands stored in
// a log written by one version must decode the same way in the next.
func TestCommandEncoding(t *testing.T) {
	tests := []struct {
		name string
		got  []byte
		want []byte
	}{
		{"put", EncodePut("ab", "xyz"), []byte{0x01, 2, 'a', 'b', 3, 'x', 'y', 'z'}},
		{"put empty", EncodePut("", ""), []byte{0x01, 0, 0}},
		{"delete", EncodeDelete("ab"), []byte{0x02, 2, 'a', 'b'}},
		{"put 128-byte value", EncodePut("", string(make([]byte, 128)))[:4], []byte{0x01, 0, 0x80, 0x01}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !bytes.Equal(tt.got, tt.want) {
				t.Fatalf("encoding = %#v, want %#v", tt.got, tt.want)
			}
		})
	}
}

func TestDecodeCommandMalformed(t *testing.T) {
	put := EncodePut("key", "value")
	del := EncodeDelete("key")
	tests := []struct {
		name string
		in   []byte
	}{
		{"nil", nil},
		{"empty", []byte{}},
		{"unknown op 0", []byte{0x00, 1, 'k'}},
		{"unknown op 3", []byte{0x03, 1, 'k'}},
		{"put without key length", []byte{0x01}},
		{"put key truncated", []byte{0x01, 5, 'k', 'e'}},
		{"put without value length", []byte{0x01, 1, 'k'}},
		{"put value truncated", put[:len(put)-1]},
		{"put trailing byte", append(append([]byte{}, put...), 0)},
		{"delete without key length", []byte{0x02}},
		{"delete key truncated", del[:len(del)-1]},
		{"delete trailing byte", append(append([]byte{}, del...), 'x')},
		{"length varint truncated", []byte{0x02, 0x80}},
		{"length overflows 64 bits", append(append([]byte{0x02}, bytes.Repeat([]byte{0xff}, 9)...), 0x02)},
		{"length MaxInt64 past end", []byte{0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f}},
		// 2^64-1 would become -1 if converted to int before the bounds check.
		{"length wraps int", []byte{0x02, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := DecodeCommand(tt.in)
			if !errors.Is(err, ErrMalformedCommand) {
				t.Fatalf("DecodeCommand(%#v) = %+v, %v; want ErrMalformedCommand", tt.in, c, err)
			}
			if c != (Command{}) {
				t.Fatalf("DecodeCommand(%#v) returned %+v with the error, want the zero Command", tt.in, c)
			}
		})
	}
}

// TestDecodeCommandDoesNotRetain checks that the decoded strings do not
// alias the input: raft.StateMachine.Apply must not retain its command.
func TestDecodeCommandDoesNotRetain(t *testing.T) {
	b := EncodePut("key", "value")
	c, err := DecodeCommand(b)
	if err != nil {
		t.Fatal(err)
	}
	for i := range b {
		b[i] = 'z'
	}
	if c.Key != "key" || c.Value != "value" {
		t.Fatalf("after overwriting the input, decoded command is %+v", c)
	}
}

func TestOpString(t *testing.T) {
	for op, want := range map[Op]string{OpPut: "put", OpDelete: "delete", 7: "Op(7)"} {
		if got := op.String(); got != want {
			t.Errorf("Op(%d).String() = %q, want %q", uint8(op), got, want)
		}
	}
}
