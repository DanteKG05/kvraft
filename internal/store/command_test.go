package store

import (
	"bytes"
	"errors"
	"math"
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
		{"request put", EncodeRequest("c1", 7, EncodePut("k", "v")),
			Command{Op: OpPut, Key: "k", Value: "v", ClientID: "c1", RequestID: 7}},
		{"request delete", EncodeRequest("c1", 8, EncodeDelete("k")),
			Command{Op: OpDelete, Key: "k", ClientID: "c1", RequestID: 8}},
		{"request ID 0", EncodeRequest("c1", 0, EncodeDelete("k")),
			Command{Op: OpDelete, Key: "k", ClientID: "c1"}},
		{"request largest ID", EncodeRequest("c1", math.MaxUint64, EncodeDelete("k")),
			Command{Op: OpDelete, Key: "k", ClientID: "c1", RequestID: math.MaxUint64}},
		{"request long invalid UTF-8 client ID", EncodeRequest("\xff"+long, 1, EncodeDelete("k")),
			Command{Op: OpDelete, Key: "k", ClientID: "\xff" + long, RequestID: 1}},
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
		{"request put", EncodeRequest("c1", 7, EncodePut("a", "x")),
			[]byte{0x03, 2, 'c', '1', 7, 0x01, 1, 'a', 1, 'x'}},
		{"request delete with a 2-byte request ID", EncodeRequest("c", 300, EncodeDelete("a")),
			[]byte{0x03, 1, 'c', 0xac, 0x02, 0x02, 1, 'a'}},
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
		{"unknown op 4", []byte{0x04, 1, 'k'}},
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
		{"request without client ID length", []byte{0x03}},
		{"request client ID truncated", []byte{0x03, 5, 'c'}},
		{"request empty client ID", EncodeRequest("", 1, del)},
		{"request without request ID", []byte{0x03, 1, 'c'}},
		{"request ID varint truncated", []byte{0x03, 1, 'c', 0x80}},
		{"request ID overflows 64 bits", append(append([]byte{0x03, 1, 'c'}, bytes.Repeat([]byte{0xff}, 9)...), 0x02)},
		{"request without command", EncodeRequest("c", 1, nil)},
		{"request with unknown op", EncodeRequest("c", 1, []byte{0x09})},
		{"request inside a request", EncodeRequest("c", 2, EncodeRequest("c", 1, del))},
		{"request command truncated", EncodeRequest("c", 1, put[:len(put)-1])},
		{"request trailing byte", append(EncodeRequest("c", 1, del), 'x')},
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
	b := EncodeRequest("client", 1, EncodePut("key", "value"))
	c, err := DecodeCommand(b)
	if err != nil {
		t.Fatal(err)
	}
	for i := range b {
		b[i] = 'z'
	}
	if c.Key != "key" || c.Value != "value" || c.ClientID != "client" {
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
