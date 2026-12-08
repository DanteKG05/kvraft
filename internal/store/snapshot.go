package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
)

// This file holds the snapshot side of Store: the serialized form of its
// replicated state (DECISIONS.md D023). The format is described in the
// package documentation.

// ErrMalformedSnapshot is returned by Restore for bytes that are not exactly
// one well-formed snapshot.
var ErrMalformedSnapshot = errors.New("store: malformed snapshot")

// snapshotVersion is the first byte of a snapshot. Unlike commands (D013),
// whose new kinds get new op bytes, a snapshot is one record of the whole
// state, and a later version may add a section to it.
const snapshotVersion byte = 1

// Snapshot returns the store's replicated state as bytes: the map, the table
// of client sessions (D020) and LastApplied, all taken at one instant, so a
// concurrent Apply is either wholly in the snapshot or not in it. Restore
// reads the bytes back. The encoding is deterministic: replicas in the same
// state produce the same bytes.
func (s *Store) Snapshot() []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// An upper bound, so that encoding does not reallocate while the lock is
	// held. A length or a request ID takes at most MaxVarintLen64 bytes, and
	// usually one or two.
	size := 1 + 3*binary.MaxVarintLen64
	for k, v := range s.data {
		size += len(k) + len(v) + 2*binary.MaxVarintLen32
	}
	for id := range s.sessions {
		size += len(id) + binary.MaxVarintLen32 + binary.MaxVarintLen64
	}
	b := make([]byte, 0, size)
	b = append(b, snapshotVersion)
	b = binary.AppendUvarint(b, uint64(s.lastApplied))

	b = binary.AppendUvarint(b, uint64(len(s.data)))
	for _, k := range slices.Sorted(maps.Keys(s.data)) {
		b = appendString(b, k)
		b = appendString(b, s.data[k])
	}

	b = binary.AppendUvarint(b, uint64(len(s.sessions)))
	for _, id := range slices.Sorted(maps.Keys(s.sessions)) {
		b = appendString(b, id)
		b = binary.AppendUvarint(b, s.sessions[id])
	}
	return b
}

// Restore replaces the store's map, client sessions and LastApplied with the
// state in data, which must come from Snapshot. It is meant for a replica that
// is catching up from a snapshot or starting from one, before it applies the
// entries after the snapshot's index.
//
// Restore is strict, as DecodeCommand is: it returns an error wrapping
// ErrMalformedSnapshot, and leaves the store as it was, for an unknown
// version, a truncated or oversized length or number, a number written with
// more bytes than it needs, bytes left over, keys or client IDs that are not
// in strictly increasing order, an empty client ID (Apply never records one),
// a non-empty state with a LastApplied of 0, or a LastApplied that does not
// fit an int. Each state therefore has exactly one valid encoding. data is
// not retained.
func (s *Store) Restore(data []byte) error {
	r := snapshotReader{b: data}
	if len(data) == 0 {
		return fmt.Errorf("%w: empty", ErrMalformedSnapshot)
	}
	if r.byte() != snapshotVersion {
		return fmt.Errorf("%w: unknown version %d", ErrMalformedSnapshot, data[0])
	}
	lastApplied := r.uvarint("last applied")
	if lastApplied > math.MaxInt {
		return fmt.Errorf("%w: last applied %d overflows an int", ErrMalformedSnapshot, lastApplied)
	}

	// A key or a client ID takes at least two bytes (its length, and a value
	// length or request ID), so a count above half of what is left cannot be
	// true. Checking it first keeps a corrupt count from sizing a huge map.
	keys := r.count("keys")
	kv := make(map[string]string, keys)
	var prev string
	for i := uint64(0); i < keys && r.err == nil; i++ {
		k := r.string("key")
		v := r.string("value")
		if r.err != nil {
			break
		}
		if i > 0 && k <= prev {
			return fmt.Errorf("%w: key %q after %q: keys must be strictly increasing", ErrMalformedSnapshot, k, prev)
		}
		prev = k
		kv[k] = v
	}

	clients := r.count("clients")
	sessions := make(map[string]uint64, clients)
	prev = ""
	for i := uint64(0); i < clients && r.err == nil; i++ {
		id := r.string("client ID")
		req := r.uvarint("request ID")
		if r.err != nil {
			break
		}
		switch {
		case id == "":
			return fmt.Errorf("%w: empty client ID", ErrMalformedSnapshot)
		case i > 0 && id <= prev:
			return fmt.Errorf("%w: client %q after %q: client IDs must be strictly increasing", ErrMalformedSnapshot, id, prev)
		}
		prev = id
		sessions[id] = req
	}

	if r.err != nil {
		return fmt.Errorf("%w: %v", ErrMalformedSnapshot, r.err)
	}
	if len(r.b) != 0 {
		return fmt.Errorf("%w: %d trailing bytes", ErrMalformedSnapshot, len(r.b))
	}
	if lastApplied == 0 && (len(kv) != 0 || len(sessions) != 0) {
		return fmt.Errorf("%w: last applied is 0 but the state is not empty", ErrMalformedSnapshot)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.data = kv
	s.sessions = sessions
	s.lastApplied = int(lastApplied)
	return nil
}

// snapshotReader reads the fields of a snapshot from b. The first problem it
// meets is kept in err and every later read returns a zero value, so the
// caller checks err once after a group of reads.
type snapshotReader struct {
	b   []byte
	err error
}

func (r *snapshotReader) byte() byte {
	if len(r.b) == 0 {
		r.err = errors.New("empty")
		return 0
	}
	c := r.b[0]
	r.b = r.b[1:]
	return c
}

// uvarint reads an unsigned varint. It refuses one written with more bytes
// than its value needs (binary.Uvarint accepts those), so that a snapshot has
// one encoding.
func (r *snapshotReader) uvarint(what string) uint64 {
	if r.err != nil {
		return 0
	}
	n, size := binary.Uvarint(r.b)
	switch {
	case size == 0:
		r.err = fmt.Errorf("%s is missing", what)
		return 0
	case size < 0:
		r.err = fmt.Errorf("%s overflows 64 bits", what)
		return 0
	case size != len(binary.AppendUvarint(nil, n)):
		r.err = fmt.Errorf("%s is not in its shortest form", what)
		return 0
	}
	r.b = r.b[size:]
	return n
}

// count reads the number of entries of a section, and fails if the bytes left
// cannot hold that many.
func (r *snapshotReader) count(what string) uint64 {
	n := r.uvarint(what)
	if r.err == nil && n > uint64(len(r.b))/2 {
		r.err = fmt.Errorf("%s count %d cannot fit in the %d bytes left", what, n, len(r.b))
		return 0
	}
	return n
}

// string reads a uvarint length and that many bytes, and returns them as a
// new string.
func (r *snapshotReader) string(what string) string {
	n := r.uvarint(what + " length")
	if r.err != nil {
		return ""
	}
	// Compare as uint64 so a huge length cannot wrap when converted to int.
	if n > uint64(len(r.b)) {
		r.err = fmt.Errorf("%s length %d exceeds the %d bytes left", what, n, len(r.b))
		return ""
	}
	s := string(r.b[:n])
	r.b = r.b[n:]
	return s
}
