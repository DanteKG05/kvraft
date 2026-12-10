package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"os"
)

// This file is the snapshot half of FilePersister (DECISIONS.md D025): the
// snapshot lives in a file of its own, <state path>.snapshot, which holds one
// record and is replaced as a whole, as the state file is (D015).
//
// File format, all integers big-endian:
//
//	offset 0   4 bytes  magic "KVRN"
//	offset 4   1 byte   format version, currently 1
//	offset 5   8 bytes  lastIncludedIndex (uint64, 1 to math.MaxInt)
//	offset 13  8 bytes  lastIncludedTerm (uint64, 1 to math.MaxInt)
//	offset 21  8 bytes  n, the length of the data
//	offset 29  n bytes  the state machine's data
//	then       4 bytes  CRC-32 (IEEE) of everything before it
//
// A record is exactly 33+n bytes. Decoding rejects anything else.
const (
	snapshotMagic      = "KVRN"
	snapshotVersion    = 1
	snapshotHeaderSize = len(snapshotMagic) + 1 + 8 + 8 + 8
	snapshotTrailer    = 4 // CRC-32
)

// errCorruptSnapshot is wrapped by the errors LoadSnapshot returns for a file
// that is not a valid record.
var errCorruptSnapshot = errors.New("corrupt snapshot file")

// encodeSnapshot returns the file contents for s. It fails for a snapshot
// that checkSnapshot refuses.
func encodeSnapshot(s Snapshot) ([]byte, error) {
	if err := checkSnapshot(s); err != nil {
		return nil, err
	}
	b := make([]byte, 0, snapshotHeaderSize+len(s.Data)+snapshotTrailer)
	b = append(b, snapshotMagic...)
	b = append(b, snapshotVersion)
	b = binary.BigEndian.AppendUint64(b, uint64(s.LastIncludedIndex))
	b = binary.BigEndian.AppendUint64(b, uint64(s.LastIncludedTerm))
	b = binary.BigEndian.AppendUint64(b, uint64(len(s.Data)))
	b = append(b, s.Data...)
	return binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b)), nil
}

// decodeSnapshot is the inverse of encodeSnapshot. The Data of the result is
// a part of b, or nil if the record holds none.
func decodeSnapshot(b []byte) (Snapshot, error) {
	if len(b) < snapshotHeaderSize+snapshotTrailer {
		return Snapshot{}, fmt.Errorf("%w: %d bytes is shorter than the smallest record (%d)",
			errCorruptSnapshot, len(b), snapshotHeaderSize+snapshotTrailer)
	}
	if string(b[:len(snapshotMagic)]) != snapshotMagic {
		return Snapshot{}, fmt.Errorf("%w: bad magic %q", errCorruptSnapshot, b[:len(snapshotMagic)])
	}
	if v := b[len(snapshotMagic)]; v != snapshotVersion {
		return Snapshot{}, fmt.Errorf("%w: unsupported version %d", errCorruptSnapshot, v)
	}
	body, sum := b[:len(b)-snapshotTrailer], binary.BigEndian.Uint32(b[len(b)-snapshotTrailer:])
	if got := crc32.ChecksumIEEE(body); got != sum {
		return Snapshot{}, fmt.Errorf("%w: checksum %08x, record says %08x", errCorruptSnapshot, got, sum)
	}
	fields := b[len(snapshotMagic)+1:]
	index := binary.BigEndian.Uint64(fields)
	term := binary.BigEndian.Uint64(fields[8:])
	n := binary.BigEndian.Uint64(fields[16:])
	if index > math.MaxInt || term > math.MaxInt {
		return Snapshot{}, fmt.Errorf("%w: index %d or term %d is out of range", errCorruptSnapshot, index, term)
	}
	data := body[snapshotHeaderSize:]
	if n != uint64(len(data)) {
		return Snapshot{}, fmt.Errorf("%w: data length %d does not match the record's %d remaining bytes",
			errCorruptSnapshot, n, len(data))
	}
	s := Snapshot{LastIncludedIndex: int(index), LastIncludedTerm: int(term)}
	if len(data) > 0 {
		s.Data = data
	}
	if err := checkSnapshot(s); err != nil {
		return Snapshot{}, fmt.Errorf("%w: %v", errCorruptSnapshot, err)
	}
	return s, nil
}

// snapshotPath is where the snapshot is stored: the state file's path plus
// ".snapshot".
func (p *FilePersister) snapshotPath() string { return p.path + ".snapshot" }

// SaveSnapshot durably replaces the stored snapshot with s, the way SaveState
// replaces the state: a temporary file, an fsync, a rename and an fsync of
// the directory. An error before the rename leaves the previous snapshot in
// place. If the directory fsync after the rename fails, the file may already
// hold s although the call returned an error. A caller that treats the save
// as failed, and so keeps the log s covers, loses nothing by that: s is made
// of applied entries, which the log it kept still holds.
func (p *FilePersister) SaveSnapshot(s Snapshot) error {
	data, err := encodeSnapshot(s)
	if err != nil {
		return err
	}
	p.snapshotMu.Lock()
	defer p.snapshotMu.Unlock()
	if err := replaceFile(p.snapshotPath(), data); err != nil {
		return fmt.Errorf("raft: saving snapshot: %w", err)
	}
	return nil
}

// LoadSnapshot returns the stored snapshot, or the zero Snapshot if the file
// does not exist. A file that exists but is not a valid record is an error
// that names it, so that a node is never handed a damaged state, or an empty
// one in place of a state it saved.
func (p *FilePersister) LoadSnapshot() (Snapshot, error) {
	p.snapshotMu.Lock()
	defer p.snapshotMu.Unlock()
	data, err := os.ReadFile(p.snapshotPath())
	if errors.Is(err, fs.ErrNotExist) {
		return Snapshot{}, nil
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("raft: loading snapshot: %w", err)
	}
	s, err := decodeSnapshot(data)
	if err != nil {
		return Snapshot{}, fmt.Errorf("raft: loading snapshot from %s: %w", p.snapshotPath(), err)
	}
	return s, nil
}
