package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"os"
	"path/filepath"
)

// This file is the log half of FilePersister (DECISIONS.md D017): the log
// lives in a file of its own, <state path>.log, as an append-only sequence
// of records.
//
// File format, all integers big-endian:
//
//	file    = header record*
//	header  = "KVRL" 0x01                      (magic and format version)
//	record  = n       4 bytes   length of payload
//	          lenCRC  4 bytes   CRC-32 (IEEE) of the 4 length bytes
//	          payload n bytes
//	          crc     4 bytes   CRC-32 (IEEE) of the length bytes and the payload
//	payload = from    8 bytes   index of the first entry the record stores
//	          count   4 bytes   number of entries
//	          entry*count
//	entry   = term    8 bytes
//	          size    4 bytes   0 for a nil command, otherwise len(command)+1
//	          command size-1 bytes
//
// One record is one Persister.AppendEntries call: "delete the stored entries
// at index from and after, then store these". The stored log is what
// replaying every record in order gives. Because a call is one record, it
// is one write followed by one fsync, and a crash leaves the record either
// complete or cut short, never half applied: the truncation and the entries
// that replace it stand or fall together.
//
// The extra CRC on the length is what tells damage from a crash. A crash can
// only cut the end of the file, so a record that runs past the end of the
// file, or a last record whose checksum fails, is the unfinished write of
// the call that was in flight, which was never acknowledged: it is dropped.
// A checksum failure anywhere else, or a length that fails its own check,
// cannot come from a crash; it would make the node forget entries it
// acknowledged, so it is an error.

const (
	logMagic      = "KVRL"
	logVersion    = 1
	logHeaderSize = len(logMagic) + 1
	// A record's length and its checksum, before the payload.
	recordPrefixSize = 4 + 4
	// The checksum after the payload.
	recordSuffixSize = 4
	// from, count.
	payloadPrefixSize = 8 + 4
)

// errCorruptLog is wrapped by the errors that report a log file that is
// damaged and not merely unfinished.
var errCorruptLog = errors.New("corrupt log file")

// logFile is the part of *os.File that FilePersister uses on its log file,
// so that a test can make a write or an fsync fail.
type logFile interface {
	WriteAt(b []byte, off int64) (int, error)
	Truncate(size int64) error
	Sync() error
	Close() error
}

// encodeLogRecord returns the bytes of the record for AppendEntries(from,
// entries). It fails for a call no node makes (an index below 1, a negative
// term) or a record that the format cannot express, so that the file never
// holds something LoadLog would refuse.
func encodeLogRecord(from int, entries []LogEntry) ([]byte, error) {
	if from < 1 {
		return nil, fmt.Errorf("raft: cannot store entries from index %d: indices start at 1", from)
	}
	if uint64(len(entries)) > math.MaxUint32 {
		return nil, fmt.Errorf("raft: cannot store %d entries in one call", len(entries))
	}
	size := payloadPrefixSize
	for i, e := range entries {
		if e.Term < 0 {
			return nil, fmt.Errorf("raft: cannot store entry %d with negative term %d", from+i, e.Term)
		}
		if uint64(len(e.Command)) >= math.MaxUint32 {
			return nil, fmt.Errorf("raft: cannot store a command of %d bytes", len(e.Command))
		}
		size += 8 + 4 + len(e.Command)
	}
	if uint64(size) > math.MaxUint32 {
		return nil, fmt.Errorf("raft: cannot store %d bytes in one call", size)
	}

	b := make([]byte, 0, recordPrefixSize+size+recordSuffixSize)
	b = binary.BigEndian.AppendUint32(b, uint32(size))
	b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b[:4]))
	b = binary.BigEndian.AppendUint64(b, uint64(from))
	b = binary.BigEndian.AppendUint32(b, uint32(len(entries)))
	for _, e := range entries {
		b = binary.BigEndian.AppendUint64(b, uint64(e.Term))
		if e.Command == nil {
			b = binary.BigEndian.AppendUint32(b, 0)
			continue
		}
		b = binary.BigEndian.AppendUint32(b, uint32(len(e.Command))+1)
		b = append(b, e.Command...)
	}
	// The checksum covers the length too, so a record cannot be matched
	// with the payload of another.
	return binary.BigEndian.AppendUint32(b, recordChecksum(b[:4], b[recordPrefixSize:])), nil
}

// recordChecksum is the CRC-32 that ends a record: it covers the length
// bytes and the payload, so a payload cannot be matched with another length.
func recordChecksum(length, payload []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(length), crc32.IEEETable, payload)
}

// decodeLogPayload is the inverse of the payload part of encodeLogRecord.
func decodeLogPayload(p []byte) (from int, entries []LogEntry, err error) {
	if len(p) < payloadPrefixSize {
		return 0, nil, fmt.Errorf("payload of %d bytes is shorter than its %d-byte prefix", len(p), payloadPrefixSize)
	}
	f := binary.BigEndian.Uint64(p)
	count := binary.BigEndian.Uint32(p[8:])
	if f < 1 || f > math.MaxInt {
		return 0, nil, fmt.Errorf("first index %d is out of range", f)
	}
	p = p[payloadPrefixSize:]
	// Each entry takes at least 12 bytes, which bounds the allocation by the
	// size of the file, whatever count claims.
	if uint64(count) > uint64(len(p))/12 {
		return 0, nil, fmt.Errorf("%d entries do not fit in %d bytes", count, len(p))
	}
	entries = make([]LogEntry, 0, count)
	for i := uint32(0); i < count; i++ {
		if len(p) < 12 {
			return 0, nil, fmt.Errorf("entry %d is cut short", i)
		}
		term := binary.BigEndian.Uint64(p)
		size := binary.BigEndian.Uint32(p[8:])
		p = p[12:]
		if term > math.MaxInt {
			return 0, nil, fmt.Errorf("entry %d has term %d, out of range", i, term)
		}
		e := LogEntry{Term: int(term)}
		if size > 0 {
			n := uint64(size) - 1
			if n > uint64(len(p)) {
				return 0, nil, fmt.Errorf("entry %d claims a %d-byte command, %d bytes remain", i, n, len(p))
			}
			e.Command = bytes.Clone(p[:n])
			if e.Command == nil {
				e.Command = []byte{}
			}
			p = p[n:]
		}
		entries = append(entries, e)
	}
	if len(p) != 0 {
		return 0, nil, fmt.Errorf("%d bytes left over after the last entry", len(p))
	}
	return int(f), entries, nil
}

// replayLog returns the log that data, the contents of a log file, stores,
// and valid, the length of the prefix of data that holds the header and
// complete records. valid < len(data) means the file ends in the unfinished
// write of a crash; the caller decides whether to cut it off. A file that
// is not a valid log is an error wrapping errCorruptLog.
func replayLog(data []byte) (log []LogEntry, valid int, err error) {
	header := logMagic + string([]byte{logVersion})
	if len(data) < logHeaderSize {
		// Empty, or a crash while the header was being written.
		if !bytes.HasPrefix([]byte(header), data) {
			return nil, 0, fmt.Errorf("%w: bad magic %q", errCorruptLog, data)
		}
		return nil, 0, nil
	}
	if string(data[:len(logMagic)]) != logMagic {
		return nil, 0, fmt.Errorf("%w: bad magic %q", errCorruptLog, data[:len(logMagic)])
	}
	if v := data[len(logMagic)]; v != logVersion {
		return nil, 0, fmt.Errorf("%w: unsupported version %d", errCorruptLog, v)
	}

	pos := logHeaderSize
	for pos < len(data) {
		rest := data[pos:]
		if len(rest) < recordPrefixSize {
			break // the crash cut the length itself
		}
		if got, want := crc32.ChecksumIEEE(rest[:4]), binary.BigEndian.Uint32(rest[4:]); got != want {
			return nil, 0, fmt.Errorf("%w: record at offset %d: the length fails its checksum; the valid records end at offset %d, and the file can be cut back to that length by hand",
				errCorruptLog, pos, pos)
		}
		n := uint64(binary.BigEndian.Uint32(rest))
		total := uint64(recordPrefixSize) + n + recordSuffixSize
		if total > uint64(len(rest)) {
			break // the crash cut the payload or the checksum
		}
		payload := rest[recordPrefixSize : recordPrefixSize+int(n)]
		want := binary.BigEndian.Uint32(rest[recordPrefixSize+int(n):])
		if got := recordChecksum(rest[:4], payload); got != want {
			if total == uint64(len(rest)) {
				break // the last record, written but not completely
			}
			return nil, 0, fmt.Errorf("%w: record at offset %d: checksum %08x, record says %08x", errCorruptLog, pos, got, want)
		}
		from, entries, err := decodeLogPayload(payload)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: record at offset %d: %v", errCorruptLog, pos, err)
		}
		if from > len(log)+1 {
			return nil, 0, fmt.Errorf("%w: record at offset %d stores from index %d, but only %d entries precede it",
				errCorruptLog, pos, from, len(log))
		}
		log = append(log[:from-1], entries...)
		pos += int(total)
	}
	return log, pos, nil
}

// readLogLocked reads and replays the log file, and remembers how many
// entries it holds and how long its valid part is. It does not create or
// change the file. The caller holds p.mu.
func (p *FilePersister) readLogLocked() ([]LogEntry, error) {
	data, err := os.ReadFile(p.logPath())
	if errors.Is(err, fs.ErrNotExist) {
		p.logValid, p.logOnDisk = 0, 0
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("raft: loading log: %w", err)
	}
	log, valid, err := replayLog(data)
	if err != nil {
		return nil, fmt.Errorf("raft: loading log from %s: %w", p.logPath(), err)
	}
	p.logValid = int64(valid)
	p.logOnDisk = int64(len(data))
	return log, nil
}

// logPath is where the log is stored: the state file's path plus ".log".
func (p *FilePersister) logPath() string { return p.path + ".log" }

// LoadLog returns the stored log, first entry at index 1. It reads the file
// afresh, drops the unfinished record a crash may have left at its end (the
// file itself is repaired by the next AppendEntries), and fails, naming the
// file, if the file is damaged anywhere else.
func (p *FilePersister) LoadLog() ([]LogEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	log, err := p.readLogLocked()
	if err != nil {
		return nil, err
	}
	// The first AppendEntries does not need to read the file again.
	p.logLen, p.logKnown = len(log), true
	return log, nil
}

// Close closes the log file if it is open. A later call on the persister
// opens it again, so Close is for releasing the descriptor when the node
// that uses the persister stops, not a precondition of anything.
func (p *FilePersister) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.logF == nil {
		return nil
	}
	err := p.logF.Close()
	p.logF = nil
	if err != nil {
		return fmt.Errorf("raft: closing log: %w", err)
	}
	return nil
}

// AppendEntries implements Persister: the call becomes one record at the
// end of the log file, written and fsynced before it returns. If the write
// or the fsync fails, the file is cut back to its length before the call, so
// the stored log is as it was; if even that fails, the log file's state is
// unknown and every later call returns an error, which a node treats as a
// refusal to store anything (D016).
//
// A new file is created with its header, and the directory is fsynced so
// that the file itself survives a crash.
func (p *FilePersister) AppendEntries(from int, entries []LogEntry) error {
	record, err := encodeLogRecord(from, entries)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.logBroken != nil {
		return p.logBroken
	}
	if !p.logKnown {
		log, err := p.readLogLocked()
		if err != nil {
			return err
		}
		p.logLen = len(log)
		p.logKnown = true
	}
	if from > p.logLen+1 {
		return fmt.Errorf("raft: cannot store entries from index %d: the stored log has %d entries", from, p.logLen)
	}
	if len(entries) == 0 && from == p.logLen+1 {
		return nil // nothing to delete and nothing to add
	}
	if err := p.openLogLocked(); err != nil {
		return err
	}

	if _, err := p.logF.WriteAt(record, p.logValid); err != nil {
		return p.rollbackLocked(fmt.Errorf("raft: writing log: %w", err))
	}
	if err := p.logF.Sync(); err != nil {
		return p.rollbackLocked(fmt.Errorf("raft: syncing log: %w", err))
	}
	p.logValid += int64(len(record))
	p.logOnDisk = p.logValid
	p.logLen = from - 1 + len(entries)
	return nil
}

// openLogLocked opens the log file for writing on the first write, after
// readLogLocked has measured it: it creates the file or rewrites a header
// the crash cut short, and cuts an unfinished last record off, so that new
// records follow complete ones. The caller holds p.mu.
func (p *FilePersister) openLogLocked() error {
	if p.logF != nil {
		return nil
	}
	f, err := os.OpenFile(p.logPath(), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("raft: opening log: %w", err)
	}
	fail := func(err error) error {
		_ = f.Close()
		return fmt.Errorf("raft: opening log: %w", err)
	}
	// The bookkeeping changes only once the whole sequence has succeeded, so
	// that a retry after a failure starts from what is on disk.
	valid, onDisk := p.logValid, p.logOnDisk
	if valid == 0 {
		// New file, or one whose header was never completed.
		if err := f.Truncate(0); err != nil {
			return fail(err)
		}
		if _, err := f.WriteAt([]byte(logMagic+string([]byte{logVersion})), 0); err != nil {
			return fail(err)
		}
		valid = int64(logHeaderSize)
		onDisk = valid
	} else if onDisk > valid {
		if err := f.Truncate(valid); err != nil {
			return fail(err)
		}
		onDisk = valid
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := syncDir(filepath.Dir(p.path)); err != nil {
		return fail(fmt.Errorf("syncing directory: %w", err))
	}
	p.logValid, p.logOnDisk = valid, onDisk
	p.logF = f
	return nil
}

// rollbackLocked cuts the log file back to its last good length after a
// failed write or fsync and returns cause. If it cannot, it marks the log
// broken.
func (p *FilePersister) rollbackLocked(cause error) error {
	err := p.logF.Truncate(p.logValid)
	if err == nil {
		err = p.logF.Sync()
	}
	if err != nil {
		p.logBroken = fmt.Errorf("raft: log file is in an unknown state after %v; rollback failed: %w", cause, err)
		return p.logBroken
	}
	return cause
}
