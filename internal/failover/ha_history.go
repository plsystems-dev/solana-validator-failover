package failover

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"fmt"
	"os"
	"syscall"

	solanago "github.com/solana-foundation/solana-go/v2"
)

// Match the current Agave/Samba signed-envelope limit, not the old Tower buffer.
const nativeVoteHistoryMax = HistoryMaxSize

// ValidateNativeVoteHistoryFile is a read-only format/signature check used by
// fenced HA transitions. Upstream handles planned history transfer separately.
func ValidateNativeVoteHistoryFile(path, activeIdentity string) error {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() < 76 || info.Size() > nativeVoteHistoryMax {
		return fmt.Errorf("invalid native vote-history file type or size")
	}
	var header [76]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return err
	}
	bodySize := binary.LittleEndian.Uint64(header[68:76])
	if bodySize > uint64(nativeVoteHistoryMax-76) || bodySize > uint64(info.Size()-76) {
		return fmt.Errorf("invalid native vote-history body length")
	}
	// Map only the signed envelope. Standard-library Ed25519 hashes the slice
	// without copying it into a giant Go heap allocation. Read-only sequential
	// file pages remain reclaimable, including for the client's large limit.
	data, err := syscall.Mmap(fd, 0, int(bodySize)+76, syscall.PROT_READ, syscall.MAP_PRIVATE)
	if err != nil {
		return err
	}
	defer syscall.Munmap(data)
	_ = syscall.Madvise(data, syscall.MADV_SEQUENTIAL)
	if err := validateNativeVoteHistory(data, activeIdentity); err != nil {
		return err
	}
	after, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() != after.Size() || !info.ModTime().Equal(after.ModTime()) {
		return fmt.Errorf("native vote-history file changed during validation")
	}
	return nil
}

// validateNativeVoteHistory follows the current ag_vote_history_de envelope
// and collection layout. Both clients accept bytes after the signed envelope;
// the native decoder also ignores trailing bytes within its signed body.
// Native set-identity verifies again and imports the corresponding vote floor.
func validateNativeVoteHistory(data []byte, activeIdentity string) error {
	if len(data) < 76 || int64(len(data)) > nativeVoteHistoryMax {
		return fmt.Errorf("invalid native vote-history size %d", len(data))
	}
	bodySize := binary.LittleEndian.Uint64(data[68:76])
	if binary.LittleEndian.Uint32(data[:4]) != 0 || bodySize > uint64(len(data)-76) || bodySize > uint64(nativeVoteHistoryMax-76) {
		return fmt.Errorf("invalid native vote-history version or body length")
	}
	key, err := solanago.PublicKeyFromBase58(activeIdentity)
	if err != nil {
		return err
	}
	body := data[76 : 76+bodySize]
	if len(body) < 32 || !bytes.Equal(body[:32], key[:]) || !ed25519.Verify(ed25519.PublicKey(key[:]), body, data[4:68]) {
		return fmt.Errorf("invalid native vote-history signature or identity")
	}
	p := historyParser{data: body[32:]}
	p.slots()
	for n := p.count(40); n > 0; n-- {
		p.slot()
		p.skip(32)
	}
	for n := p.count(16); n > 0; n-- {
		p.slot()
		p.skip(p.count(32) * 32)
	}
	p.slots()
	p.slots()
	p.slots()
	for n := p.count(16); n > 0; n-- {
		p.slot()
		for votes := p.count(11); votes > 0; votes-- {
			tag := p.take(1)
			if len(tag) != 1 {
				break
			}
			p.u64()
			switch tag[0] {
			case 1, 4, 6:
				p.skip(32)
			case 2, 3, 5:
			default:
				p.err = fmt.Errorf("invalid native vote tag %d", tag[0])
			}
			p.skip(2)
		}
	}
	for n := p.count(40); n > 0; n-- {
		p.slot()
		p.skip(32)
	}
	for n := p.count(16); n > 0; n-- {
		p.slot()
		p.skip(p.count(40) * 40)
	}
	p.u64()
	if p.err != nil {
		return p.err
	}
	return nil
}

type historyParser struct {
	data []byte
	err  error
}

func (p *historyParser) take(n uint64) []byte {
	if p.err != nil {
		return nil
	}
	if n > uint64(len(p.data)) {
		p.err = fmt.Errorf("truncated native vote history")
		return nil
	}
	b := p.data[:n]
	p.data = p.data[n:]
	return b
}
func (p *historyParser) skip(n uint64) { p.take(n) }
func (p *historyParser) u64() uint64 {
	b := p.take(8)
	if len(b) != 8 {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}
func (p *historyParser) count(elementSize uint64) uint64 {
	n := p.u64()
	if p.err != nil {
		return 0
	}
	if n > uint64(len(p.data))/elementSize {
		p.err = fmt.Errorf("native vote-history count exceeds remaining data")
		return 0
	}
	return n
}
func (p *historyParser) slot() uint64 {
	slot := p.u64()
	return slot
}
func (p *historyParser) slots() {
	for n := p.count(8); n > 0; n-- {
		p.slot()
	}
}
