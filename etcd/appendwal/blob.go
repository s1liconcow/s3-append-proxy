package appendwal

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

const chunkBytes = 1 << 20

// A Ready batch or an incoming backend snapshot can exceed one append. Chunks
// are immutable; only the conditional journal record makes them reachable.
type blob struct {
	ID     string `json:"id"`
	Length int64  `json:"length"`
	Hash   string `json:"sha256"`
}

func (j *Journal) chunk(id string, index int64) string {
	return fmt.Sprintf("%s/blobs/%s/%016x", j.base, id, index)
}

func (j *Journal) upload(ctx context.Context, src io.Reader) (*blob, error) {
	b := &blob{ID: rand.Text()}
	h := sha256.New()
	buf := make([]byte, chunkBytes)
	for {
		n, err := io.ReadFull(src, buf)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return nil, err
		}
		if n > 0 {
			if err := j.client.append(ctx, j.chunk(b.ID, b.Length/chunkBytes), b.ID, 0, 1, buf[:n]); err != nil {
				return nil, err
			}
			h.Write(buf[:n])
			b.Length += int64(n)
		}
		if err != nil {
			break
		}
	}
	if b.Length == 0 {
		return nil, fmt.Errorf("cannot publish an empty blob")
	}
	b.Hash = hex.EncodeToString(h.Sum(nil))
	return b, nil
}

func (j *Journal) download(ctx context.Context, b *blob, dest io.Writer) error {
	if b == nil || !component.MatchString(b.ID) || b.Length <= 0 || len(b.Hash) != sha256.Size*2 {
		return fmt.Errorf("invalid blob descriptor")
	}
	h := sha256.New()
	for offset := int64(0); offset < b.Length; {
		length := min(int64(chunkBytes), b.Length-offset)
		data, err := j.client.get(ctx, j.chunk(b.ID, offset/chunkBytes), length)
		if err != nil {
			return err
		}
		if int64(len(data)) != length {
			return fmt.Errorf("missing or incomplete chunk at %d", offset)
		}
		if _, err := io.Copy(io.MultiWriter(dest, h), bytes.NewReader(data)); err != nil {
			return err
		}
		offset += length
	}
	if hex.EncodeToString(h.Sum(nil)) != b.Hash {
		return fmt.Errorf("blob %s digest mismatch", b.ID)
	}
	return nil
}
