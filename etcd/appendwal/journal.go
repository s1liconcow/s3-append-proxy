package appendwal

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	perPage     = 64
	inlineLimit = 32 << 10
	pageLimit   = perPage * (2*inlineLimit + 1024)
)

var component = regexp.MustCompile(`^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$`)

// A claim occupies a position even on a read-only restart. A writer displaced
// by another opener fails its next conditional publication or quorum tail read.
type frame struct {
	Version int    `json:"v"`
	Seq     uint64 `json:"seq"`
	Writer  string `json:"writer"`
	Kind    string `json:"kind"`
	Inline  []byte `json:"inline,omitempty"`
	Blob    *blob  `json:"blob,omitempty"`
}

type batch struct {
	Metadata []byte   `json:"member,omitempty"`
	State    []byte   `json:"hard_state"`
	Entries  [][]byte `json:"entries,omitempty"`
	Snapshot []byte   `json:"snapshot,omitempty"`
	Database *blob    `json:"database,omitempty"`
}

// The raft Ready loop owns this journal after Open and bootstrap complete.
type Journal struct {
	client       *client
	base, writer string
	seq          uint64
	offset       int64
	metadata     []byte
	state        *raftpb.HardState
}

func (j *Journal) page() string {
	return fmt.Sprintf("%s/pages/%016x", j.base, j.seq/perPage)
}

func (j *Journal) advance(n int) {
	j.offset += int64(n)
	j.seq++
	if j.seq%perPage == 0 {
		j.offset = 0
	}
}

func (j *Journal) publish(ctx context.Context, f frame) error {
	f.Version, f.Seq, f.Writer = 1, j.seq, j.writer
	body, err := json.Marshal(f)
	if err != nil {
		return err
	}
	body = append(body, '\n')
	id := fmt.Sprintf("%s-%d", j.writer, j.seq)
	if err := j.client.append(ctx, j.page(), id, j.offset, j.seq%perPage+1, body); err != nil {
		return err
	}
	j.advance(len(body))
	return nil
}

// BootstrapMetadata attaches the cluster and member IDs to the first durable
// Ready. A crash before the first Ready leaves an uninitialized member.
func (j *Journal) BootstrapMetadata(metadata []byte) {
	j.metadata = bytes.Clone(metadata)
}

func (j *Journal) Persist(rd raft.Ready, snapshotFile func(uint64) (string, error)) error {
	ctx := context.Background()
	state := j.state
	hasState := !raft.IsEmptyHardState(rd.HardState)
	if hasState {
		state = rd.HardState
	}
	commit := state.GetCommit()
	if len(rd.CommittedEntries) > 0 {
		commit = max(commit, rd.CommittedEntries[len(rd.CommittedEntries)-1].GetIndex())
	}
	hasSnap := !raft.IsEmptySnap(rd.Snapshot)
	if hasSnap {
		commit = max(commit, rd.Snapshot.Metadata.GetIndex())
	}
	if !hasState && commit == state.GetCommit() && len(rd.Entries) == 0 && !hasSnap {
		if len(rd.ReadStates) == 0 && len(rd.Messages) == 0 && len(rd.CommittedEntries) == 0 {
			return nil
		}
		length, err := j.client.length(ctx, j.page())
		if err == nil && length != j.offset {
			return errors.New("Raft journal writer displaced")
		}
		return err
	}
	if commit < j.state.GetCommit() {
		return errors.New("Raft commit index regressed")
	}
	state = proto.CloneOf(state)
	state.Commit = new(commit)
	b := batch{Metadata: j.metadata}
	var err error
	b.State, err = proto.Marshal(state)
	if err != nil {
		return err
	}
	for _, entry := range rd.Entries {
		data, err := proto.Marshal(entry)
		if err != nil {
			return err
		}
		b.Entries = append(b.Entries, data)
	}
	if hasSnap {
		path, err := snapshotFile(rd.Snapshot.Metadata.GetIndex())
		if err != nil {
			return err
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		b.Database, err = j.upload(ctx, file)
		file.Close()
		if err != nil {
			return err
		}
		b.Snapshot, err = proto.Marshal(rd.Snapshot)
		if err != nil {
			return err
		}
	}
	data, err := json.Marshal(b)
	if err != nil {
		return err
	}
	f := frame{Kind: "ready"}
	if len(data) <= inlineLimit {
		f.Inline = data
	} else {
		f.Blob, err = j.upload(ctx, bytes.NewReader(data))
		if err != nil {
			return err
		}
	}
	if err := j.publish(ctx, f); err != nil {
		return err
	}
	j.metadata, j.state = nil, state
	return nil
}

// Open rebuilds an empty private member directory from the authoritative log,
// then claims the exact tail it replayed. Only a missing first page means new.
func Open(ctx context.Context, endpoint, token, name, dir string, create, allowHTTP bool) (*Journal, error) {
	if !component.MatchString(name) {
		return nil, errors.New("invalid journal name")
	}
	c, err := newClient(endpoint, token, allowHTTP)
	if err != nil {
		return nil, err
	}
	j := &Journal{client: c, base: "etcd/v1/" + name, writer: rand.Text(), state: &raftpb.HardState{}}
	cache := recovery{dir: dir}
	defer cache.close()
	var owner string
	for {
		data, err := c.get(ctx, j.page(), pageLimit)
		if err != nil {
			return nil, err
		}
		if j.seq == 0 && create != (len(data) == 0) {
			return nil, errors.New("create requires a fresh journal; reopen requires an existing journal")
		}
		for count := 0; len(data) > 0; count++ {
			line, rest, found := bytes.Cut(data, []byte{'\n'})
			if !found || count >= perPage {
				return nil, errors.New("invalid Raft journal page framing")
			}
			var f frame
			if err := json.Unmarshal(line, &f); err != nil {
				return nil, err
			}
			if f.Version != 1 || f.Seq != j.seq || !component.MatchString(f.Writer) {
				return nil, errors.New("invalid Raft journal sequence or identity")
			}
			switch f.Kind {
			case "claim":
				owner = f.Writer
				if f.Blob != nil || len(f.Inline) > 0 {
					return nil, errors.New("invalid Raft journal claim")
				}
			case "ready":
				if f.Writer != owner {
					return nil, errors.New("Ready from unclaimed writer")
				}
				if err := cache.apply(ctx, j, &f); err != nil {
					return nil, fmt.Errorf("recover Ready %d: %w", f.Seq, err)
				}
			default:
				return nil, errors.New("unknown Raft journal record")
			}
			j.advance(len(line) + 1)
			data = rest
		}
		if j.offset != 0 || j.seq == 0 {
			break
		}
		// An exact page boundary requires looking for its successor.
		length, err := c.length(ctx, j.page())
		if err != nil {
			return nil, err
		}
		if length == 0 {
			break
		}
	}
	if err := cache.finish(ctx, j); err != nil {
		return nil, err
	}
	if err := j.publish(ctx, frame{Kind: "claim"}); err != nil {
		return nil, err
	}
	return j, nil
}
