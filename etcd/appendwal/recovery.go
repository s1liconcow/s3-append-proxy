package appendwal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// These WAL files and the bbolt backend are a disposable materialization for
// the etcd state machine. The journal retains entries from bootstrap, including
// overwritten Raft suffixes. The upstream WAL reader resolves those suffixes.
type recovery struct {
	dir      string
	wal      *wal.WAL
	database *blob
}

func (r *recovery) close() error {
	if r.wal == nil {
		return nil
	}
	err := r.wal.Close()
	r.wal = nil
	return err
}

func (r *recovery) apply(ctx context.Context, j *Journal, f *frame) error {
	if (f.Blob != nil) == (len(f.Inline) != 0) {
		return errors.New("expected one Ready payload")
	}
	data := f.Inline
	if f.Blob != nil {
		var buf bytes.Buffer
		if err := j.download(ctx, f.Blob, &buf); err != nil {
			return err
		}
		data = buf.Bytes()
	}
	var b batch
	if err := json.Unmarshal(data, &b); err != nil {
		return err
	}
	if r.wal == nil {
		var m etcdserverpb.Metadata
		if err := proto.Unmarshal(b.Metadata, &m); err != nil || m.GetNodeID() == 0 || m.GetClusterID() == 0 {
			return errors.New("missing etcd bootstrap identity")
		}
		if err := os.MkdirAll(filepath.Join(r.dir, "member", "snap"), 0700); err != nil {
			return err
		}
		w, err := wal.Create(zap.NewNop(), filepath.Join(r.dir, "member", "wal"), b.Metadata)
		if err != nil {
			return err
		}
		w.SetUnsafeNoFsync() // Crash recovery always starts in a fresh directory.
		r.wal = w
	} else if len(b.Metadata) > 0 {
		return errors.New("repeated etcd bootstrap identity")
	}
	state := new(raftpb.HardState)
	if err := proto.Unmarshal(b.State, state); err != nil {
		return err
	}
	if state.GetCommit() < j.state.GetCommit() || state.GetTerm() < j.state.GetTerm() {
		return errors.New("Raft hard state regressed")
	}
	if (len(b.Snapshot) > 0) != (b.Database != nil) {
		return errors.New("incomplete Raft snapshot")
	}
	if b.Database != nil {
		var sn raftpb.Snapshot
		if err := proto.Unmarshal(b.Snapshot, &sn); err != nil {
			return err
		}
		m := sn.GetMetadata()
		if m.GetIndex() == 0 || m.GetTerm() == 0 || m.GetConfState() == nil || m.GetIndex() > state.GetCommit() {
			return errors.New("invalid Raft snapshot metadata")
		}
		err := r.wal.SaveSnapshot(&walpb.Snapshot{Index: m.Index, Term: m.Term, ConfState: m.ConfState})
		if err != nil {
			return err
		}
		r.database = b.Database
	}
	var entries []*raftpb.Entry
	for _, data := range b.Entries {
		entry := new(raftpb.Entry)
		if err := proto.Unmarshal(data, entry); err != nil {
			return err
		}
		entries = append(entries, entry)
	}
	if err := r.wal.Save(state, entries); err != nil {
		return err
	}
	j.state = state
	return nil
}

func (r *recovery) finish(ctx context.Context, j *Journal) error {
	if err := r.close(); err != nil {
		return err
	}
	if r.database == nil {
		return nil
	}
	f, err := os.OpenFile(filepath.Join(r.dir, "member", "snap", "db"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = j.download(ctx, r.database, f)
	return errors.Join(err, f.Close())
}
