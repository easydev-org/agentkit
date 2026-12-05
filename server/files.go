// FILE operations: small ones (stat/list/read/write/delete/move/copy) answered inline, and large
// ones STREAMED (open_read + pull, open_write + chunks + close) so the agent holds one chunk at a
// time at any file size.

package server

import (
	"crypto/sha256"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// resolve maps an in-agent path to a real one: a relative path is joined to the agent's root, an
// absolute path is used as-is. (Like easyworker's filesvc: the agent may touch any path it can reach;
// the boundary is who can reach the agent, not a path jail.)
func (a *Agent) resolve(p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(a.root, p)
}

func (a *Agent) opFileStat(id uint64, b *agentkitpb.FileStatRequest) *agentkitpb.Frame {
	fi, err := os.Lstat(a.resolve(b.GetPath()))
	if err != nil {
		return errFrame(id, "not_found", err.Error())
	}
	return okFrame(id, &agentkitpb.Reply_FileStat{FileStat: &agentkitpb.FileStatReply{
		Size: uint64(fi.Size()), Mode: uint32(fi.Mode()), MtimeUnix: fi.ModTime().Unix(),
		IsDir: fi.IsDir(), Symlink: fi.Mode()&os.ModeSymlink != 0,
	}})
}

func (a *Agent) opFileList(id uint64, b *agentkitpb.FileListRequest) *agentkitpb.Frame {
	root := a.resolve(b.GetPath())
	fi, err := os.Stat(root)
	if err != nil {
		return errFrame(id, "not_found", err.Error())
	}
	if !fi.IsDir() {
		return okFrame(id, &agentkitpb.Reply_FileList{FileList: &agentkitpb.FileListReply{
			IsDir: false, Entries: []*agentkitpb.DirEntry{entry(".", fi)}}})
	}
	depth := int(b.GetDepth())
	if depth <= 0 {
		depth = 1
	}
	limit := int(b.GetLimit())
	if limit <= 0 {
		limit = 5000
	}

	entries := make([]*agentkitpb.DirEntry, 0, 64)
	truncated := false
	var walk func(dir, rel string, level int)
	walk = func(dir, rel string, level int) {
		if truncated {
			return
		}
		items, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		sort.Slice(items, func(i, j int) bool { return items[i].Name() < items[j].Name() })
		for _, it := range items {
			if len(entries) >= limit {
				truncated = true
				return
			}
			info, _ := it.Info()
			if info == nil {
				info, _ = os.Lstat(filepath.Join(dir, it.Name()))
			}
			childRel := filepath.Join(rel, it.Name())
			e := entry(childRel, info)
			e.Name = it.Name()
			entries = append(entries, e)
			if it.IsDir() && level < depth {
				walk(filepath.Join(dir, it.Name()), childRel, level+1)
			}
		}
	}
	walk(root, "", 1)
	return okFrame(id, &agentkitpb.Reply_FileList{FileList: &agentkitpb.FileListReply{
		IsDir: true, Entries: entries, Truncated: truncated}})
}

func entry(rel string, fi os.FileInfo) *agentkitpb.DirEntry {
	if fi == nil {
		return &agentkitpb.DirEntry{Path: rel, Name: filepath.Base(rel)}
	}
	return &agentkitpb.DirEntry{
		Path: rel, Name: filepath.Base(rel), Size: uint64(fi.Size()), Mode: uint32(fi.Mode()),
		IsDir: fi.IsDir(), Symlink: fi.Mode()&os.ModeSymlink != 0, MtimeUnix: fi.ModTime().Unix(),
	}
}

func (a *Agent) opFileRead(id uint64, b *agentkitpb.FileReadRequest) *agentkitpb.Frame {
	f, err := os.Open(a.resolve(b.GetPath()))
	if err != nil {
		return errFrame(id, "not_found", err.Error())
	}
	defer f.Close()

	var size uint64
	if fi, e := f.Stat(); e == nil {
		size = uint64(fi.Size())
	}
	if b.GetOffset() > 0 {
		if _, e := f.Seek(int64(b.GetOffset()), io.SeekStart); e != nil {
			return errFrame(id, "bad_body", e.Error())
		}
	}
	count := int64(b.GetCount())
	if count <= 0 {
		count = int64(size) - int64(b.GetOffset())
	}
	buf := make([]byte, count)
	n, _ := io.ReadFull(f, buf)
	eof := b.GetOffset()+uint64(n) >= size
	return okFrame(id, &agentkitpb.Reply_FileRead{FileRead: &agentkitpb.FileReadReply{
		Data: buf[:n], Eof: eof, Size: size}})
}

func (a *Agent) opFileWrite(id uint64, b *agentkitpb.FileWriteRequest) *agentkitpb.Frame {
	path := a.resolve(b.GetPath())
	os.MkdirAll(filepath.Dir(path), 0o755)
	flags := os.O_CREATE | os.O_WRONLY
	if b.GetAppend() {
		flags |= os.O_APPEND
	} else {
		flags |= os.O_TRUNC
	}
	mode := os.FileMode(0o644)
	if b.GetMode() != 0 {
		mode = os.FileMode(b.GetMode())
	}
	f, err := os.OpenFile(path, flags, mode)
	if err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	defer f.Close()
	n, err := f.Write(b.GetData())
	if err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	return okFrame(id, &agentkitpb.Reply_FileWrite{FileWrite: &agentkitpb.FileWriteReply{Wrote: uint64(n)}})
}

func (a *Agent) opFileDelete(id uint64, b *agentkitpb.FileDeleteRequest) *agentkitpb.Frame {
	path := a.resolve(b.GetPath())
	if b.GetRecursive() {
		if err := os.RemoveAll(path); err != nil {
			return errFrame(id, "bad_body", err.Error())
		}
		return okFrame(id, &agentkitpb.Reply_FileDelete{FileDelete: &agentkitpb.FileDeleteReply{Removed: true}})
	}
	if err := os.Remove(path); err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	return okFrame(id, &agentkitpb.Reply_FileDelete{FileDelete: &agentkitpb.FileDeleteReply{Removed: true}})
}

func (a *Agent) opFileMove(id uint64, b *agentkitpb.FileMoveRequest) *agentkitpb.Frame {
	to := a.resolve(b.GetTo())
	os.MkdirAll(filepath.Dir(to), 0o755)
	if err := os.Rename(a.resolve(b.GetFrom()), to); err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	return okFrame(id, &agentkitpb.Reply_FileMove{FileMove: &agentkitpb.FileMoveReply{Moved: true}})
}

func (a *Agent) opFileCopy(id uint64, b *agentkitpb.FileCopyRequest) *agentkitpb.Frame {
	n, err := copyPath(a.resolve(b.GetFrom()), a.resolve(b.GetTo()), b.GetRecursive())
	if err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	return okFrame(id, &agentkitpb.Reply_FileCopy{FileCopy: &agentkitpb.FileCopyReply{Bytes: n}})
}

func copyPath(from, to string, recursive bool) (uint64, error) {
	fi, err := os.Stat(from)
	if err != nil {
		return 0, err
	}
	if fi.IsDir() {
		if !recursive {
			return 0, os.ErrInvalid
		}
		var total uint64
		err := filepath.Walk(from, func(p string, info os.FileInfo, e error) error {
			if e != nil {
				return e
			}
			rel, _ := filepath.Rel(from, p)
			dst := filepath.Join(to, rel)
			if info.IsDir() {
				return os.MkdirAll(dst, 0o755)
			}
			n, e := copyFile(p, dst, info.Mode())
			total += n
			return e
		})
		return total, err
	}
	os.MkdirAll(filepath.Dir(to), 0o755)
	return copyFile(from, to, fi.Mode())
}

func copyFile(from, to string, mode os.FileMode) (uint64, error) {
	src, err := os.Open(from)
	if err != nil {
		return 0, err
	}
	defer src.Close()
	dst, err := os.OpenFile(to, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return 0, err
	}
	defer dst.Close()
	n, err := io.Copy(dst, src)
	return uint64(n), err
}

// ---- streamed transfer ----

// stream is one open large-file transfer.
type stream struct {
	f     *os.File
	mode  agentkitpb.StreamMode
	bytes uint64
	h     hash.Hash // sha256 for a WRITE stream
}

func (a *Agent) opFileOpen(id uint64, path string, mode agentkitpb.StreamMode) *agentkitpb.Frame {
	real := a.resolve(path)
	flag := os.O_RDONLY
	if mode == agentkitpb.StreamMode_WRITE {
		flag = os.O_CREATE | os.O_WRONLY | os.O_TRUNC
		os.MkdirAll(filepath.Dir(real), 0o755)
	}
	f, err := os.OpenFile(real, flag, 0o644)
	if err != nil {
		return errFrame(id, "bad_body", err.Error())
	}
	st := &stream{f: f, mode: mode}
	if mode == agentkitpb.StreamMode_WRITE {
		st.h = sha256.New()
	}
	a.mu.Lock()
	a.nextID++
	sid := a.nextID
	a.streams[sid] = st
	a.mu.Unlock()

	var size uint64
	if mode == agentkitpb.StreamMode_READ {
		if fi, e := f.Stat(); e == nil {
			size = uint64(fi.Size())
		}
	}
	return okFrame(id, &agentkitpb.Reply_FileOpen{FileOpen: &agentkitpb.FileOpenReply{
		Stream: sid, Size: size, Mode: mode}})
}

// opFilePull answers with ONE Chunk frame (not a Reply): at most `max` bytes at `offset`, eof when the
// read was short. The host pulls the next chunk only after consuming this one, so the agent holds at
// most one chunk at any file size.
func (a *Agent) opFilePull(id uint64, b *agentkitpb.FilePullRequest) *agentkitpb.Frame {
	a.mu.Lock()
	st := a.streams[b.GetStream()]
	a.mu.Unlock()
	if st == nil || st.mode != agentkitpb.StreamMode_READ {
		return errFrame(id, "no_stream", "no read stream")
	}
	sz := b.GetMax()
	if sz == 0 {
		sz = 4 << 20
	}
	buf := make([]byte, sz)
	n, err := st.f.ReadAt(buf, int64(b.GetOffset()))
	if err != nil && err != io.EOF && n == 0 {
		return errFrame(id, "bad_body", err.Error())
	}
	eof := int64(n) < int64(sz)
	return &agentkitpb.Frame{Id: id, Msg: &agentkitpb.Frame_Chunk{Chunk: &agentkitpb.Chunk{
		Stream: b.GetStream(), Offset: b.GetOffset(), Eof: eof, Data: buf[:n]}}}
}

// handleChunk writes one FileChunk into its open WRITE stream and acknowledges it. A chunk carries no
// Request; it is data for a stream the host already opened. The ack is flow control: the host sends
// one chunk, waits for this reply, sends the next (window = 1).
func (a *Agent) handleChunk(f *agentkitpb.Frame) *agentkitpb.Frame {
	ch := f.GetChunk()
	if ch == nil {
		return errFrame(f.GetId(), "bad_frame", "frame carries no `chunk`")
	}
	a.mu.Lock()
	st := a.streams[ch.GetStream()]
	a.mu.Unlock()
	if st == nil || st.mode != agentkitpb.StreamMode_WRITE {
		return errFrame(f.GetId(), "no_stream", "no write stream")
	}
	if _, err := st.f.WriteAt(ch.GetData(), int64(ch.GetOffset())); err != nil {
		return errFrame(f.GetId(), "bad_body", err.Error())
	}
	st.bytes += uint64(len(ch.GetData()))
	if st.h != nil {
		st.h.Write(ch.GetData())
	}
	return okFrame(f.GetId(), nil)
}

func (a *Agent) opFileClose(id uint64, b *agentkitpb.FileCloseRequest) *agentkitpb.Frame {
	a.mu.Lock()
	st := a.streams[b.GetStream()]
	delete(a.streams, b.GetStream())
	a.mu.Unlock()
	if st == nil {
		return errFrame(id, "no_stream", "no stream")
	}
	_ = st.f.Sync()
	_ = st.f.Close()
	var sum []byte
	if st.h != nil {
		sum = st.h.Sum(nil)
	}
	return okFrame(id, &agentkitpb.Reply_FileClose{FileClose: &agentkitpb.FileCloseReply{
		Bytes: st.bytes, Sha256: sum}})
}
