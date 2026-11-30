package mcp

import (
	"context"
	"os"
	"time"
)

type fileStamp struct {
	info os.FileInfo
	err  string
}

func stamp(path string) fileStamp {
	info, err := os.Stat(path)
	if err != nil && !os.IsNotExist(err) {
		return fileStamp{err: err.Error()}
	}
	return fileStamp{info: info}
}

func (s fileStamp) equals(other fileStamp) bool {
	if s.err != other.err {
		return false
	}
	if s.info == nil || other.info == nil {
		return s.info == nil && other.info == nil
	}
	return os.SameFile(s.info, other.info) && s.info.ModTime().Equal(other.info.ModTime()) && s.info.Size() == other.info.Size() && s.info.Mode() == other.info.Mode()
}

// Poll the path, not an open descriptor: there may be no parent directory yet,
// and editors often replace the original inode with an atomic rename.
func watchConfig(ctx context.Context, path string, previous fileStamp, reload func()) {
	const debounce = 300 * time.Millisecond
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	var changed time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			next := stamp(path)
			if !previous.equals(next) {
				previous = next
				changed = time.Now()
			} else if !changed.IsZero() && time.Since(changed) >= debounce {
				changed = time.Time{}
				reload()
			}
		}
	}
}
