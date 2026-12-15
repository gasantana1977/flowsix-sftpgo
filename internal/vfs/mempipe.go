// Copyright (C) 2026 FlowSix
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published
// by the Free Software Foundation, version 3.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

// This file is a FlowSix addition to SFTPGo v2.8.0, dated 2026-12-14.

package vfs

import (
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/drakkan/sftpgo/v2/internal/logger"
)

// envStreamS3Uploads enables, when set to "1", uploads to S3 compatible
// backends through an in memory pipe instead of a temporary file
const envStreamS3Uploads = "SFTPGO_STREAM_S3_UPLOADS"

var (
	errMemPipeOffset   = errors.New("in memory pipe: only sequential access is supported")
	logStreamUploadsOn sync.Once
)

// createUploadPipeFn returns the pipe for an S3 upload. The in memory pipe keeps
// no history, so it cannot be used to resume an upload: in this case, or when the
// environment variable is not set, the upstream pipe is returned
func createUploadPipeFn(dirPath string, size int64, checks int) (pipeReaderAt, pipeWriterAt, error) {
	if checks&CheckResume != 0 || os.Getenv(envStreamS3Uploads) != "1" {
		return createPipeFn(dirPath, size)
	}
	logStreamUploadsOn.Do(func() {
		logger.Info(s3fsName, "", "uploads are streamed through memory, no temporary files (%s=1)", envStreamS3Uploads)
	})
	r, w := newMemPipe()
	return r, w, nil
}

// newMemPipe returns a synchronous in memory pipe: writes block until the
// data is consumed by the reader, so nothing is retained
func newMemPipe() (*memPipeReader, *memPipeWriter) {
	r, w := io.Pipe()
	return &memPipeReader{r: r}, &memPipeWriter{w: w}
}

type memPipeReader struct {
	r    *io.PipeReader
	mu   sync.Mutex
	read atomic.Int64
}

// Read implements io.Reader
func (p *memPipeReader) Read(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	n, err := p.r.Read(b)
	p.read.Add(int64(n))
	return n, err
}

// ReadAt implements io.ReaderAt for the next unread offset only
func (p *memPipeReader) ReadAt(b []byte, offset int64) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if offset != p.read.Load() {
		return 0, errMemPipeOffset
	}
	n, err := io.ReadFull(p.r, b)
	p.read.Add(int64(n))
	if err == io.ErrUnexpectedEOF {
		err = io.EOF
	}
	return n, err
}

// GetReadedBytes returns the number of bytes read
func (p *memPipeReader) GetReadedBytes() int64 {
	return p.read.Load()
}

// Close closes the reader, subsequent writes fail
func (p *memPipeReader) Close() error {
	return p.r.Close()
}

// CloseWithError closes the reader, subsequent writes fail with err
func (p *memPipeReader) CloseWithError(err error) error {
	return p.r.CloseWithError(err)
}

type memPipeWriter struct {
	w       *io.PipeWriter
	mu      sync.Mutex
	written atomic.Int64
}

// Write implements io.Writer
func (p *memPipeWriter) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.write(b)
}

// WriteAt implements io.WriterAt for the next unwritten offset only
func (p *memPipeWriter) WriteAt(b []byte, offset int64) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if offset != p.written.Load() {
		return 0, errMemPipeOffset
	}
	return p.write(b)
}

func (p *memPipeWriter) write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	p.written.Add(int64(n))
	return n, err
}

// GetWrittenBytes returns the number of bytes consumed by the reader
func (p *memPipeWriter) GetWrittenBytes() int64 {
	return p.written.Load()
}

// Close closes the writer, the reader gets io.EOF
func (p *memPipeWriter) Close() error {
	return p.w.Close()
}

// CloseWithError closes the writer, the reader gets err
func (p *memPipeWriter) CloseWithError(err error) error {
	return p.w.CloseWithError(err)
}
