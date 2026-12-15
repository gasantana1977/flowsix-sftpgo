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
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sftpgo/sdk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/drakkan/sftpgo/v2/internal/kms"
)

const testMiB = 1024 * 1024

func randomData(t *testing.T, size int) []byte {
	b := make([]byte, size)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return b
}

// within fails the test if fn does not return before the timeout
func within(t *testing.T, fn func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("deadlock: operation did not return")
	}
}

func TestMemPipeTransfersData(t *testing.T) {
	data := randomData(t, 64*testMiB)
	r, w := newMemPipe()
	var got []byte
	var readErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		got, readErr = io.ReadAll(r)
	}()
	// same chunk size used by io.Copy
	for off := 0; off < len(data); off += 32 * 1024 {
		n, err := w.Write(data[off:min(off+32*1024, len(data))])
		require.NoError(t, err)
		require.Positive(t, n)
	}
	require.NoError(t, w.Close())
	within(t, func() { <-done })
	require.NoError(t, readErr)
	assert.Equal(t, sha256.Sum256(data), sha256.Sum256(got))
	assert.Equal(t, int64(len(data)), w.GetWrittenBytes())
	assert.Equal(t, int64(len(data)), r.GetReadedBytes())
}

func TestMemPipeWriteBlocksAndReturnsReaderError(t *testing.T) {
	r, w := newMemPipe()
	res := make(chan error, 1)
	go func() {
		_, err := w.Write([]byte("data"))
		res <- err
	}()
	select {
	case <-res:
		t.Fatal("write did not block without a reader")
	case <-time.After(200 * time.Millisecond):
	}
	errBackend := errors.New("backend failure")
	require.NoError(t, r.CloseWithError(errBackend))
	within(t, func() { assert.ErrorIs(t, <-res, errBackend) })
}

func TestMemPipeSequentialAccessOnly(t *testing.T) {
	r, w := newMemPipe()
	go func() {
		_, _ = w.WriteAt([]byte("abcd"), 0)
		_, _ = w.WriteAt([]byte("ef"), 4)
		_ = w.Close()
	}()
	buf := make([]byte, 4)
	n, err := r.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, "abcd", string(buf[:n]))
	_, err = r.ReadAt(buf, 0)
	assert.ErrorIs(t, err, errMemPipeOffset)
	n, err = r.ReadAt(buf, 4)
	assert.ErrorIs(t, err, io.EOF)
	assert.Equal(t, "ef", string(buf[:n]))

	_, w2 := newMemPipe()
	_, err = w2.WriteAt([]byte("x"), 10)
	assert.ErrorIs(t, err, errMemPipeOffset)
}

func TestMemPipeEmptyWrite(t *testing.T) {
	// ftpserverlib writes an empty slice for 0 byte files
	r, w := newMemPipe()
	done := make(chan []byte)
	go func() {
		b, _ := io.ReadAll(r)
		done <- b
	}()
	within(t, func() {
		_, err := w.Write([]byte{})
		assert.NoError(t, err)
		assert.NoError(t, w.Close())
		assert.Empty(t, <-done)
	})
}

// fakeS3 implements the few S3 calls used by uploads
type fakeS3 struct {
	sync.Mutex
	objects  map[string][]byte
	parts    map[int][]byte
	calls    []string
	failPart bool
}

func (s *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return
	}
	s.Lock()
	defer s.Unlock()

	q := r.URL.Query()
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	switch {
	case r.Method == http.MethodPost && q.Has("uploads"):
		s.calls = append(s.calls, "create")
		fmt.Fprint(w, `<InitiateMultipartUploadResult><UploadId>id1</UploadId></InitiateMultipartUploadResult>`)
	case r.Method == http.MethodPut && q.Has("partNumber"):
		s.calls = append(s.calls, "part")
		if s.failPart {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `<Error><Code>AccessDenied</Code></Error>`)
			return
		}
		n, _ := strconv.Atoi(q.Get("partNumber"))
		s.parts[n] = body
		w.Header().Set("ETag", fmt.Sprintf(`"%d"`, n))
	case r.Method == http.MethodPost && q.Has("uploadId"):
		s.calls = append(s.calls, "complete")
		var nums []int
		for n := range s.parts {
			nums = append(nums, n)
		}
		sort.Ints(nums)
		var obj []byte
		for _, n := range nums {
			obj = append(obj, s.parts[n]...)
		}
		s.objects[key] = obj
		fmt.Fprint(w, `<CompleteMultipartUploadResult><ETag>"x"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		s.calls = append(s.calls, "abort")
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		s.calls = append(s.calls, "put")
		s.objects[key] = body
		w.Header().Set("ETag", `"x"`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *fakeS3) count(call string) int {
	s.Lock()
	defer s.Unlock()

	n := 0
	for _, c := range s.calls {
		if c == call {
			n++
		}
	}
	return n
}

func (s *fakeS3) object(key string) ([]byte, bool) {
	s.Lock()
	defer s.Unlock()

	b, ok := s.objects[key]
	return b, ok
}

func newTestS3Fs(t *testing.T, tempDir string) (*S3Fs, *fakeS3) {
	// never read the AWS configuration of the machine running the tests
	t.Setenv("AWS_CONFIG_FILE", os.DevNull)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", os.DevNull)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	backend := &fakeS3{objects: map[string][]byte{}, parts: map[int][]byte{}}
	server := httptest.NewServer(backend)
	t.Cleanup(server.Close)

	config := S3FsConfig{}
	config.BaseS3FsConfig = sdk.BaseS3FsConfig{
		Bucket:            "bucket",
		Region:            "auto",
		Endpoint:          server.URL,
		AccessKey:         "test",
		ForcePathStyle:    true,
		UploadPartSize:    5,
		UploadConcurrency: 2,
	}
	config.AccessSecret = kms.NewPlainSecret("test")
	fs, err := NewS3Fs("test", tempDir, "", config)
	require.NoError(t, err)
	return fs.(*S3Fs), backend
}

// readOnlyDir returns a directory where no file can be created
func readOnlyDir(t *testing.T) string {
	// a path that does not exist: it fails even if the tests run as root
	return filepath.Join(t.TempDir(), "missing")
}

// writeAll writes data as the FTP server does
func writeAll(w io.Writer, data []byte) error {
	_, err := io.CopyBuffer(struct{ io.Writer }{w}, bytes.NewReader(data), make([]byte, 32*1024))
	return err
}

func TestStreamUploadWithoutTemporaryFile(t *testing.T) {
	t.Setenv(envStreamS3Uploads, "1")
	for _, size := range []int{0, 100, 5 * testMiB, 23*testMiB + 7} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			dir := readOnlyDir(t)
			fs, backend := newTestS3Fs(t, dir)
			_, w, cancelFn, err := fs.Create("file.cr3", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0)
			require.NoError(t, err)
			require.NotNil(t, cancelFn)
			data := randomData(t, size)
			within(t, func() {
				if size == 0 {
					_, err = w.Write([]byte{})
					assert.NoError(t, err)
				}
				assert.NoError(t, writeAll(w, data))
				assert.NoError(t, w.Close())
			})
			obj, ok := backend.object("file.cr3")
			require.True(t, ok)
			assert.Equal(t, sha256.Sum256(data), sha256.Sum256(obj))
			assert.NoDirExists(t, dir)
		})
	}
}

func TestStreamUploadDisabledKeepsUpstreamPipe(t *testing.T) {
	for _, value := range []string{"", "0"} {
		t.Setenv(envStreamS3Uploads, value)
		fs, backend := newTestS3Fs(t, readOnlyDir(t))
		_, _, _, err := fs.Create("file.cr3", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0)
		assert.Error(t, err, "the upstream pipe needs a temporary file")
		assert.Empty(t, backend.calls)
	}
}

func TestStreamUploadResumeUsesUpstreamPipe(t *testing.T) {
	t.Setenv(envStreamS3Uploads, "1")
	_, _, err := createUploadPipeFn(readOnlyDir(t), 0, CheckResume)
	assert.Error(t, err)
}

// A canceled upload must never create the object, whatever was already sent
func TestStreamUploadCanceled(t *testing.T) {
	t.Setenv(envStreamS3Uploads, "1")
	for name, tc := range map[string]struct {
		size    int
		uploads int // parts to wait for before canceling
	}{
		"nothing sent":  {size: 0},
		"single part":   {size: 3 * testMiB},
		"first part":    {size: 7 * testMiB, uploads: 1},
		"several parts": {size: 27 * testMiB, uploads: 4},
		"part boundary": {size: 10 * testMiB, uploads: 2},
	} {
		t.Run(name, func(t *testing.T) {
			fs, backend := newTestS3Fs(t, readOnlyDir(t))
			_, w, cancelFn, err := fs.Create("file.cr3", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0)
			require.NoError(t, err)
			within(t, func() {
				assert.NoError(t, writeAll(w, randomData(t, tc.size)))
			})
			require.Eventually(t, func() bool { return backend.count("part") >= tc.uploads },
				10*time.Second, 5*time.Millisecond)
			// same order as BaseTransfer.TransferError followed by Close
			cancelFn()
			within(t, func() { assert.Error(t, w.Close()) })
			_, ok := backend.object("file.cr3")
			assert.False(t, ok, "partial object created")
			assert.Zero(t, backend.count("complete"))
			assert.Zero(t, backend.count("put"))
			if backend.count("create") > 0 {
				assert.Positive(t, backend.count("abort"))
			}
		})
	}
}

func TestStreamUploadBackendFailure(t *testing.T) {
	t.Setenv(envStreamS3Uploads, "1")
	fs, backend := newTestS3Fs(t, readOnlyDir(t))
	backend.failPart = true
	_, w, _, err := fs.Create("file.cr3", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0)
	require.NoError(t, err)
	within(t, func() {
		assert.Error(t, writeAll(w, randomData(t, 60*testMiB)), "the writer must not hang nor succeed")
		assert.Error(t, w.Close())
	})
	_, ok := backend.object("file.cr3")
	assert.False(t, ok)
	assert.Zero(t, backend.count("complete"))
	assert.Positive(t, backend.count("abort"))
}
