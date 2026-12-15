# SFTPGo v2.8.0 with an optional in-memory S3 upload pipe

This tree is [SFTPGo](https://github.com/drakkan/sftpgo) v2.8.0 (upstream tag `v2.8.0`, commit `bf7454b85bff219305f063ca8453423762a428f4`) with one small modification by FlowSix, dated 2026-12-14. SFTPGo is licensed under the GNU Affero General Public License, version 3 (see `LICENSE`); this modification is distributed under the same license. All copyright in the original code remains with its authors.

## What changed

Three files differ from upstream `v2.8.0`:

- `internal/vfs/mempipe.go` (new): a synchronous in-memory pipe for uploads.
- `internal/vfs/mempipe_test.go` (new): tests for that pipe.
- `internal/vfs/s3fs.go` (modified, one call and a comment): `S3Fs.Create` calls `createUploadPipeFn` instead of `createPipeFn`.

By default SFTPGo stores an upload to an S3 compatible backend in a temporary file while it sends the data to the bucket. With the environment variable `SFTPGO_STREAM_S3_UPLOADS=1` the upload goes through an in-memory pipe instead (roughly 24 MiB per upload with the default part size), so no temporary file is written. Without the variable the behavior is exactly the original. Downloads, other storage backends and upload resume are not changed.

Note: as in upstream, a clean connection close in the middle of an upload is recorded as a completed upload (the FTP protocol cannot tell it from the end of the file). Applications that need the whole file must verify it themselves.

## Build and test

Requires the Go version in `go.mod`.

```sh
go test ./internal/vfs/
go build -o sftpgo .
```

To drop optional backends, use the build tags described in the upstream documentation.

## Source

The modified source is this tree. The unmodified source is `https://github.com/drakkan/sftpgo` at tag `v2.8.0`; `git diff v2.8.0` shows the differences.
