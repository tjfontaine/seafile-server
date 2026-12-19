# `house/*` branches

This repository is a fork of [haiwen/seafile-server](https://github.com/haiwen/seafile-server).
The `house/<upstream version>` branches carry a small set of fixes on top of one upstream
release. Everything else in the repository is upstream code, unchanged.

## What the branch is

`house/13.0.32` starts at the upstream tag `v13.0.32-server`. Each change is one commit with
its own tests. The commits fall into four groups:

- **Fileserver upload performance.** Pooled block buffers, streamed multipart parts and
  resumable-upload chunks, 1 MiB object writes, and indexing in the background.
- **Integrity.** Sync-protocol uploads are checked against their ids, and a damaged stored
  block is replaced by a verified re-upload. commit-blocks checks `file_size`. An object
  that cannot be stat'ed counts as absent.
- **Durability.**
  - Go fileserver: fsync the file, then the directory, before an object is published. This
    is on by default; set `[fileserver] fsync_objects = false` to turn it off.
  - C server: fsync fs objects and blocks.
  - seaf-gc stops on a database error instead of deleting data. It also has fixes for an
    uninitialised pointer, a use-after-free and a dry run that changed state.
- **Client support.**
  - Conditional updates with `expected_file_id`, on update-api and on commit-blocks (409
    with the current id).
  - `DELETE /repo/<id>/token` revokes the presented sync token.
  - Range on sync block download.
  - Valid JSON error bodies.
  - A bounded, asynchronous repo-update notification, so a hung notification server cannot
    stall commits.
  - The sync auth cache honours its expiry (`sync_auth_cache_ttl`, default 60 s).
  - Resumable, cancellable upload sessions (`/upload-session/<token>`), keyed by a session
    id; idle sessions expire and their data is removed.
  - Conditional rename, move and delete: `seafile_*_if` RPCs and `preconditions=` in
    seaserv, checked against the head that the commit replaces (the Seahub fork answers 412).
  - Opt-in, per-library case-insensitive names (off by default; 409 `name_collision` on an
    explicit name, folded auto-rename otherwise; sync commits are logged, never refused).

Each feature's parameters, error codes and feature flags are described in its commit message
and in the comments at the top of the code that implements it.

`/protocol-version` still answers `"version": 2`. It also lists `extensions`, so that clients
can use these features and fall back cleanly on stock servers. No existing request or response
changes for a client that does not use the new fields.

Run `git log v13.0.32-server..house/13.0.32` for the full list. Each commit message says
what the change is, why it is needed and how it was tested.

### Measured cost of fsync (Go fileserver)

These figures come from a test instance on an SSD-backed ZFS dataset, with two runs of each
setting. The cost on spinning disks without a separate log device will be higher; measure it
there before relying on these numbers.

| Workload | fsync on | fsync off |
| --- | --- | --- |
| Sync block PUT, 32 × 8 MiB | 466–474 MiB/s | 507–529 MiB/s |
| upload-api, 150 × 4 KiB files, one request each | 44–55 files/s | 59–62 files/s |
| upload-api, one 256 MiB file | 0.92 s | 0.88–1.48 s (noisy) |

## How it tracks upstream

- One branch per upstream release: `house/<version>`, cut from that release's tag.
- For a new upstream release, cut `house/<new>` from the new tag and cherry-pick the
  commits that are still needed. Drop any that upstream has fixed. Do not merge upstream
  into an existing `house/*` branch.
- Tags of the form `house-<version>-<nnnn>` mark builds that were deployed or are meant
  for deployment. A deployment always builds from a tag or a full commit id, never from a
  branch head.
- Fixes that are useful upstream are offered as issues and pull requests against
  haiwen/seafile-server.

## Building

The fileserver is a static Go binary. To reproduce a build byte for byte:

```
cd fileserver
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 GOTOOLCHAIN=go1.27.5 GOFLAGS=-mod=readonly \
  go build -trimpath -buildvcs=false -ldflags "-s -w -buildid=" -o fileserver .
sha256sum fileserver
```

The C servers (seaf-server, seafserv-gc, seaf-fsck) replace the binaries in the
`seafileltd/seafile-mc:13.0.32` image, so build them where that image's libraries match:
Ubuntu 24.04 (glibc 2.39; a newer glibc gives binaries the image cannot load), linked
against MariaDB's client library (`libmariadb-dev`, `libmariadb-dev-compat`; the image ships
`libmariadb.so.3`, not `libmysqlclient`). Install the same build dependencies as CI, build
libsearpc and libevhtp, then `./autogen.sh && ./configure --disable-fuse && make`. Ship the
matching `python/seaserv` and `python/seafile` with them: the new RPCs need both sides.

CI (`.github/workflows/house-ci.yml`) runs go vet and the tests. It also builds this binary
and publishes it with its sha256 as an artifact, and builds the C servers. Actions are
pinned by commit, and the workflow uses no secrets.

## License and source availability

Seafile server is licensed under the GNU Affero General Public License v3, with an OpenSSL
linking exception (see `LICENSE.txt`). These changes are under the same license.

The AGPL requires that users who interact with a modified server over a network can get its
source. This public repository is that source: every deployed build comes from a tag or
commit published here.
