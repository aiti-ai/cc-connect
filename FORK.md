# Fork release line (`main`)

This repository is a fork of [chenhg5/cc-connect](https://github.com/chenhg5/cc-connect).
Our `main` is the release line: upstream `main` plus a small set of patches
that upstream has not released yet, moved forward by merging
`github.com/chenhg5/cc-connect` in. (The old `aiti/release` branch carried
this line until 2026-12-09 and was then folded back into `main`; tags
`v1.5.4-aiti.*` still point into those merged commits.)

What the branch adds on top of upstream:

- `piweb` agent (`agent/piweb`) — dials a pi-web ACP endpoint over a Unix socket
  or TCP, so a pi-web session needs no connector subprocess.
- `api_addr` — optional TCP transport for the internal API server (the default
  Unix socket stays the default).
- backend queue — busy-session follow-ups park in the backend queue when the
  agent supports it (`agent/piweb`), with a `/queue` command surface.
- weixin startup hardening — placeholder credentials no longer kill the process
  at cold start.

Everything else is upstream code, kept in sync by merging the upstream `main`
into ours (the release tags point into this line, so it moves forward by
merges, not rebases).

## Versioning

Tags look like `v<upstream-stable>-aiti.<n>` (e.g. `v1.5.4-aiti.1`). `<n>` bumps
for every build on the same upstream base. Upstream tags are ignored by the
release workflow — it only builds `v*-aiti.*`.

## Building and publishing a release

```bash
git tag v1.5.4-aiti.2
git push origin v1.5.4-aiti.2
```

`.github/workflows/fork-release.yml` then:

1. builds the web assets and runs `make test-release-local`,
2. runs `make release-fork VERSION=<tag>` — six platforms, archives + checksums,
3. publishes a GitHub Release with those archives,
4. mirrors the same assets into the Gitee repository (`.github/gitee-mirror.mjs`),
   keeping the three newest releases to stay inside the release quota.

`release-fork` pins the binary's self-update sources to this repository
(`-X main.githubRepo`, `-X …/core.updateRepo`), so `cc-connect update` never
replaces a build from this line with an upstream one. A plain `make build`
keeps the stock upstream behaviour.

Requires the repository secret `GITEE_TOKEN` for the mirror job.

## Installing

- **aiti-channels** (the pi-web extension): its install/update action resolves
  the newest release of this repository — GitHub first, the Gitee mirror as the
  fallback — and downloads `cc-connect-<tag>-<os>-<arch>.tar.gz|zip`.
- **Manual**: download the archive for your platform from the release and verify
  it against `checksums.txt`.

## Syncing with upstream

```bash
git remote add upstream https://github.com/chenhg5/cc-connect.git   # once
git fetch upstream
git switch main
git merge upstream/main   # resolve conflicts, run `go test ./...`, commit
```

Upstream's own mobile sidebar drawer superseded this fork's earlier web
variant; web layout files follow upstream now.

When the patches land upstream and upstream ships a release, this line is no
longer needed: stop tagging it, and point installers back at upstream.
