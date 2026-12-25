# Local changes

Two changes are needed on top of the upstream recipe. Both are site-independent and contain
no addresses or credentials.

## 1. `scripts/nodes.sh` — sync `.gitattributes`

The worker HF-cache sync uses a glob that skips dotfiles, while `prepare.sh`'s manifest
counts `.gitattributes` with `find -L`. Without the change, prepare fails with:

```
does not see every file it reads
```

Change:

```bash
for f in '$src'/*; do
```

to:

```bash
for f in '$src'/* '$src'/.gitattributes; do
  [ -e "$f" ] || continue
```

The `[ -e "$f" ] || continue` guard is needed because the glob may name a missing
`.gitattributes`.

A reference diff is in `0001-local-hf-sync-gitattributes.patch`; line numbers depend on the
upstream revision.

## 2. `start.sh` — API key

`scripts/install-api-key.py` applies five changes:

1. define `API_KEY_FILE`, ensure it exists, and add an `api_curl` helper after the `URL=` line;
2. add `--api-key-file "$API_KEY_FILE" --metrics-open` to rank 0's `SERVE`;
3. mount `/run/dsv41-flash` (the **directory**, not the file) into rank 0;
4. use `api_curl` for the `/v1/models` readiness loop;
5. use `api_curl` for the smoke-test chat request.

The reference diff in `0002-start-sh-api-key.patch` is against the revision used for this
deployment. If your `start.sh` differs, apply the same five changes manually; the installer
asserts each anchor is unique and refuses to patch an unexpected file.

## Why a directory mount

The generator replaces the key file atomically (`mktemp` + `mv`). A single-file bind mount
would pin the old inode, so the engine's hot reload would never see a new key. Mounting
`/run/dsv41-flash` keeps the path live.
