# 4×DGX Spark Switchless Ring — DeepSeek-V4.1-Flash-1017 NVFP4 Deployment Manual

> **Audience:** someone with four NVIDIA DGX Spark (GB10, 128 GB unified memory, ARM64)
> machines and no prior experience with this stack.
>
> **What “Spark” means here:** the NVIDIA DGX Spark computer, **not** Apache Spark.
>
> **What you end up with:** four machines in a ConnectX-7 ring, serving
> `DeepSeek-V4.1-Flash-1017-NVFP4` with TensorFold TP4 on `0.0.0.0:8888`, OpenAI-compatible,
> with `systemd` autostart and a per-boot SHA-256 API key.
>
> This is the sanitized public edition. All addresses are RFC 5737 / RFC 2544 documentation
> ranges; hostnames are `spark1`…`spark4`. Replace them with your own.

---

## 0. Topology and placeholders

### 0.1 Ring

Four Sparks, two CX7 ports each, one cable to each neighbour, one `/24` per cable:

```
                    ┌──────────────── spark1 (head / rank0) ────────────────┐
                    │  LAN: <HEAD_LAN_IP>  →  clients use :8888             │
                    │  Ring A: 192.0.2.1   /  Ring D: 198.18.0.2            │
                    └───────────┬────────────────────────────┬──────────────┘
                     192.0.2/24 │                            │ 198.18.0/24
                    ┌───────────┴───────────┐        ┌───────┴───────────┐
                    │ spark2 (rank1)        │        │ spark4 (rank3)    │
                    │ 192.0.2.2 / 198.51.100.1      │ 198.18.0.1 / 203.0.113.2
                    └───────────┬───────────┘        └───────┬───────────┘
                    198.51.100/24│                           │203.0.113/24
                    ┌───────────┴────────────────────────────┴───────────┐
                    │                  spark3 (rank2)                    │
                    │                  203.0.113.1 / 198.51.100.2         │
                    └────────────────────────────────────────────────────┘
```

- **LAN/Wi-Fi** is only for clients and NCCL's TCP bootstrap. Select the interface by
  **name** (e.g. `wlan0`), not by IP, so a DHCP change does not break the cluster.
- **Ring** carries NCCL data and head→worker SSH; it must be static.
- **Cross-hop:** `spark1` and `spark3` have no direct cable; routes go through a neighbour.

### 0.2 Address table

| Role | Host | NCCL rank | Ring A | Ring B | LAN |
|---|---|---|---|---|---|
| head / API | `spark1` | 0 | `192.0.2.1` | `198.18.0.2` | `<HEAD_LAN_IP>` |
| worker 1 | `spark2` | 1 | `192.0.2.2` | `198.51.100.1` | optional |
| worker 2 | `spark3` | 2 | `203.0.113.1` | `198.51.100.2` | optional |
| worker 3 | `spark4` | 3 | `198.18.0.1` | `203.0.113.2` | optional |

`WORKER`, `WORKER2`, `WORKER3` in `scripts/local.sh` must be in **physical ring order**:
`spark1 → spark2 → spark3 → spark4 → spark1`.

### 0.3 Other placeholders

| Placeholder | Meaning |
|---|---|
| `<IMAGE_TAG>` | locally built `tensorfold-dsv41:native-<hash>` |
| `<64HEX>` | the API key generated at start |
| `enp1s0f0np0`, `enp1s0f1np1` | example CX7 interface names; confirm with `ip -br a` |
| `wlan0` | example Wi-Fi interface name; confirm with `ip -br a` |

---

## 1. Prerequisites

### 1.1 Hardware and disk

| Item | Requirement |
|---|---|
| Machines | 4× DGX Spark GB10, 128 GB unified memory each |
| Free memory | ≥ 100 GB per machine (the weights take ~80 GiB) |
| Disk | ≥ 700 GB per machine |
| Network | 2 CX7 ports per machine + LAN/Wi-Fi |
| OS | Ubuntu 24.04-based DGX Spark OS |
| GPU stack | Docker + NVIDIA Container Toolkit |

Disk budget per machine:

- checkpoint: `400 GB`;
- HF cache view: `~700 GB` including rank files;
- Engram tables on workers: `~98 GB`;
- image: `~38 GB`;
- logs/temp: `≥ 50 GB`.

### 1.2 Checks

```bash
hostname
cat /etc/os-release | grep -E 'VERSION_ID|CODENAME'
uname -r
nvidia-smi -L | wc -l          # 1 on GB10
free -g | head -2
df -h /models /root
docker --version
nvidia-ctk --version
```

All four machines must have the same driver/kernel/image versions.

### 1.3 GPU container test

```bash
docker run --rm --gpus all --entrypoint python3 \
  nvcr.io/nvidia/pytorch:26.07-py3 \
  -c 'import torch; print(torch.cuda.get_device_name(0))'
```

If this fails, fix Docker / NVIDIA runtime before continuing.

---

## 2. Ring network

### 2.1 Cabling

| Segment | Between | Subnet |
|---|---|---|
| A | `spark1` ↔ `spark2` | `192.0.2.0/24` |
| B | `spark2` ↔ `spark3` | `198.51.100.0/24` |
| C | `spark3` ↔ `spark4` | `203.0.113.0/24` |
| D | `spark4` ↔ `spark1` | `198.18.0.0/24` |

- One `/24` per cable, **not** one big subnet.
- MTU 9000 on every ring interface.
- Static addresses only.

### 2.2 netplan

`spark1` example, `/etc/netplan/40-cx7.yaml`:

```yaml
network:
  version: 2
  renderer: networkd
  ethernets:
    enp1s0f0np0:
      addresses: ["192.0.2.1/24"]
      dhcp4: false
      mtu: 9000
    enp1s0f1np1:
      addresses: ["198.18.0.2/24"]
      dhcp4: false
      mtu: 9000
```

`spark2` example:

```yaml
network:
  version: 2
  renderer: networkd
  ethernets:
    enp1s0f0np0:
      addresses: ["192.0.2.2/24"]
      dhcp4: false
      mtu: 9000
    enp1s0f1np1:
      addresses: ["198.51.100.1/24"]
      dhcp4: false
      mtu: 9000
```

Apply and check:

```bash
netplan apply
ip -br a
ip route
ping -c 2 192.0.2.2     # spark1 → spark2
ping -c 2 198.18.0.1    # spark1 → spark4
```

### 2.3 Cross-hop routes

`/usr/local/sbin/dsv41-fabric-routes.sh` (template in
`scripts/dsv41-fabric-routes.sh.example`):

```bash
#!/usr/bin/env bash
set -euo pipefail
host=$(hostname)
case "$host" in
  spark1)
    ip route replace 198.51.100.0/24 via 192.0.2.2 dev enp1s0f0np0 src 192.0.2.1
    ip route replace 203.0.113.0/24 via 198.18.0.1 dev enp1s0f1np1 src 192.0.2.1
    ;;
  spark2)
    ip route replace 203.0.113.0/24 via 192.0.2.1 dev enp1s0f0np0 src 192.0.2.2
    ip route replace 198.18.0.0/24 via 192.0.2.1 dev enp1s0f0np0 src 192.0.2.2
    ;;
  spark3)
    ip route replace 192.0.2.0/24 via 198.51.100.1 dev enp1s0f1np1 src 203.0.113.1
    ip route replace 198.18.0.0/24 via 203.0.113.2 dev enp1s0f0np0 src 203.0.113.1
    ;;
  spark4)
    ip route replace 198.18.0.0/24 dev enp1s0f1np1 src 198.18.0.1
    ip route replace 192.0.2.0/24 via 198.18.0.2 dev enp1s0f1np1 src 203.0.113.2
    ip route replace 198.51.100.0/24 via 198.18.0.2 dev enp1s0f1np1 src 203.0.113.2
    ;;
esac
```

Unit in `systemd/dsv41-fabric-routes.service`. Install on all four:

```bash
sudo install -m 755 dsv41-fabric-routes.sh /usr/local/sbin/
sudo systemctl daemon-reload
sudo systemctl enable --now dsv41-fabric-routes.service
systemctl is-active dsv41-fabric-routes.service
ip route | grep -E '192\.0\.2|198\.51\.100|203\.0\.113|198\.18\.0'
```

Checkpoint: `ping <spark3 ring address>` from `spark1` must work.

### 2.4 SSH

```bash
ssh-keygen -t ed25519 -N '' -f /root/.ssh/id_ed25519   # if absent
ssh-copy-id root@192.0.2.2
ssh-copy-id root@203.0.113.1
ssh-copy-id root@198.18.0.1
for h in 192.0.2.2 203.0.113.1 198.18.0.1; do
  ssh -o BatchMode=yes root@$h 'echo OK'
done
```

Only `spark1` needs to reach the workers; clients only need `spark1`'s LAN address.

---

## 3. Weights and HF cache

### 3.1 Layout

```
/models/DeepSeek-V4.1-Flash-1017-NVFP4/   # 48 safetensors, ~400 GB
/models/hf/                               # HF hub cache view (symlinks)
```

Every machine needs a complete copy of the checkpoint (this design does not use NFS).

### 3.2 Get the checkpoint

**Copy from an existing node (recommended):**

```bash
for h in 192.0.2.2 203.0.113.1 198.18.0.1; do
  ssh root@$h 'mkdir -p /models/DeepSeek-V4.1-Flash-1017-NVFP4'
  rsync -a --info=progress2 \
    /models/DeepSeek-V4.1-Flash-1017-NVFP4/ \
    root@$h:/models/DeepSeek-V4.1-Flash-1017-NVFP4/
done
```

**Download with Hugging Face CLI:**

```bash
pip install -U "huggingface_hub[hf_transfer]"
export HF_HUB_ENABLE_HF_TRANSFER=1
hf download nvidia/DeepSeek-V4.1-Flash-1017-NVFP4 \
  --revision 480550d349ede47a048eb65a276c5c01a06256e2 \
  --local-dir DeepSeek-V4.1-Flash-1017-NVFP4
```

Large downloads can be silently truncated. Verify size and SHA-256 before trusting them.

### 3.3 Verify

```bash
cd /models/DeepSeek-V4.1-Flash-1017-NVFP4
ls model-*-of-00048.safetensors | wc -l    # 48
du -sh .
python3 - <<'PY'
import json, os
idx = json.load(open('model.safetensors.index.json'))
shards = sorted(set(idx['weight_map'].values()))
missing = [s for s in shards if not os.path.exists(s) or os.path.getsize(s) == 0]
print('shards:', len(shards), 'missing:', missing)
PY
```

### 3.4 Build the HF cache view

```bash
cd /root/dsv41-flash
./tools/local-hf-cache.sh \
  /models/DeepSeek-V4.1-Flash-1017-NVFP4 \
  /models/hf \
  nvidia/DeepSeek-V4.1-Flash-1017-NVFP4 \
  480550d349ede47a048eb65a276c5c01a06256e2
```

Symlinks must be **relative**. Absolute links break inside the container, which only
mounts `/hf`.

---

## 4. Recipe and image

### 4.1 Recipe

```bash
cd /root
git clone https://github.com/MiaAI-Lab/DeepSeek-V4.1-Flash-1017-4x-DGX-Sparks-TensorFold.git dsv41-flash
cd dsv41-flash
```

Offline cluster: copy `/root/dsv41-flash` from an existing node or a tarball.

Pins used here:

| Component | Value |
|---|---|
| Engine | `bertholomus/TensorFold` @ `5940208` |
| Kernel kit | `bertholomus/deepseek-v4.1-tensorfold-tp4-4xgb10` @ `6033ea48` |
| Model | `nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` @ `480550d3` |
| Base image | `nvcr.io/nvidia/pytorch:26.07-py3` |
| Engine image | `tensorfold-dsv41:native-<hash>` (~38 GB, sm_121) |
| Patches | 45 in `zig/patches/`, applied in numeric order |

### 4.2 Copy an existing image

```bash
docker save tensorfold-dsv41:native-<hash> | gzip -1 > /tmp/tf-dsv41.tar.gz
# on each machine:
docker load < /tmp/tf-dsv41.tar.gz
docker images | grep tensorfold-dsv41
```

Do not run heavy jobs during `docker save/load`; a busy container can cut throughput by 10×.

### 4.3 Build offline

The stock build fetches four things from the network: the `av` wheel, the Zig toolchain,
TensorFold, and xgrammar. For an offline build use `OFFLINE_BUILD=1`,
`zig/Dockerfile.offline`, and `zig/vendor/` assembled by `tools/fetch-vendor.sh`:

```
vendor-cache/
├── zig.tar.xz            # or ziglang-<version>-*.whl
├── av-18.1.0-cp311-abi3-manylinux_2_28_aarch64.whl
├── tensorfold/           # at TF_REF, keep .git
└── xgrammar/             # at XGRAMMAR_REF, submodules present
```

```bash
cd /root/dsv41-flash
VENDOR_SRC=/path/to/vendor-cache ./tools/fetch-vendor.sh
OFFLINE_BUILD=1 ./start-switchless.sh
```

The base image must already be present. If re-pulling is too slow, reuse layers from an
existing image built on the same `pytorch:26.07-py3` base.

---

## 5. Configure and prepare

### 5.1 `scripts/local.sh`

```bash
cd /root/dsv41-flash
cp scripts/local.sh.example scripts/local.sh
```

Values for this ring:

```bash
WORKER=root@192.0.2.2         # spark2, rank1
WORKER2=root@203.0.113.1      # spark3, rank2
WORKER3=root@198.18.0.1       # spark4, rank3

HF_CACHE=/models/hf
NFS_VOLUME=/models/hf         # absolute path = docker bind, no NFS
LOCAL_WEIGHTS_SRC=/models/DeepSeek-V4.1-Flash-1017-NVFP4

NVFP4=1
MODEL_ID=nvidia/DeepSeek-V4.1-Flash-1017-NVFP4
MODEL_REVISION=480550d349ede47a048eb65a276c5c01a06256e2
OFFLINE_BUILD=1
```

An absolute `NFS_VOLUME` switches the recipe into local-bind mode: each worker uses its
own checkpoint instead of mounting the head over NFS.

### 5.2 Required `nodes.sh` change

The worker sync's glob misses dotfiles, while `prepare.sh`'s manifest counts
`.gitattributes`. Change:

```bash
for f in '$src'/*; do
```

to:

```bash
for f in '$src'/* '$src'/.gitattributes; do
```

If the file may be absent, also add `[ -e "$f" ] || continue` before using `$f`.
Symptom if missing: `does not see every file it reads` during prepare.

### 5.3 First prepare

```bash
cd /root/dsv41-flash
DRY_RUN=1 ./start-switchless.sh   # prints the ring and every docker command, changes nothing
./start-switchless.sh             # first run prepares, then starts
```

`prepare.sh`:

1. preflight on all four (docker, GPU, SSH, ring);
2. build/check the image on the head, then push it to workers;
3. checkpoint into the HF cache;
4. kernel kit + MANIFEST check;
5. Engram token map, four rank weight files (~80 GB each), rank-0 model view;
6. local-bind sync of each worker's HF view;
7. Engram tables on workers;
8. optional `RANK_LOCAL=1` local rank copies.

Safe to re-run; completed steps are skipped.

---

## 6. First start and verification

```bash
cd /root/dsv41-flash
./start-switchless.sh
```

The script has five stages: ring discovery, image/file checks, container launch
(rank 3/2/1 on workers, rank 0 on the head), `/v1/models` readiness, and a chat smoke test.

Success looks like:

```
[start.sh] Server answered after 38s
[start.sh] OK: 'OK', 2 tokens
✔ DeepSeek-V4.1-Flash-1017 is now LIVE! on port 8888
```

### 6.1 Health and models

```bash
KEY=$(cat /run/dsv41-flash/api-key 2>/dev/null || true)
curl -s http://127.0.0.1:8888/health
curl -s -H "Authorization: Bearer $KEY" http://127.0.0.1:8888/v1/models
```

### 6.2 Chat

```bash
curl -s http://127.0.0.1:8888/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "DeepSeek-V4.1-Flash-1017",
    "messages": [{"role": "user", "content": "17*23? Answer with the number only."}],
    "max_tokens": 32,
    "temperature": 0,
    "chat_template_kwargs": {"thinking": false}
  }'
```

Expected `content`: `391`.

### 6.3 Multimodal

```bash
python3 - <<'PY' > /tmp/img.json
import base64, json, struct, zlib
def png(w, h, rgb):
    raw = b''.join(b'\x00' + bytes(rgb) * w for _ in range(h))
    def chunk(t, d):
        return struct.pack('>I', len(d)) + t + d + struct.pack('>I', zlib.crc32(t + d) & 0xffffffff)
    return (b'\x89PNG\r\n\x1a\n'
            + chunk(b'IHDR', struct.pack('>IIBBBBB', w, h, 8, 2, 0, 0, 0))
            + chunk(b'IDAT', zlib.compress(raw))
            + chunk(b'IEND', b''))
b64 = base64.b64encode(png(64, 64, (255, 0, 0))).decode()
print(json.dumps({
  "model": "DeepSeek-V4.1-Flash-1017", "max_tokens": 32,
  "chat_template_kwargs": {"thinking": False},
  "messages": [{"role": "user", "content": [
    {"type": "text", "text": "What color is this image? One word."},
    {"type": "image_url", "image_url": {"url": "data:image/png;base64," + b64}}]}]}))
PY

curl -s http://127.0.0.1:8888/v1/chat/completions \
  -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' -d @/tmp/img.json
```

### 6.4 Metrics

```bash
curl -s http://127.0.0.1:8888/metrics | grep -E '^tensorfold:' | head -20
```

With API-key auth enabled, `--metrics-open` keeps metrics readable without a key.

---

## 7. Autostart with systemd

### 7.1 Unit

`systemd/dsv41-flash.service`:

```ini
[Unit]
Description=DeepSeek-V4.1-Flash-1017 TensorFold native NVFP4 (4x DGX Spark ring)
After=network-online.target docker.service nvidia-persistenced.service
Wants=network-online.target
Requires=docker.service
StartLimitIntervalSec=0

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/root/dsv41-flash
Environment=HOME=/root
Environment=WAIT_TIMEOUT=3600
ExecStart=/root/dsv41-flash/start-switchless.sh
ExecStop=/root/dsv41-flash/stop.sh
TimeoutStartSec=0
Restart=on-failure
RestartSec=60

[Install]
WantedBy=multi-user.target
```

### 7.2 Ring drop-in

`10-ring.conf` (template in `systemd/10-ring.conf.example`):

```ini
[Service]
Environment=HOME=/root
Environment=WORKER=root@192.0.2.2
Environment=WORKER2=root@203.0.113.1
Environment=WORKER3=root@198.18.0.1
Environment=MASTER_ADDR=192.0.2.1
```

`HOME` is mandatory: systemd does not set it, and `config.sh` runs with `set -u`.
Without it the unit fails immediately with `HOME: unbound variable`.

### 7.3 Enable

```bash
systemctl daemon-reload
systemctl enable dsv41-flash.service
systemctl start dsv41-flash.service
systemctl is-enabled dsv41-flash.service
systemctl is-active dsv41-flash.service
```

Test a real cold start: `systemctl stop`, then `systemctl start`. On this class of hardware
the unit starts ~27 s after boot and the API is ready ~58 s later.

### 7.4 Relocation

- Ring addresses are static, so changing the LAN/Wi-Fi network does not break the service.
- Clients keep using `http://<HEAD_LAN_IP>:8888/v1`.
- NCCL's bootstrap is selected by interface name (e.g. `wlan0`), not address. If Wi-Fi is
  absent entirely, NCCL bootstrap fails.
- Shutdown: `systemctl stop dsv41-flash` first (the head must reach workers), then power off.
- Boot: workers first, or all at once; the unit waits up to `WAIT_TIMEOUT`.

---

## 8. Per-boot API key

### 8.1 Engine behavior

`tensorfold-native serve` supports:

```
--api-key KEY
--api-key-file PATH
--metrics-open
```

From `zig/src/server/auth.zig`:

- the file contains **plaintext keys**, one per line; `label: key` is optional; `#` starts
  a comment;
- each key is hashed with SHA-256 at load; only digests are kept in memory;
- `Authorization: Bearer KEY` and `x-api-key: KEY` both work;
- the file must be a regular file with `mode & 0o044 == 0` (`chmod 600`);
- the file's mtime is checked at most once per second; `SIGHUP` forces a reload; if a reload
  fails, authenticated routes stay closed;
- `/health` is always open; `/v1/*`, tokenization, and metrics require a key unless
  `--metrics-open` is set.

### 8.2 Generator

`scripts/gen-api-key.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail
umask 077
install -d -m 0700 /run/dsv41-flash
tmp=$(mktemp /run/dsv41-flash/.api-key.XXXXXX)
trap 'rm -f "$tmp"' EXIT
head -c 32 /dev/urandom | sha256sum | cut -d' ' -f1 > "$tmp"
chmod 0600 "$tmp"
mv -f "$tmp" /run/dsv41-flash/api-key
trap - EXIT
```

32 random bytes → SHA-256 → 64 lowercase hex, on tmpfs, `0600`, gone at power-off.
The generator never prints the key; read `/run/dsv41-flash/api-key` locally (root, `0600`) when you need it.
Rotate deliberately (run the generator and restart) rather than rotating on every restart; a plain
restart reuses the existing key so clients keep working.

### 8.3 `start.sh` changes

Insert after the `URL=` line:

```bash
API_KEY_FILE=/run/dsv41-flash/api-key
if [[ ! -r "$API_KEY_FILE" ]]; then /root/dsv41-flash/scripts/gen-api-key.sh >/dev/null; fi
SERVICE_KEY=$(cat "$API_KEY_FILE")
api_curl() { curl -H "Authorization: Bearer $SERVICE_KEY" "$@"; }
```

Then:

1. add to rank 0's `SERVE`:

```bash
SERVE+=(--api-key-file "$API_KEY_FILE" --metrics-open)
```

2. mount the **directory** (not a single file) into rank 0:

```bash
here+=(-v /run/dsv41-flash:/run/dsv41-flash:ro)
```

A single-file bind sees the old inode after an atomic `mv`, so hot reload would break.

3. readiness uses `api_curl`:

```bash
until api_curl -sf --max-time 5 "$URL/v1/models" >/dev/null 2>&1; do
```

4. smoke test uses `api_curl`:

```bash
if smoke=$(api_curl -s --max-time 300 ...
```

### 8.4 systemd drop-in

`20-api-key.conf`:

```ini
[Service]
# Create the API key only when the file is absent; never rotate on a plain restart and
# never print the key to stdout or the journal.
ExecStartPre=/bin/sh -c '[ -s /run/dsv41-flash/api-key ] || /root/dsv41-flash/scripts/gen-api-key.sh'
```

Do **not** add an `ExecStartPost` that echoes the key: `systemctl status` / `journalctl`
would retain this boot's key in the journal. Read `/run/dsv41-flash/api-key` directly on the
head node (root, `0600`) when you need it.

### 8.5 Verify

```bash
stat -c '%a %U:%G %s' /run/dsv41-flash/api-key

K=$(cat /run/dsv41-flash/api-key)
curl -s -o /dev/null -w 'health       %{http_code}\n' http://127.0.0.1:8888/health
curl -s -o /dev/null -w 'models none  %{http_code}\n' http://127.0.0.1:8888/v1/models
curl -s -o /dev/null -w 'models key   %{http_code}\n' -H "Authorization: Bearer $K" http://127.0.0.1:8888/v1/models
curl -s -o /dev/null -w 'metrics none %{http_code}\n' http://127.0.0.1:8888/metrics
```

Expected: health `200`, models without key `401`, models with key `200`, metrics `200`.

### 8.6 Clients

```bash
KEY=$(cat /run/dsv41-flash/api-key)
curl -s http://<HEAD_LAN_IP>:8888/v1/chat/completions \
  -H "Authorization: Bearer $KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"DeepSeek-V4.1-Flash-1017","messages":[{"role":"user","content":"hi"}]}'
```

Python:

```python
import os
from openai import OpenAI

client = OpenAI(
    base_url="http://<HEAD_LAN_IP>:8888/v1",
    api_key=os.environ["DSV41_API_KEY"],   # never hard-code
)
r = client.chat.completions.create(
    model="DeepSeek-V4.1-Flash-1017",
    messages=[{"role": "user", "content": "hi"}],
)
print(r.choices[0].message.content)
```

The key changes on every restart; update clients after a restart.

### 8.7 Restart failure recovery

Observed failure mode:

```
error: ncclGetUniqueId: invalid usage (5)
tensorfold: the native CUDA engine cannot load ... (NcclFailed)
[start.sh] ERROR: rank 0 exited (code 1) before it was ready
```

This is a NCCL initialization failure, not an auth failure. `Restart=on-failure` retries
without `ExecStop`, so stale containers can block the retry. Recover cleanly:

```bash
systemctl stop dsv41-flash.service
for h in 192.0.2.2 203.0.113.1 198.18.0.1; do
  ssh root@$h 'docker rm -f dsv41-flash-tf'
done
docker rm -f dsv41-flash-tf
systemctl start dsv41-flash.service
```

Check for stale containers before any planned restart.

---

## 9. Operations

```bash
systemctl start dsv41-flash.service
systemctl stop dsv41-flash.service
systemctl restart dsv41-flash.service
```

Manual/debug entry points:

```bash
cd /root/dsv41-flash
./start-switchless.sh
./start-switchless.sh restart
./stop.sh
```

Logs/health:

```bash
docker logs -f dsv41-flash-tf
ssh root@192.0.2.2 'docker logs -f dsv41-flash-tf'
journalctl -u dsv41-flash.service -n 100 --no-pager
curl -s http://127.0.0.1:8888/health | python3 -m json.tool
```

Upgrade: replace `/root/dsv41-flash` (keep `scripts/local.sh` and local patches), rebuild or
import the new image, then restart. Keep the previous image tag for rollback.

---

## 10. Limits and performance

| Item | Value |
|---|---|
| Context per stream | **1,048,576** tokens |
| Pool across streams | **2,097,152** tokens |
| Concurrent streams | 16 |
| Default `max_tokens` | 32,768 |
| Largest output tested | **393,216** tokens |
| Admission size | `alignForward(prompt + max_tokens + 48 + 2, 2048)` |

Over-limit errors come back as **HTTP 200 with an SSE `data: {"error": ...}` event**;
clients must parse the event body.

Reference measurements on 4×GB10 (128 GB each):

| Scenario | Result |
|---|---|
| Short prompt, thinking off | `391`, < 1 s |
| Short decode | 38.6 tok/s |
| thinking, 512 tokens | 61.3 tok/s |
| c8 short requests | 228.8 tok/s aggregate |
| 1,046,990-token cold prefill | 598.5 s (~1,750 tok/s) |
| Same prompt, prefix cache | 99.99% hit, TTFT 2.74 s |
| 393,216-token output, c1 | 3,421.7 s, 114.9 tok/s |
| 393,216-token output, c4 | 5,292.9 s, 297 tok/s aggregate |

`c1`/`c2`/`c4` are **concurrency levels**, not model names.

Thinking is on by default. With a small `max_tokens`, the reply can be entirely in
`reasoning_content` and `content` can be empty. Disable it per request with:

```json
{"chat_template_kwargs": {"thinking": false}}
```

or

```json
{"reasoning_effort": "none"}
```

Top-level `"thinking": false` and `"reasoning": {"enabled": false}` do not work.

For long outputs, a counting prompt such as
`Count upward from 1 to 1000000, one number per line, do not stop` avoids early EOS.

Multimodal input: `image_url` with `data:image/png;base64` works offline; a 128×128 PNG is
about 183 vision tokens.

---

## 11. Troubleshooting

| Symptom | Root cause | Fix |
|---|---|---|
| `HOME: unbound variable` at boot | systemd does not set `HOME`, `config.sh` uses `set -u` | add `Environment=HOME=/root` |
| `does not see every file it reads` | worker sync glob misses `.gitattributes` | include `'$src'/.gitattributes` and guard with `[ -e "$f" ]` |
| `cannot execute: required file not found` | CRLF endings from a Windows copy | `sed -i 's/\r$//'` on `.sh/.py/MANIFEST/.md/.json`, not on `*.f32` |
| `config.json` missing inside container | absolute symlinks in the HF cache | use relative links (`tools/local-hf-cache.sh`) |
| Worker mount fails, no NFS server | DGX Spark OS has no `nfs-kernel-server` | set `NFS_VOLUME` to an absolute path (local bind) |
| Windows `git checkout` fails | repo contains `?`, `"`, `\` filenames | copy only `.git` to Linux, then `git checkout -f` |
| Large download fails checksum | silent truncation | chunked Range + retries + size/SHA-256 verification |
| `docker save/load` crawls | another container uses a full core | stop unrelated workloads |
| rank 0 `ncclGetUniqueId: invalid usage` | NCCL init failure after restart | stop, remove stale containers on all four, start |
| worker says `error: PeerDown` | rank 0 already exited | read rank 0's `docker logs` first |
| `--api-key-file` rejected | not a regular file or too permissive | regular file, `chmod 600` |
| `systemctl status` has no key | later output pushed it out of the tail | use `ExecStartPost`; or `journalctl -u` |
| client 401 after restart | key rotates every start | re-read `/run/dsv41-flash/api-key` |
| `content` empty | thinking consumed a small `max_tokens` | disable thinking or raise the budget |
| client sees HTTP 200 but errors | over-limit error is inside the SSE body | parse `data: {"error": ...}` |
| `c1/c2/c4` confusion | they are concurrency levels | the only model id is `DeepSeek-V4.1-Flash-1017` |
| `nvidia-smi` memory shows N/A | GB10 uses unified memory | use `/health` → `memory.active` |
| clients cannot reach workers | workers only have ring addresses | SSH to the head first, then hop |
| manual start uses the wrong network | `local.sh` still has old Wi-Fi IPs | put ring addresses in `local.sh` or use systemd |

---

## 12. Acceptance checklist

- [ ] Every neighbour ring address replies to `ping`
- [ ] Cross-hop routes present on all four (`ip route`)
- [ ] head → worker `ssh -o BatchMode=yes` works
- [ ] Four complete 400 GB checkpoints (48 shards)
- [ ] Four machines run the same image tag
- [ ] `systemctl is-enabled dsv41-flash` = enabled; `is-active` = active
- [ ] Four `dsv41-flash-tf` containers Up
- [ ] `/v1/models` with key `200`, without key `401`
- [ ] Short chat returns `391`
- [ ] Red image returns `Red`
- [ ] `/metrics` without key `200`
- [ ] `/run/dsv41-flash/api-key` exists, mode `600`, and `systemctl status` / journal do not contain the key
- [ ] Cold start reuses the persisted key (rotate only deliberately) and becomes ready within one minute
- [ ] `systemctl --failed` is empty

---

## Appendix A: file map

| Path | Purpose |
|---|---|
| `/root/dsv41-flash/start-switchless.sh` | ring entry point |
| `/root/dsv41-flash/start.sh` | five-stage launcher |
| `/root/dsv41-flash/stop.sh` | stop all four containers |
| `scripts/config.sh` | defaults (context, pool, port, …) |
| `scripts/local.sh` | site-specific addresses/paths |
| `scripts/nodes.sh` | ring discovery, image push, local sync |
| `scripts/prepare.sh` | eight preparation stages |
| `scripts/gen-api-key.sh` | API key generator (silent; no key echo) |
| `systemd/dsv41-flash.service` | autostart unit |
| `systemd/10-ring.conf` | `HOME` + ring addresses |
| `systemd/20-api-key.conf` | key creation-if-absent (no rotation/echo) |
| `/usr/local/sbin/dsv41-fabric-routes.sh` | cross-hop routes |
| `/run/dsv41-flash/api-key` | current key (tmpfs, 0600) |
| `/models/hf` | HF cache view |
| `/models/DeepSeek-V4.1-Flash-1017-NVFP4` | checkpoint |

## Appendix B: commands

```bash
# status
systemctl status dsv41-flash.service
docker ps --filter name=dsv41-flash-tf

# key (read the 0600 file on the head; never print it to shared logs)
cat /run/dsv41-flash/api-key

# logs
docker logs -f dsv41-flash-tf
journalctl -u dsv41-flash.service -n 100 --no-pager

# health/metrics
curl -s http://127.0.0.1:8888/health | python3 -m json.tool
curl -s http://127.0.0.1:8888/metrics | grep '^tensorfold:' | head

# clean restart
systemctl stop dsv41-flash.service
for h in 192.0.2.2 203.0.113.1 198.18.0.1; do
  ssh root@$h 'docker rm -f dsv41-flash-tf'
done
docker rm -f dsv41-flash-tf
systemctl start dsv41-flash.service
```

## Appendix C: references

- Recipe: `MiaAI-Lab/DeepSeek-V4.1-Flash-1017-4x-DGX-Sparks-TensorFold` (Apache-2.0)
- Engine: `bertholomus/TensorFold` @ `5940208`
- Kernel kit: `bertholomus/deepseek-v4.1-tensorfold-tp4-4xgb10` @ `6033ea48`
- Model: `huggingface.co/nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` @ `480550d3`
- Switchless-ring whitepaper: `whitepapers.openzeka.com/papers/dgx-spark-switchless-ring-tensor-parallel/`

---

This manual is sanitized for public sharing. It contains no internal addresses, hostnames,
credentials, or site-specific configuration. Replace the placeholders before use.
