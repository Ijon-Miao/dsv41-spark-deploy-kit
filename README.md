# 4×DGX Spark · DeepSeek-V4.1-Flash-1017 NVFP4 · TensorFold TP4

A small, sanitized deployment kit for serving **DeepSeek-V4.1-Flash-1017-NVFP4** on four
**NVIDIA DGX Spark (GB10)** machines wired as a switchless ConnectX-7 ring, using the
TensorFold native engine in TP4.

> **Note** — “Spark” here means the NVIDIA DGX Spark computer, **not** Apache Spark.

This repository contains only the pieces written for this deployment: the operations
manual, systemd units/drop-ins, the per-boot API-key generator, a verification script,
and patch notes. It does **not** redistribute the upstream recipe, model weights, or
container images.

## Contents

| Path | What it is |
|---|---|
| [`docs/deployment-manual.md`](docs/deployment-manual.md) | End-to-end guide: ring network, weights, image, prepare, start, autostart, API key, troubleshooting |
| [`docs/1214-nvfp4-variant-a.md`](docs/1214-nvfp4-variant-a.md) | Sanitized guide for 1214 NVFP4 **Variant A** (experts NVFP4 + Engram MXFP4, ~400 GB) |
| [`docs/1214-nvfp4-variant-b.md`](docs/1214-nvfp4-variant-b.md) | Sanitized guide for 1214 NVFP4 **Variant B** (experts NVFP4 only; Engram kept FP8, ~492 GB) |
| [`systemd/dsv41-flash.service`](systemd/dsv41-flash.service) | `oneshot` unit that starts all four ranks at boot |
| [`systemd/10-ring.conf.example`](systemd/10-ring.conf.example) | Drop-in with `HOME` and ring `WORKER`/`MASTER_ADDR` values |
| [`systemd/20-api-key.conf`](systemd/20-api-key.conf) | Generates the key before start and prints it last in the journal |
| [`systemd/dsv41-fabric-routes.service`](systemd/dsv41-fabric-routes.service) | Boot-time cross-hop routes for the ring |
| [`scripts/gen-api-key.sh`](scripts/gen-api-key.sh) | 32 random bytes → SHA-256 → 64 hex on tmpfs, mode 0600 |
| [`scripts/install-api-key.py`](scripts/install-api-key.py) | Patches the recipe's `start.sh` and installs the drop-in |
| [`scripts/dsv41-fabric-routes.sh.example`](scripts/dsv41-fabric-routes.sh.example) | Route template for the four nodes |
| [`scripts/verify_api.py`](scripts/verify_api.py) | Health, auth, chat (`391`), multimodal, metrics checks |
| [`patches/`](patches/) | Notes and reference diffs for the two local changes |
| [`route-a/`](route-a/) | Route-A overlay: NVMe prompt cache + 16 reliability/performance upgrades (build-33, 2026-12-25) |

## 1214 NVFP4 variants

Two sanitized documents cover converting `deepseek-ai/DeepSeek-V4.1-Flash-1214` into the
1017-NVFP4 tensor layout and serving it on the same four-Spark TensorFold TP4 stack:

| Variant | Engram handling | `engram_embed_quant` | Checkpoint size | Guide |
|---|---|---|---|---|
| A | FP8 → MXFP4 (lossy, ~105 GB) | `mxfp4` | ~400 GB | [`docs/1214-nvfp4-variant-a.md`](docs/1214-nvfp4-variant-a.md) |
| B (recommended) | source FP8 kept byte-identical (~203 GB) | `fp8` | ~492 GB | [`docs/1214-nvfp4-variant-b.md`](docs/1214-nvfp4-variant-b.md) |

Both guides use the RFC 5737 / RFC 2544 placeholders below and contain no real hostnames,
internal addresses, credentials, or personal paths. Model weights and container images are
not redistributed.

## route-a overlay (NVMe prompt cache + 16 upgrades)

The [`route-a/`](route-a/) directory adds an independent per-rank NVMe prompt snapshot cache
(200 GiB/rank), drain-aware start/stop, single-writer recovery controller, readiness gates,
SLI/cost/cache/storage observability, OpenAI/Anthropic/vLLM onboarding, and a clean build-33
engine measured at **0.747 s n=16 TTFT mean** (baseline 1.645 s, -54.6%). Start at
[`route-a/README.md`](route-a/README.md) and [`route-a/REPLICA.md`](route-a/REPLICA.md).
Engine binaries, models and weights are not redistributed; the route-a source delta is in
[`route-a/patches/route-a-build33.patch`](route-a/patches/route-a-build33.patch).

## Placeholders

Everything in this repository is sanitized. The documentation uses RFC 5737 / RFC 2544
addresses and generic hostnames:

| Placeholder | Meaning |
|---|---|
| `spark1` … `spark4` | the four machines; `spark1` is the head / rank 0 |
| `192.0.2.0/24` | ring segment A (spark1 ↔ spark2) |
| `198.51.100.0/24` | ring segment B (spark2 ↔ spark3) |
| `203.0.113.0/24` | ring segment C (spark3 ↔ spark4) |
| `198.18.0.0/24` | ring segment D (spark4 ↔ spark1) |
| `<HEAD_LAN_IP>` | the head's LAN/Wi-Fi address used by clients |
| `<IMAGE_TAG>` | the locally built `tensorfold-dsv41:native-<hash>` image |
| `<64HEX>` | the API key printed at start (never commit a real one) |

## Quick start

1. Read [`docs/deployment-manual.md`](docs/deployment-manual.md) in order.
2. Replace the placeholders in `10-ring.conf.example` and the route template.
3. Install the systemd units and drop-ins.
4. Run the endpoint check:

```bash
export DSV41_BASE_URL=http://<HEAD_LAN_IP>:8888
export DSV41_ALLOW_PRIVATE=1                     # this is a LAN/private endpoint
export DSV41_API_KEY=$(ssh root@<HEAD_LAN_IP> 'cat /run/dsv41-flash/api-key')
python3 scripts/verify_api.py
```

## Security model

- The API key is generated **on every start** from `/dev/urandom`, hashed with SHA-256,
  stored on tmpfs (`/run/dsv41-flash/api-key`, `0600`), and enforced by the engine through
  `--api-key-file`.
- `/health` stays open; `/v1/*` requires `Authorization: Bearer <key>`; `/metrics` is
  opened with `--metrics-open`.
- No credentials, internal addresses, hostnames, or Wi-Fi secrets are stored in this
  repository. `scripts/verify_api.py` reads the key from the environment.

## Not included

- The 400 GB NVFP4 checkpoint (download from Hugging Face or copy internally).
- The 38 GB container image (build with the upstream recipe or copy it).
- The upstream recipe source (`MiaAI-Lab/DeepSeek-V4.1-Flash-1017-4x-DGX-Sparks-TensorFold`,
  Apache-2.0) and the TensorFold engine/kit (see the manual's reference section).
- Any internal hostnames, IPs, keys, or site-specific configuration.

## Tested pins

| Component | Value |
|---|---|
| Model | `nvidia/DeepSeek-V4.1-Flash-1017-NVFP4` @ `480550d3` |
| Recipe | `MiaAI-Lab/DeepSeek-V4.1-Flash-1017-4x-DGX-Sparks-TensorFold` |
| Engine | `bertholomus/TensorFold` @ `5940208` |
| Kernel kit | `bertholomus/deepseek-v4.1-tensorfold-tp4-4xgb10` @ `6033ea48` |
| Base image | `nvcr.io/nvidia/pytorch:26.07-py3` |

## License

The files written for this kit are released under the MIT License (see [`LICENSE`](LICENSE)).
Upstream components keep their own licenses; no upstream source is redistributed here.
