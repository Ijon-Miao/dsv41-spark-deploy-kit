# -----------------------------------------------------------------------------
# nodes.sh — cluster topology helpers for the 4-Spark TP4 ring/mesh.
#
# The local machine is NCCL rank 0. WORKER, WORKER2 and WORKER3 are NCCL ranks
# 1-3 reached over SSH. Link detection derives each node's RoCE devices and GID
# index from routes/subnets; ring and mesh layouts are both supported.
#
# Sourced by start.sh, stop.sh and prepare.sh after config.sh.
# -----------------------------------------------------------------------------

readonly SSH_UNREACHABLE_STATUS=255
readonly SSH_OPTIONS=(
  -o BatchMode=yes
  -o ConnectTimeout=10
  -o ServerAliveInterval=15
)
readonly RING_MIN_RANKS=4
readonly IMAGE_HASH_CHARS=64
readonly DEFAULT_NCCL_CHANNELS=4

# Name of worker i's own setting: NAME for worker 1, NAME<i> for workers 2-3.
# Args: $1 — base variable name; $2 — worker index (1-based).
wvar() {
  local base_name="${1:?base name required}"
  local index="${2:?worker index required}"

  [[ "$index" =~ ^[1-9][0-9]*$ ]] || die "worker index must be a positive integer, not $index"
  if (( index == 1 )); then
    printf '%s\n' "$base_name"
  else
    printf '%s%s\n' "$base_name" "$index"
  fi
}

# Value of worker i's numbered setting (empty when unset).
# Args: $1 — base variable name; $2 — worker index.
wval() {
  local base_name="${1:?base name required}"
  local index="${2:?worker index required}"
  local variable_name

  variable_name="$(wvar "$base_name" "$index")"
  printf '%s\n' "${!variable_name:-}"
}

# SSH target of worker i.
# Args: $1 — worker index.
worker_host() {
  wval WORKER "${1:?worker index required}"
}

# Worker indices used by this start: 1 .. TP-1.
worker_ids() {
  seq 1 $((TP - 1))
}

# Worker indices that are configured (used by stop.sh to stop every configured worker).
configured_workers() {
  local index

  for index in 1 2 3; do
    [[ -z "$(worker_host "$index")" ]] || printf '%s\n' "$index"
  done
}

# Validate TP and that WORKER .. WORKER<TP-1> are set and distinct.
check_workers() {
  local index other_index host other_host

  [[ "$TP" == "$TP_WORLD_SIZE" ]] || die "this recipe serves four Sparks (TP=$TP_WORLD_SIZE), not $TP"
  for index in $(worker_ids); do
    host="$(worker_host "$index")"
    [[ -n "$host" ]] ||
      die "TP=$TP needs $((TP - 1)) workers: set $(wvar WORKER "$index")=user@<address of rank $index> in scripts/local.sh (see scripts/local.sh.example)"
    for (( other_index = 1; other_index < index; other_index++ )); do
      other_host="$(worker_host "$other_index")"
      [[ "$host" != "$other_host" ]] ||
        die "$(wvar WORKER "$index") and $(wvar WORKER "$other_index") are the same node ($host)"
    done
  done
}

# Workers unreachable during DRY_RUN (their values print as <WORKERn:...>).
declare -A WORKER_DOWN=()

# Run a command on worker i (NCCL rank i). Key-based SSH only, no prompts.
# Args: $1 — worker index; $2.. — remote command and arguments.
worker() {
  local index="${1:?worker index required}"
  local host

  shift
  [[ -z "${WORKER_DOWN[$index]:-}" ]] || return "$SSH_UNREACHABLE_STATUS"
  host="$(worker_host "$index")"
  # Launcher locks belong to the parent process, not persistent SSH children.
  ssh "${SSH_OPTIONS[@]}" "$host" "$@" 8>&- 9>&-
}

# Save a container log (gzipped with timestamps), keeping the newest $4 files for that rank.
# Args: $1 — directory; $2 — rank; $3 — container; $4 — keep count.
# Prints the saved filename. Self-contained: sent to workers via `declare -f`.
save_log() {
  local directory="${1:?directory required}"
  local rank="${2:?rank required}"
  local container="${3:?container required}"
  local keep="${4:?keep required}"
  local timestamp filename suffix=0

  [[ "$keep" =~ ^[0-9]+$ ]] && (( keep > 0 )) || return 0
  docker inspect "$container" >/dev/null 2>&1 || return 0
  mkdir -p "$directory" || return 1
  timestamp="$(date +%Y%m%d-%H%M%S)"
  filename="$directory/$timestamp-rank$rank.log.gz"
  while [[ -e "$filename" ]]; do
    suffix=$((suffix + 1))
    filename="$directory/$timestamp.$suffix-rank$rank.log.gz"
  done
  if ! docker logs --timestamps "$container" 2>&1 | gzip > "$filename"; then
    rm -f "$filename"
    return 1
  fi
  ls -1 "$directory"/*-rank"$rank".log.gz 2>/dev/null |
    { grep -vxF "$filename" || true; } |
    LC_ALL=C sort -r | tail -n +"$keep" | xargs -r rm -f --
  printf '%s\n' "$filename"
}

# Save worker i's rank log into its ~/.cache/dsv41-tensorfold/logs directory.
# Args: $1 — worker index.
worker_save_log() {
  local index="${1:?worker index required}"

  worker "$index" "$(declare -f save_log); save_log \"/root/route-a-1214/logs\" $index '$CONTAINER_NAME' '$LOG_KEEP'"
}

# Verify worker i is configured and reachable; DRY_RUN tolerates unreachable workers.
# Args: $1 — worker index.
need_worker() {
  local index="${1:?worker index required}"
  local variable_name host

  variable_name="$(wvar WORKER "$index")"
  host="$(worker_host "$index")"
  [[ -n "$host" ]] ||
    die "$variable_name is not set: put $variable_name=user@<worker address> in scripts/local.sh (see scripts/local.sh.example)"
  worker "$index" true 2>/dev/null && return 0
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    warn "DRY_RUN: cannot ssh to $host ($variable_name): its values print as <$variable_name:...>"
    WORKER_DOWN[$index]=1
    return 0
  fi
  die "cannot ssh to $host without a password: set up key-based ssh (ssh-copy-id $host)"
}

# Verify every configured worker for this start.
need_workers() {
  local index

  for index in $(worker_ids); do
    need_worker "$index"
  done
}

# Keep only a rank's own weight file when filtering manifest paths; empty $1 keeps all.
# Args: $1 — optional 2D node index.
filter_rank() {
  local node="${1:-}"

  awk -v keep="rank${node}of4-" -v on="${node:+1}" 'on && $0 ~ /\/rank-cache\// && index($0, keep) == 0 { next } { print }'
}

# NFS server address for worker i: NFS_SERVER<i>, else this node's address on that worker's link.
# Args: $1 — worker index.
nfs_server() {
  local index="${1:?worker index required}"
  local configured_server

  configured_server="$(wval NFS_SERVER "$index")"
  printf '%s\n' "${configured_server:-${LINK_HEAD_ADDR[$index]:-}}"
}

# Ensure worker i has the read-only NFS docker volume (or local bind path) at NFS_VOLUME.
# Args: $1 — worker index.
ensure_nfs_volume() {
  local index="${1:?worker index required}"
  local host server existing_options

  host="$(worker_host "$index")"
  # Local-bind mode: NFS_VOLUME is an absolute path, so docker -v makes it a host bind mount.
  # Each worker keeps its own complete copy; prepare.sh's local_hf_sync fills it.
  if [[ "$NFS_VOLUME" == /* ]]; then
    worker "$index" "mkdir -p '$NFS_VOLUME'" >/dev/null || die "cannot create $NFS_VOLUME on $host"
    worker "$index" "test -d '$NFS_VOLUME'" >/dev/null || die "$NFS_VOLUME is missing on $host"
    return 0
  fi

  server="$(nfs_server "$index")"
  [[ -n "$server" ]] ||
    die "no NFS server address for $host: set $(wvar NFS_SERVER "$index") to the head's address on that worker's link"
  existing_options="$(worker "$index" "docker volume inspect -f '{{index .Options \"device\"}} {{index .Options \"o\"}}' '$NFS_VOLUME'" 2>/dev/null || true)"
  if [[ -z "$existing_options" ]]; then
    worker "$index" "docker volume create --driver local --opt type=nfs --opt device=':$NFS_PATH' \
      --opt o='addr=$server,nfsvers=4.2,ro,nconnect=8,rsize=1048576,wsize=1048576,hard,timeo=600' '$NFS_VOLUME'" >/dev/null ||
      die "could not create the docker volume $NFS_VOLUME on $host"
  elif [[ "${existing_options%% *}" != ":$NFS_PATH" || "$existing_options" != *"addr=$server,"* ]]; then
    die "$host's docker volume $NFS_VOLUME is ${existing_options%% *} from ${existing_options#* }, not :$NFS_PATH from $server: remove it there (docker volume rm $NFS_VOLUME) or set NFS_VOLUME / NFS_PATH / $(wvar NFS_SERVER "$index")"
  fi
}

# Run a command in a throwaway container on worker i with NFS_VOLUME mounted read-only at /hf.
# Args: $1 — worker index; $2 — entrypoint; $3.. — command arguments.
worker_nfs() {
  local index="${1:?worker index required}"
  local entrypoint

  shift
  entrypoint="${1:?entrypoint required}"
  shift
  worker "$index" "docker run --rm --network none --entrypoint '$entrypoint' -v '$NFS_VOLUME:/hf:ro' '$IMAGE' $(printf '%q ' "$@")"
}

# Link worker i's own checkpoint into its HF-cache layout (NFS_VOLUME as absolute path).
# Args: $1 — worker index; $2 — host; $3 — checkpoint source; $4 — snapshot relative path; $5 — target node.
link_checkpoint_on_worker() {
  local index="${1:?worker index required}"
  local host="${2:?host required}"
  local source="${3:?source required}"
  local snapshot_relative="${4:?snapshot path required}"
  local node="${5:?node required}"

  worker "$index" "test -f '$source/model.safetensors.index.json'" ||
    die "$host has no checkpoint at $source: set LOCAL_WEIGHTS_SRC"
  log "Local-bind: $host uses its own checkpoint at $source (node $node)"

  # The HF-cache layout must resolve inside a container too, where only $NFS_VOLUME is
  # mounted at /hf: blobs/ holds hard links to this node's checkpoint files (no extra
  # space, same filesystem) and snapshots/<rev>/<name> -> ../../blobs/<name> is relative,
  # so the whole chain stays under /hf. Absolute links into /models/... would dangle.
  worker "$index" "set -e
    hub='$NFS_VOLUME/hub/models--${MODEL_ID//\//--}'
    snap='$NFS_VOLUME/$snapshot_relative'
    mkdir -p \"\$hub/blobs\" \"\$snap\"
    for f in '$source'/* '$source'/.gitattributes; do
      [ -e \"\$f\" ] || continue
      n=\${f##*/}
      if [ -d \"\$f\" ]; then
        [ -d \"\$hub/blobs/\$n\" ] || cp -al \"\$f\" \"\$hub/blobs/\$n\"
      elif [ ! -e \"\$hub/blobs/\$n\" ]; then
        ln \"\$f\" \"\$hub/blobs/\$n\" 2>/dev/null || cp -l \"\$f\" \"\$hub/blobs/\$n\"
      fi
      ln -sfn \"../../blobs/\$n\" \"\$snap/\$n\"
    done" >/dev/null ||
    die "cannot link the checkpoint into $NFS_VOLUME on $host"
}

# Copy token map, served model view and kernel kit to worker i's own HF-cache layout.
# Args: $1 — worker index; $2 — host.
sync_small_assets_to_worker() {
  local index="${1:?worker index required}"
  local host="${2:?host required}"

  worker "$index" "mkdir -p '$NFS_VOLUME/$DATA_SUB/rank-cache' '$NFS_VOLUME/$KIT_SUB'" >/dev/null ||
    die "cannot create $NFS_VOLUME on $host"
  if [[ -s "$DATA_DIR/dsv41_token_map.json" ]]; then
    tar -C "$HF_CACHE" -cf - "$DATA_SUB/dsv41_token_map.json" |
      worker "$index" "tar -C '$NFS_VOLUME' -xf -" ||
      die "cannot copy the token map to $host"
  fi
  # The served model view ($DATA_SUB/model): prepare.sh made it on this Spark with
  # relative links (../../../hub/...), which stay valid when unpacked here.
  if [[ -d "$DATA_DIR/model" ]]; then
    tar -C "$HF_CACHE" -cf - "$DATA_SUB/model" |
      worker "$index" "tar -C '$NFS_VOLUME' -xf -" ||
      die "cannot copy the served model view to $host"
  fi
  if [[ -d "$HF_CACHE/$KIT_SUB/kit" ]]; then
    tar -C "$HF_CACHE" -cf - "$KIT_SUB" |
      worker "$index" "tar -C '$NFS_VOLUME' -xf -" ||
      die "cannot copy the kernel kit to $host"
  fi
}

# Bake node $2's weight file on worker i when it is not already present.
# Args: $1 — worker index; $2 — host; $3 — snapshot relative path; $4 — node; $5 — weight file path.
bake_rank_file_on_worker() {
  local index="${1:?worker index required}"
  local host="${2:?host required}"
  local snapshot_relative="${3:?snapshot path required}"
  local node="${4:?node required}"
  local weight_file="${5:?weight file required}"
  local filename existing

  filename="${weight_file##*/}"
  existing="$(worker "$index" "ls '$NFS_VOLUME/$DATA_SUB/rank-cache/$filename' 2>/dev/null" || true)"
  [[ -z "$existing" ]] || return 0

  log "Baking node $node's weight file on $host (~80 GB, a few minutes)"
  worker "$index" "docker run --rm --network none -e HOME=/tmp -v '$NFS_VOLUME:/hf' --entrypoint tf-dsv41-rank-cache '$IMAGE' '/hf/$snapshot_relative' '/hf/$DATA_SUB/rank-cache' $node 4 --parity" >/dev/null ||
    die "baking node $node's weight file on $host failed"
}

# Local-bind mode (NFS_VOLUME is an absolute path): give worker i everything its rank reads,
# with no NFS and no big transfer. The checkpoint is linked from the worker's own copy
# (LOCAL_WEIGHTS_SRC), the token map and kit are copied from here (small), and the worker's
# weight file is baked locally from the same checkpoint.
# Args: $1 — worker index.
local_hf_sync() {
  local index="${1:?worker index required}"
  local host source revision snapshot_relative node weight_file

  [[ "$NFS_VOLUME" == /* ]] || return 0
  host="$(worker_host "$index")"
  source="${LOCAL_WEIGHTS_SRC:-/models/DeepSeek-V4.1-Flash-1017-NVFP4}"
  revision="$(snapshot_rev)"
  snapshot_relative="hub/models--${MODEL_ID//\//--}/snapshots/$revision"
  node="$(node_order | cut -d, -f$((index + 1)))"

  link_checkpoint_on_worker "$index" "$host" "$source" "$snapshot_relative" "$node"
  sync_small_assets_to_worker "$index" "$host"
  weight_file="$(rank_file "$node")"
  [[ -n "$weight_file" ]] || die "node $node's weight file was not baked on this Spark"
  bake_rank_file_on_worker "$index" "$host" "$snapshot_relative" "$node" "$weight_file"
}

# This node's side of the link to a peer: "<address> <netdev> <rdma device> <gid index>".
# The netdev and source address come from the route to the peer; the RDMA device from sysfs;
# the GID index is the RoCE v2 entry holding this node's IPv4 address (an all-zero or v1
# entry makes NCCL fail about a minute in). Self-contained: sent to workers via `declare -f`.
# Args: $1 — peer IPv4 address.
link_info() {
  local peer="${1:?peer required}"
  local route device source hca index type gid gid_entry wanted

  route="$(ip -o -4 route get "$peer" 2>/dev/null)" || return 1
  device="$(sed -n 's/.* dev \([^ ]*\).*/\1/p' <<<"$route")"
  source="$(sed -n 's/.* src \([^ ]*\).*/\1/p' <<<"$route")"
  hca="$(ls /sys/class/net/"$device"/device/infiniband 2>/dev/null | head -1)"
  index=""
  if [[ -n "$hca" ]]; then
    wanted="$(printf '0000:0000:0000:0000:0000:ffff:%02x%02x:%02x%02x' $(tr '.' ' ' <<<"$source"))"
    for gid_entry in /sys/class/infiniband/"$hca"/ports/1/gids/*; do
      gid="$(cat "$gid_entry" 2>/dev/null)" || continue
      [[ "$gid" == "$wanted" ]] || continue
      type="$(cat /sys/class/infiniband/"$hca"/ports/1/gid_attrs/types/"${gid_entry##*/}" 2>/dev/null)"
      [[ "$type" == *v2* ]] && {
        index="${gid_entry##*/}"
        break
      }
    done
  fi
  printf '%s %s %s %s\n' "$source" "$device" "${hca:--}" "${index:--}"
}

# RoCE devices this node can run the link on: the link's own device first, then any other
# RoCE device whose RoCE v2 IPv4 GID sits at the same index (second CX7 port on the link
# subnet, or the second PCIe link of the same QSFP port). Self-contained: sent to workers.
# Args: $1 — netdev; $2 — GID index.
rails() {
  local device="${1:?netdev required}"
  local gid_index="${2:?gid index required}"
  local netdev cidr network hcas other address index netdev_tail other_device ib_device

  cidr="$(ip -o -4 addr show dev "$device" | awk '{print $4}' | head -1)"
  network="$(python3 -c "import ipaddress,sys; print(ipaddress.ip_interface(sys.argv[1]).network)" "$cidr")"
  hcas="$(ls /sys/class/net/"$device"/device/infiniband | head -1)"
  for netdev in /sys/class/net/*; do
    other="${netdev##*/}"
    [[ "$other" == "$device" || ! -d "$netdev/device/infiniband" || "$(cat "$netdev/operstate" 2>/dev/null)" != "up" ]] && continue
    address="$(ip -o -4 addr show dev "$other" | awk '{print $4}' | head -1)"
    [[ -n "$address" ]] || continue
    python3 -c "import ipaddress,sys; interface=ipaddress.ip_interface(sys.argv[1]); network=ipaddress.ip_network(sys.argv[2]); sys.exit(interface not in network and interface.ip not in network)" "$address" "$network" || continue
    index="$(ls "$netdev/device/infiniband" | head -1)"
    [[ "$(cat "/sys/class/infiniband/$index/ports/1/gid_attrs/types/$gid_index" 2>/dev/null)" == *v2* ]] || continue
    hcas+=",$index"
  done

  # A DGX Spark's QSFP port reaches the GB10 over two independent PCIe Gen5 x4 links, so one
  # cabled port shows up as two netdevs and two RoCE devices (rocep1s0f0 and roceP2p1s0f0).
  # Pair the twin by name (same fN/npM tail, different PCIe prefix), never adding a device twice.
  netdev_tail="${device##*f}"
  [[ "$device" =~ f[0-9]+np[0-9]+$ ]] || {
    printf '%s\n' "$hcas"
    return 0
  }
  for netdev in /sys/class/net/*; do
    other_device="${netdev##*/}"
    [[ "$other_device" == "$device" || "$other_device" != *f"$netdev_tail" ]] && continue
    [[ -d "$netdev/device/infiniband" && "$(cat "$netdev/operstate" 2>/dev/null)" == "up" ]] || continue
    ib_device="$(ls "$netdev/device/infiniband" | head -1)"
    [[ -n "$ib_device" && ",$hcas," != *",$ib_device,"* ]] || continue
    [[ "$(cat "/sys/class/infiniband/$ib_device/ports/1/gid_attrs/types/$gid_index" 2>/dev/null)" == *v2* ]] || continue
    hcas+=",$ib_device"
  done
  printf '%s\n' "$hcas"
}

# Port info of a RoCE device: "<netdev> <IPv4 address> <MTU>" ("- - -" when absent).
# Self-contained: sent to workers via `declare -f`.
# Args: $1 — RDMA device name.
rail_info() {
  local device="${1:?device required}"
  local netdev

  for netdev in /sys/class/infiniband/"$device"/device/net/*; do
    [[ -d "$netdev" ]] || continue
    printf '%s %s %s\n' \
      "${netdev##*/}" \
      "$(ip -o -4 addr show dev "${netdev##*/}" | awk '{print $4}' | head -1 | cut -d/ -f1)" \
      "$(cat "$netdev/mtu" 2>/dev/null || echo 1500)"
    return 0
  done
  printf '%s\n' "- - -"
}

# Full-MTU, unfragmentable ping bound to a specific rail (self-contained for workers).
# Args: $1 — local netdev; $2 — peer IPv4; $3 — MTU.
rail_ping() {
  local netdev="${1:?netdev required}"
  local peer="${2:?peer required}"
  local mtu="${3:?mtu required}"
  local -r icmp_header_bytes=28

  ping -c2 -W2 -I "$netdev" -M do -s $(( mtu - icmp_header_bytes )) "$peer" >/dev/null 2>&1
}

# Run link_info on worker i for the given peer address.
# Args: $1 — worker index; $2 — peer address.
worker_link_info() {
  worker "${1:?worker index required}" "$(declare -f link_info); link_info ${2:?peer required}"
}

# Per-rank link data filled by detect_links:
# NODE_DEV[r], NODE_HCAS[r], NODE_GID[r], LINK_HEAD_ADDR[i], LINK_WORKER_ADDR[i].
declare -a NODE_DEV=() NODE_HCAS=() NODE_GID=() LINK_HEAD_ADDR=() LINK_WORKER_ADDR=()
# Ring NCCL graph prefix per rank and RoCE devices toward each peer ("r s" -> hcas).
declare -a NODE_GRAPH=()
declare -A TOWARD=()

# Image identity template (no spaces: worker() passes it through ssh).
readonly IMAGE_IDENT_TEMPLATE='{{.RootFS.Layers}}{{.Config.Env}}{{.Config.Entrypoint}}{{.Config.Cmd}}{{.Config.WorkingDir}}'

# Content-derived image identity (layers' diffIDs and runtime config); "missing" if absent.
# Args: $1 — image reference.
image_ident() {
  local image="${1:?image required}"
  local identity

  identity="$(docker image inspect -f "$IMAGE_IDENT_TEMPLATE" "$image" 2>/dev/null)" && sha256sum <<<"$identity" | cut -c1-"$IMAGE_HASH_CHARS" || printf 'missing\n'
}

# Content-derived image identity on worker i.
# Args: $1 — worker index; $2 — image reference.
worker_image_ident() {
  local index="${1:?worker index required}"
  local image="${2:?image required}"
  local identity

  identity="$(worker "$index" docker image inspect -f "$IMAGE_IDENT_TEMPLATE" "$image" 2>/dev/null)" && sha256sum <<<"$identity" | cut -c1-"$IMAGE_HASH_CHARS" || printf 'missing\n'
}

# Worker i's CX7 address directly reachable from one of this node's CX7 ports (same subnet,
# no gateway), used when WORKER was given by a LAN address. Empty output when none.
# Args: $1 — worker index.
cx7_peer() {
  local index="${1:?worker index required}"
  local address route device

  for address in $(worker "$index" 'for d in /sys/class/net/*; do [ -d "$d/device/infiniband" ] && ip -o -4 addr show dev "${d##*/}"; done' 2>/dev/null |
    awk '{print $4}' | cut -d/ -f1); do
    route="$(ip -o -4 route get "$address" 2>/dev/null)" || continue
    [[ "$route" == *" via "* ]] && continue
    device="$(sed -n 's/.* dev \([^ ]*\).*/\1/p' <<<"$route")"
    [[ -d "/sys/class/net/$device/device/infiniband" ]] && {
      printf '%s\n' "$address"
      return 0
    }
  done
  return 1
}

# Before enabling a second rail, probe both directions against the peer's matching rail;
# drop a rail from both lists with a warning when it does not reach the peer.
probe_rails() {
  local -a head_hcas worker_hcas kept_head=() kept_worker=()
  local index head_device head_address head_mtu worker_device worker_address worker_mtu mtu=0 reachable

  IFS=, read -ra head_hcas <<<"$HEAD_HCAS"
  IFS=, read -ra worker_hcas <<<"$WORKER_HCAS"
  (( ${#head_hcas[@]} > 1 && ${#head_hcas[@]} == ${#worker_hcas[@]} )) || return 0
  [[ -z "${WORKER_DOWN[1]:-}" ]] || {
    warn "DRY_RUN: the second rail ($HEAD_HCAS / $WORKER_HCAS) is not probed: the worker cannot be reached"
    return 0
  }
  kept_head=("${head_hcas[0]}")
  kept_worker=("${worker_hcas[0]}")
  for (( index = 1; index < ${#head_hcas[@]}; index++ )); do
    read -r head_device head_address head_mtu <<<"$(rail_info "${head_hcas[index]}")"
    read -r worker_device worker_address worker_mtu <<<"$(worker 1 "$(declare -f rail_info); rail_info ${worker_hcas[index]}")"
    reachable=0
    if [[ "$head_address" =~ ^[0-9.]+$ && "$worker_address" =~ ^[0-9.]+$ && "$head_mtu" =~ ^[0-9]+$ && "$worker_mtu" =~ ^[0-9]+$ ]]; then
      mtu=$(( head_mtu < worker_mtu ? head_mtu : worker_mtu ))
      if rail_ping "$head_device" "$worker_address" "$mtu" &&
        worker 1 "$(declare -f rail_ping); rail_ping $worker_device $head_address $mtu"; then
        reachable=1
      fi
    fi
    if (( reachable )); then
      kept_head+=("${head_hcas[index]}")
      kept_worker+=("${worker_hcas[index]}")
      log "Rail ${head_hcas[index]} <-> ${worker_hcas[index]}: $head_address <-> $worker_address reaches the peer (MTU $mtu): used"
    else
      warn "second rail ${head_hcas[index]} (${head_address:--}, MTU ${head_mtu:--}) <-> ${worker_hcas[index]} (${worker_address:--}, MTU ${worker_mtu:--}) does not reach the peer: NOT used, running on fewer rails. Give both twins an IPv4 address on one subnet per rail with the same MTU on both Sparks (README), or set NCCL_RAILS=1 to silence this"
    fi
  done
  HEAD_HCAS="$(IFS=,; echo "${kept_head[*]}")"
  WORKER_HCAS="$(IFS=,; echo "${kept_worker[*]}")"
}

# TP=2 link discovery: fill HEAD_* / WORKER_* and the rank arrays for two ranks.
detect_link() {
  local peer cx7

  peer="${FABRIC_PEER:-${WORKER#*@}}"
  # A host name (e.g. an /etc/hosts alias) is resolved first: ip route get takes addresses.
  if [[ ! "$peer" =~ ^[0-9]+(\.[0-9]+){3}$ ]]; then
    peer="$(getent ahostsv4 "$peer" | awk 'NR == 1 {print $1}')" || true
    [[ -n "$peer" ]] || die "cannot resolve ${FABRIC_PEER:-${WORKER#*@}} to an IPv4 address"
  fi
  read -r HEAD_ADDR HEAD_DEV HEAD_HCA HEAD_GID <<<"$(link_info "$peer")" || true
  [[ -n "${HEAD_ADDR:-}" ]] || die "no route from this node to $peer"
  # WORKER given by a LAN address (the route goes out a port without RoCE): use its CX7 address.
  if [[ -z "${FABRIC_PEER:-}" && "${HEAD_HCA:--}" == "-" ]] && cx7="$(cx7_peer 1)"; then
    log "$peer is reached over $HEAD_DEV, not a CX7 port: using the worker's CX7 address $cx7 for the link (FABRIC_PEER)"
    peer="$cx7"
    read -r HEAD_ADDR HEAD_DEV HEAD_HCA HEAD_GID <<<"$(link_info "$peer")" || true
  fi
  read -r WORKER_ADDR WORKER_DEV WORKER_HCA WORKER_GID <<<"$(worker_link_info 1 "$HEAD_ADDR")" || true
  [[ -n "${WORKER_ADDR:-}" ]] || die "the worker has no route back to $HEAD_ADDR"

  # Every rail (both PCIe twins of the cabled port, a second cabled port): a chunk's all-gather
  # is ~1.8x faster on two rails.
  HEAD_HCAS="$(rails "$HEAD_DEV" "$HEAD_GID")"
  WORKER_HCAS="$(worker 1 "$(declare -f rails); rails $WORKER_DEV $WORKER_GID")"
  [[ "${NCCL_RAILS:-2}" == 1 ]] && {
    HEAD_HCAS="$HEAD_HCA"
    WORKER_HCAS="$WORKER_HCA"
  }
  [[ "${NCCL_RAILS:-2}" == 1 ]] || probe_rails
  [[ "$(tr ',' '\n' <<<"$HEAD_HCAS" | wc -l)" == "$(tr ',' '\n' <<<"$WORKER_HCAS" | wc -l)" ]] || {
    HEAD_HCAS="$HEAD_HCA"
    WORKER_HCAS="$WORKER_HCA"
  }
  local variable_name
  for variable_name in HEAD_HCA HEAD_GID WORKER_HCA WORKER_GID; do
    [[ "${!variable_name}" != "-" ]] ||
      die "no RoCE device or RoCE v2 GID for the link ($variable_name): is $HEAD_DEV / $WORKER_DEV the CX7 port between the Sparks? Set FABRIC_PEER to the worker's CX7 address"
  done
  NODE_DEV=("$HEAD_DEV" "$WORKER_DEV")
  NODE_HCAS=("$HEAD_HCAS" "$WORKER_HCAS")
  NODE_GID=("$HEAD_GID" "$WORKER_GID")
  LINK_HEAD_ADDR[1]="$HEAD_ADDR"
  LINK_WORKER_ADDR[1]="$WORKER_ADDR"
  MASTER_ADDR="${MASTER_ADDR:-$HEAD_ADDR}"
}

# This node's inventory for link pairing: default-route netdev, route-to-master status,
# and one line per up RoCE netdev with an IPv4 address. Self-contained: sent to workers.
# Args: $1 — optional master IPv4 address.
node_inventory() {
  local netdev_path device hca cidr wanted index gid_entry

  printf 'default %s\n' "$(ip -o -4 route show default 2>/dev/null | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -1)"
  if [[ -n "${1:-}" ]]; then
    ip -o -4 route get "$1" >/dev/null 2>&1 && printf 'master ok\n' || printf 'master none\n'
  fi
  for netdev_path in /sys/class/net/*; do
    device="${netdev_path##*/}"
    [[ -d "$netdev_path/device/infiniband" && "$(cat "$netdev_path/operstate" 2>/dev/null)" == "up" ]] || continue
    hca="$(ls "$netdev_path/device/infiniband" | head -1)"
    for cidr in $(ip -o -4 addr show dev "$device" | awk '{print $4}'); do
      wanted="$(printf '0000:0000:0000:0000:0000:ffff:%02x%02x:%02x%02x' $(tr '.' ' ' <<<"${cidr%/*}"))"
      index="-"
      for gid_entry in /sys/class/infiniband/"$hca"/ports/1/gids/*; do
        [[ "$(cat "$gid_entry" 2>/dev/null)" == "$wanted" ]] || continue
        [[ "$(cat /sys/class/infiniband/"$hca"/ports/1/gid_attrs/types/"${gid_entry##*/}" 2>/dev/null)" == *v2* ]] && {
          index="${gid_entry##*/}"
          break
        }
      done
      printf '%s %s %s %s\n' "$device" "$hca" "$cidr" "$index"
    done
  done
}

# Pair nodes by shared subnet (stdin: node_inventory lines prefixed with rank). Prints:
# "rank <r> <netdev> <hcas> <gid>", "peer <i> <worker-address>", "missing <a> <b>",
# "ring <ranks...>", "toward <r> <s> <hcas>", and "prefix <len>". Args: rank numbers.
pair_links() {
  python3 -c '
import ipaddress
import sys

nodes = {}
default = {}
for line in sys.stdin:
    fields = line.split()
    if len(fields) == 3 and fields[1] == "default":
        default[int(fields[0])] = fields[2]
    elif len(fields) == 5:
        nodes.setdefault(int(fields[0]), []).append(
            (fields[1], fields[2], ipaddress.ip_interface(fields[3]), fields[4])
        )

ranks = [int(value) for value in sys.argv[1:]]
# Pick one common subnet globally so every rank uses the same bootstrap rail.
common = set.intersection(
    *(set(entry[2].network for entry in nodes.get(rank, [])) for rank in ranks)
)
bootstrap_net = min(
    common,
    key=lambda network: (network.version, int(network.network_address), network.prefixlen),
    default=None,
)

def linked(entry, others):
    return any(entry[2].network == other[2].network for other in others)

links = {rank: set() for rank in ranks}
for rank in ranks:
    used = set()
    for peer in ranks:
        if peer == rank:
            continue
        mine = [entry for entry in nodes.get(rank, []) if linked(entry, nodes.get(peer, []))]
        if not mine:
            if rank < peer:
                print("missing", rank, peer)
            continue
        links[rank].add(peer)
        used.update(id(entry) for entry in mine)
        print("toward", rank, peer, ",".join(dict.fromkeys(entry[1] for entry in mine)))
        if rank == 0:
            print("peer", peer, min(entry[2].ip for entry in nodes[peer] if linked(entry, mine)))
    hcas = []
    gids = set()
    for entry in nodes.get(rank, []):  # in the node sysfs order
        if id(entry) in used and entry[1] not in hcas:
            hcas.append(entry[1])
            gids.add(entry[3])
    bootstrap = default.get(rank) or "-"
    if bootstrap_net is not None:
        bootstrap = min(
            (entry for entry in nodes[rank] if entry[2].network == bootstrap_net),
            key=lambda entry: entry[2].ip,
        )[0]
    print("rank", rank, bootstrap, ",".join(hcas) or "-", gids.pop() if len(gids) == 1 else "-")

def splits(prefix_length):
    for rank in ranks:
        for peer in links[rank]:
            mine = [entry for entry in nodes.get(rank, []) if linked(entry, nodes.get(peer, []))]
            theirs = [other for other in nodes.get(peer, []) if linked(other, mine)]
            nets = [
                ipaddress.ip_interface(f"{entry[2].ip}/{prefix_length}").network
                for entry in mine
            ]
            if len(set(nets)) != len(nets) or any(
                sum(other[2].ip in net for other in theirs) != 1 for net in nets
            ):
                return False
    return True

own_prefix = max(
    (entry[2].network.prefixlen for rank in ranks for entry in nodes.get(rank, [])),
    default=32,
)
prefix = next(
    (value for value in range(own_prefix, 31) if splits(value)),
    None,
)
if prefix is not None:
    print("prefix", prefix)
if len(ranks) > 3 and all(len(links[rank]) == 2 for rank in ranks):
    order = [ranks[0], min(links[ranks[0]])]
    while len(order) <= len(ranks):
        next_rank = (links[order[-1]] - {order[-2]}).pop()
        if next_rank == order[0]:
            break
        order.append(next_rank)
    if len(order) == len(ranks):
        print("ring", *order)
' "$@"
}

# Start script matching the fabric: ./start-switchless.sh on a ring, ./start.sh on a switch.
launcher() {
  local fabric="${1:?fabric required}"

  if [[ "$fabric" == "ring" ]]; then
    printf './start-switchless.sh\n'
  else
    printf './start.sh\n'
  fi
}

FABRIC="mesh"
RING_PREFIX=""   # pair_links' prefix: NCCL_IB_SUBNET_PREFIX_LEN on a ring

# Resolve a host name or IPv4 address to an IPv4 address for a peer.
# Args: $1 — peer host/IP; $2 — label used in error messages.
resolve_peer_ipv4() {
  local peer="${1:?peer required}"
  local label="${2:-$1}"
  local resolved

  if [[ "$peer" =~ ^[0-9]+(\.[0-9]+){3}$ ]]; then
    printf '%s\n' "$peer"
    return 0
  fi
  resolved="$(getent ahostsv4 "$peer" | awk 'NR == 1 {print $1}')" || true
  [[ -n "$resolved" ]] || die "cannot resolve $label to an IPv4 address"
  printf '%s\n' "$resolved"
}

# Apply one pair_links output line to the global topology arrays.
# Args: $1 — kind; $2.. — fields.
apply_pair_link_line() {
  local kind="${1:?kind required}"
  local a="${2:-}" b="${3:-}" c="${4:-}" d="${5:-}" peer resolved

  case "$kind" in
    rank)
      NODE_DEV[$a]="${SOCKET_IFNAME:-$b}"
      NODE_HCAS[$a]="$c"
      NODE_GID[$a]="$d"
      [[ "$d" != "-" ]] || NODE_GID[$a]=""
      ;;
    peer)
      peer="$(wval FABRIC_PEER "$a")"
      peer="${peer:-$b}"
      peer="$(resolve_peer_ipv4 "$peer" "$(wvar FABRIC_PEER "$a")")"
      read -r LINK_HEAD_ADDR[a] _ <<<"$(link_info "$peer")" || true
      LINK_WORKER_ADDR[a]="$peer"
      ;;
    missing)
      MISSING_PAIRS+=" $a-$b"
      ;;
    ring)
      RING_ORDER="$a $b $c $d"
      ;;
    toward)
      TOWARD["$a $b"]="$c"
      ;;
    prefix)
      RING_PREFIX="$a"
      ;;
  esac
}

# Detect the cluster fabric and fill the per-rank topology arrays.
detect_links() {
  local rank index peer kind a b c d pairs line names order=""
  local -a inventory=()

  if (( TP == 2 )); then
    detect_link
    return 0
  fi
  [[ -n "$MASTER_ADDR" ]] || die "no MASTER_ADDR: set it to an address of this node that every worker reaches (its LAN address)"
  inventory[0]="$(node_inventory)"
  for index in $(worker_ids); do
    inventory[index]="$(worker "$index" "$(declare -f node_inventory); node_inventory $MASTER_ADDR" 2>/dev/null || true)"
    [[ "${inventory[index]}" != *"master none"* ]] ||
      die "$(worker_host "$index") has no route to MASTER_ADDR $MASTER_ADDR: set MASTER_ADDR to an address of this node it reaches"
  done
  pairs="$(for rank in "${!inventory[@]}"; do sed "s/^/$rank /" <<<"${inventory[$rank]}"; done | pair_links 0 $(worker_ids))" ||
    die "could not pair the nodes' links"

  MISSING_PAIRS=""
  RING_ORDER=""
  while read -r kind a b c d; do
    apply_pair_link_line "$kind" "$a" "$b" "$c" "$d"
  done <<<"$pairs"
  RING_ORDER="$(xargs <<<"$RING_ORDER")"

  # FABRIC_EXPECT: stop when the links are the other kind, naming the script that fits.
  if [[ -n "${FABRIC_EXPECT:-}" && ${#WORKER_DOWN[@]} == 0 ]]; then
    if [[ "$FABRIC_EXPECT" == "mesh" && -n "$MISSING_PAIRS" && -n "$RING_ORDER" ]]; then
      die "these $TP Sparks are cabled as a ring without a switch (no RoCE subnet between ranks$MISSING_PAIRS): use ./start-switchless.sh"
    elif [[ "$FABRIC_EXPECT" == "ring" && -z "$MISSING_PAIRS" ]]; then
      die "every pair of these $TP Sparks shares a RoCE subnet (a switch), not a ring: use ./start.sh"
    fi
  fi

  if [[ -n "$MISSING_PAIRS" && -n "$RING_ORDER" ]]; then
    if [[ "$RING_ORDER" != "$(seq -s ' ' 0 $((TP - 1)))" ]]; then
      for index in $(cut -d' ' -f2- <<<"$RING_ORDER"); do
        order+=", $(worker_host "$index")"
      done
      die "the Sparks are cabled as a ring, but the workers are not in its order (rank 0 to $((TP - 1)): this node$order around it): set WORKER .. $(wvar WORKER $((TP - 1))) in that order in scripts/local.sh (each with its own FABRIC_PEER, WORKER_WEIGHTS, NFS_SERVER and WORKER_HF_CACHE, if set)"
    fi
    FABRIC="ring"
    MISSING_PAIRS=""
    for index in $(worker_ids); do
      [[ -z "${LINK_HEAD_ADDR[$index]:-}" && -z "${WORKER_DOWN[$index]:-}" ]] || continue
      peer="$(wval FABRIC_PEER "$index")"
      [[ -n "$peer" ]] || {
        peer="$(worker_host "$index")"
        peer="${peer#*@}"
      }
      peer="$(resolve_peer_ipv4 "$peer" "$(wvar WORKER "$index")")"
      read -r LINK_HEAD_ADDR[index] _ <<<"$(link_info "$peer")" || true
      [[ -n "${LINK_HEAD_ADDR[$index]:-}" ]] || die "no route from this node to $peer ($(wvar WORKER "$index"))"
      LINK_WORKER_ADDR[$index]="$peer"
      log "rank $index ($(worker_host "$index")) is across the ring from this node: its rendezvous and NFS go to ${LINK_HEAD_ADDR[$index]} (through a neighbour)"
    done
    [[ "${RING_GRAPH:-1}" == 0 ]] || ring_graphs   # RING_GRAPH=0: NCCL picks the devices itself
  fi

  for rank in 0 $(worker_ids); do
    if [[ -n "${WORKER_DOWN[$rank]:-}" ]]; then
      names="$(wvar WORKER "$rank")"
      NODE_DEV[$rank]="<$names:netdev>"
      NODE_HCAS[$rank]="<$names:hcas>"
      NODE_GID[$rank]="<$names:gid>"
      LINK_HEAD_ADDR[$rank]="<head address toward $names>"
      LINK_WORKER_ADDR[$rank]="<$names:address>"
      continue
    fi
    names="this node"
    (( rank == 0 )) || names="$(worker_host "$rank")"
    [[ -n "${NODE_DEV[$rank]:-}" && "${NODE_DEV[$rank]}" != "-" ]] ||
      die "rank $rank ($names) has no default route: set SOCKET_IFNAME to the netdev of the network all the Sparks share"
    [[ -n "${NODE_HCAS[$rank]:-}" && "${NODE_HCAS[$rank]}" != "-" ]] ||
      die "rank $rank ($names) shares no RoCE subnet with any other rank: check the CX7 cabling and addresses (ip -4 addr)"
  done
  for line in $MISSING_PAIRS; do
    a="${line%-*}"
    b="${line#*-}"
    if [[ -n "${WORKER_DOWN[$a]:-}${WORKER_DOWN[$b]:-}" ]]; then
      warn "DRY_RUN: the link between ranks $a and $b is unknown (a worker that cannot be reached)"
      continue
    fi
    die "ranks $a and $b share no RoCE subnet: $TP Sparks need a link between every pair (a triangle of direct cables), or four a ring in rank order (on a ring of four no three Sparks are all cabled to each other: ./start-tp4-switchless.sh, or ./start.sh with a neighbour); see README"
  done
  return 0
}

# Resolve the NCCL graph path prefix for rank r and create its directory.
# Args: $1 — rank.
resolve_graph_path() {
  local rank="${1:?rank required}"
  local path

  if (( rank == 0 )); then
    path="$STATE_DIR/nccl-graph-rank0"
    mkdir -p "$STATE_DIR"
  else
    path="$(worker "$rank" 'mkdir -p /root/route-a-1214/state && echo "/root/route-a-1214/state/nccl-graph-rank'"$rank"'"')" ||
      die "could not reach $(worker_host "$rank") to write its NCCL graphs"
  fi
  printf '%s\n' "$path"
}

# Report (DRY_RUN) or create (real run) NCCL graph files for rank r.
# Args: $1 — rank.
prepare_rank_graphs() {
  local rank="${1:?rank required}"
  local previous next path spec graph_path graph_rank graph_peer

  previous=$(( (rank + TP - 1) % TP ))
  next=$(( (rank + 1) % TP ))
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    if (( rank == 0 )); then
      path="$STATE_DIR/nccl-graph-rank0"
    else
      path="$(worker "$rank" 'echo "/root/route-a-1214/state/nccl-graph-rank'"$rank"'"')" ||
        die "could not reach $(worker_host "$rank") for its NCCL graphs' path"
    fi
    log "DRY_RUN: rank $rank's NCCL graph files would be written to $path{,-link-prev,-link-next}.xml"
    NODE_GRAPH[$rank]="$path"
    return 0
  fi

  path="$(resolve_graph_path "$rank")"
  # The ring graph (rank r of TP), plus the node's two-rank links to its previous
  # (rank 1 there) and next (rank 0) neighbour for the 2D split's partner exchanges.
  for spec in "$path.xml $rank $previous" "$path-link-prev.xml 1 $previous" "$path-link-next.xml 0 $next"; do
    set -- $spec
    graph_path="$1"
    graph_rank="$2"
    graph_peer="$3"
    if (( rank == 0 )); then
      graph_xml "$rank" "$graph_rank" "$graph_peer" > "$graph_path"
    else
      graph_xml "$rank" "$graph_rank" "$graph_peer" | worker "$rank" "cat > '$graph_path'" ||
        die "could not write $graph_path on $(worker_host "$rank")"
    fi
  done
  NODE_GRAPH[$rank]="$path"
}

# Write NCCL graph files for every rank on a ring.
ring_graphs() {
  local rank

  for rank in 0 $(worker_ids); do
    [[ -z "${WORKER_DOWN[$rank]:-}" ]] || continue
    prepare_rank_graphs "$rank"
  done
}

# Emit an NCCL ring graph XML: channels listen on rank's devices toward the peer, alternating
# over a port and its PCIe twin. Args: $1 — rank; $2 — rank in communicator; $3 — peer.
graph_xml() {
  local rank="${1:?rank required}"
  local comm_rank="${2:?communicator rank required}"
  local peer="${3:?peer rank required}"
  local index channel_count device_index device_position channel_xml="" all_hcas toward_hcas xml graph_id pattern
  local -a graph_specs=("0 4" "1 3") disabled_specs=("4 6" "2 3" "3 5")

  IFS=, read -r -a all_hcas <<<"${NODE_HCAS[$rank]}"
  IFS=, read -r -a toward_hcas <<<"${TOWARD["$rank $peer"]:-}"
  (( ${#toward_hcas[@]} )) || die "rank $rank has no RoCE device toward rank $peer"
  channel_count="${NCCL_CHANNELS:-$DEFAULT_NCCL_CHANNELS}"
  for (( index = 0; index < channel_count; index++ )); do
    device_index=-1
    local device="${toward_hcas[index % ${#toward_hcas[@]}]}"
    for (( device_position = 0; device_position < ${#all_hcas[@]}; device_position++ )); do
      [[ "${all_hcas[device_position]}" == "$device" ]] && device_index="$device_position"
    done
    channel_xml+="    <channel><net dev=\"$device_index\"/><gpu dev=\"0\" rank=\"$comm_rank\"/><net dev=\"$device_index\"/></channel>"$'\n'
  done

  xml="<graphs version=\"1\">"$'\n'
  for graph_spec in "${graph_specs[@]}"; do
    graph_id="${graph_spec% *}"
    pattern="${graph_spec#* }"
    xml+="  <graph id=\"$graph_id\" pattern=\"$pattern\" crossnic=\"1\" nchannels=\"$channel_count\" speedintra=\"12\" speedinter=\"12\" latencyinter=\"0\" typeintra=\"LOC\" typeinter=\"P2C\" samechannels=\"1\">"$'\n'"$channel_xml  </graph>"$'\n'
  done
  for graph_spec in "${disabled_specs[@]}"; do
    graph_id="${graph_spec% *}"
    pattern="${graph_spec#* }"
    xml+="  <graph id=\"$graph_id\" pattern=\"$pattern\" crossnic=\"0\" nchannels=\"0\" speedintra=\"0\" speedinter=\"0\" latencyinter=\"0\" typeintra=\"LOC\" typeinter=\"LOC\" samechannels=\"0\"/>"$'\n'
  done
  printf '%s</graphs>\n' "$xml"
}

# NCCL environment flags for a TP=2 rank.
# Args: $1 — bootstrap netdev; $2 — RoCE devices; $3 — GID index.
nccl_env() {
  local device="${1:?netdev required}"
  local hcas="${2:?hcas required}"
  local gid="${3:?gid required}"
  local channels="${NCCL_CHANNELS:-$DEFAULT_NCCL_CHANNELS}"

  printf -- '-e NCCL_SOCKET_IFNAME=%s -e NCCL_IB_HCA=%s -e NCCL_IB_GID_INDEX=%s -e NCCL_MIN_NCHANNELS=%s -e NCCL_MAX_NCHANNELS=%s' \
    "$device" "$hcas" "$gid" "$channels" "$channels"
  [[ -z "${NCCL_DEBUG:-}" ]] || printf -- ' -e NCCL_DEBUG=%s' "$NCCL_DEBUG"
  printf '\n'
}

# NCCL environment flags for a TP>2 rank.
# Args: $1 — netdev; $2 — RoCE devices; $3 — GID index; $4 — optional NCCL graph file prefix.
nccl_env_n() {
  local device="${1:?netdev required}"
  local hcas="${2:?hcas required}"
  local gid="${3:-}"
  local graph_prefix="${4:-}"
  local ring_flags=""
  local channels="${NCCL_CHANNELS:-$DEFAULT_NCCL_CHANNELS}"

  if [[ "$FABRIC" == "ring" && -n "$graph_prefix" ]]; then
    ring_flags="-e NCCL_ALGO=${NCCL_ALGO:-Ring} -e NCCL_IB_MERGE_NICS=0 -e NCCL_GRAPH_FILE=/nccl-graph.xml -v ${graph_prefix}.xml:/nccl-graph.xml:ro"
    ring_flags+=" -e TF_DS_LINK_GRAPHS=/nccl-link-prev.xml,/nccl-link-next.xml"
    ring_flags+=" -v ${graph_prefix}-link-prev.xml:/nccl-link-prev.xml:ro -v ${graph_prefix}-link-next.xml:/nccl-link-next.xml:ro"
  elif [[ "$FABRIC" == "ring" ]]; then
    ring_flags="-e NCCL_ALGO=${NCCL_ALGO:-Ring}"
  fi
  # Keep a port and its PCIe twin in separate subnets so each send uses the graph's device.
  if [[ -n "$graph_prefix" && -n "$RING_PREFIX" ]]; then
    ring_flags+=" -e NCCL_IB_SUBNET_PREFIX_LEN=${NCCL_IB_SUBNET_PREFIX_LEN:-$RING_PREFIX}"
  fi

  printf -- '-e NCCL_SOCKET_IFNAME=%s -e NCCL_IB_HCA=%s' "$device" "$hcas"
  [[ -z "$gid" ]] || printf -- ' -e NCCL_IB_GID_INDEX=%s' "$gid"
  [[ -z "$ring_flags" ]] || printf -- ' %s' "$ring_flags"
  printf -- ' -e NCCL_CROSS_NIC=%s -e NCCL_IB_SUBNET_AWARE_ROUTING=%s' \
    "${NCCL_CROSS_NIC:-1}" "${NCCL_IB_SUBNET_AWARE_ROUTING:-1}"
  printf -- ' -e NCCL_P2P_DISABLE=1 -e NCCL_SHM_DISABLE=1'
  printf -- ' -e NCCL_MIN_NCHANNELS=%s -e NCCL_MAX_NCHANNELS=%s' "$channels" "$channels"
  [[ -z "${NCCL_DEBUG:-}" ]] || printf -- ' -e NCCL_DEBUG=%s' "$NCCL_DEBUG"
  [[ -z "${NCCL_BUFFSIZE:-}" ]] || printf -- ' -e NCCL_BUFFSIZE=%s' "$NCCL_BUFFSIZE"
  [[ -z "${NCCL_LL128_BUFFSIZE:-}" ]] || printf -- ' -e NCCL_LL128_BUFFSIZE=%s' "$NCCL_LL128_BUFFSIZE"
  [[ -z "${NCCL_PROTO:-}" ]] || printf -- ' -e NCCL_PROTO=%s' "$NCCL_PROTO"
  printf '\n'
}

# NCCL environment flags for rank $1.
rank_nccl_env() {
  local rank="${1:?rank required}"

  nccl_env_n "${NODE_DEV[$rank]}" "${NODE_HCAS[$rank]}" "${NODE_GID[$rank]}" "${NODE_GRAPH[$rank]:-}"
}

# Engine TF_DS_2D_ORDER: 2D node served by each NCCL rank (auto: 0,1,3,2 ring; 0,1,2,3 switch).
node_order() {
  case "$ORDER" in
    auto)
      if [[ "$FABRIC" == "ring" ]]; then
        printf '0,1,3,2\n'
      else
        printf '0,1,2,3\n'
      fi
      ;;
    *)
      [[ "$ORDER" =~ ^[0-9](,[0-9]){3}$ ]] ||
        die "ORDER must be auto or four comma-separated node numbers, not $ORDER"
      printf '%s\n' "$ORDER"
      ;;
  esac
}
