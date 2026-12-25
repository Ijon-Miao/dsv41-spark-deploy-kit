#!/usr/bin/env bash
# dsv41-storage-inventory.sh — route-a 只读存储容量与 inode 去重库存巡检
#
# 安全性:
#   - 纯只读（【无需回滚】）: 不删除/移动/剪枝任何数据，不启停服务，不打印 API key 或 prompt 文本。
#   - 仅使用自身 mktemp 临时目录（退出时清理），不写生产目录。
#   - SSH 远端巡检仅运行本脚本的 --remote 只读分支；不可达仅记为 WARN 并标注 unreachable=1。
# 输出契约:
#   [PASS]/[WARN]/[FAIL]/[INFO] 行 + SUMMARY 行；
#   退出码: 0=PASS, 1=WARN, 2=FAIL。
# 用法:
#   dsv41-storage-inventory.sh                 # 线上运行（rank0 自动巡检本机+3 worker；rank3 仅本机）
#   dsv41-storage-inventory.sh --no-remote     # 仅本机
#   dsv41-storage-inventory.sh --fixture DIR   # 对 fixture 目录执行只读巡检
#   dsv41-storage-inventory.sh --self-test     # 自测（构造临时 fixture，验证退出码/去重/保护项/只读性）
# 环境覆盖（均为可选）:
#   STORAGE_WARN_PCT=70 STORAGE_FAIL_PCT=80
#   STORAGE_KVCACHE_DIR=/root/route-a-1214/kvcache STORAGE_KVCACHE_QUOTA_GIB=200
#   STORAGE_KVCACHE_WARN_FRACTION=70 STORAGE_KVCACHE_FAIL_FRACTION=85
#   STORAGE_FREE_WARN_GIB=225 STORAGE_FREE_FAIL_GIB=210
#   STORAGE_SCAN_PATHS="/models /root /var/lib/docker /var/log/journal <kvcache>"
#   STORAGE_WORKERS="rank1:192.0.2.2 rank2:203.0.113.1 rank3:198.18.0.1"
#   STORAGE_SSH_CMD=ssh STORAGE_SSH_KEY=~/.ssh/id_ed25519 STORAGE_SSH_USER=root
#   STORAGE_SSH_TIMEOUT=8 STORAGE_WORKER_TIMEOUT=600 STORAGE_TOP_N=20
#   STORAGE_SKIP_DOCKER=0 STORAGE_DOCKER_DIR=/var/lib/docker
#   STORAGE_DF_PCT=55   # fixture 模式模拟根盘使用率（0-100）
#
set -euo pipefail

readonly SCRIPT_NAME="dsv41-storage-inventory.sh"
readonly SCRIPT_VERSION="1.0.0"
readonly DEFAULT_WARN_PCT=70
readonly DEFAULT_FAIL_PCT=80
readonly DEFAULT_KVCACHE_QUOTA_GIB=200
readonly DEFAULT_KVCACHE_WARN_FRACTION=70
readonly DEFAULT_KVCACHE_FAIL_FRACTION=85
readonly DEFAULT_FREE_WARN_GIB=225
readonly DEFAULT_FREE_FAIL_GIB=210
readonly DEFAULT_TOP_N=20
readonly DEFAULT_SSH_TIMEOUT_SEC=8
readonly DEFAULT_WORKER_TIMEOUT_SEC=600
readonly DEFAULT_RANK0_HOSTNAME="spark1"
readonly DEFAULT_RANK0_WORKERS="rank1:192.0.2.2 rank2:203.0.113.1 rank3:198.18.0.1"
readonly READONLY_NOTE="【无需回滚】"

SELF_TEST=0
FIXTURE_MODE=0
REMOTE_MODE=0
NO_REMOTE=0
FIXTURE_DIR=""
FIXTURE_PREFIX=""
LABEL=""
TMP_DIR=""

SCAN_ROOTS=()
PRESENT_ROOTS=()
WORKERS=()
SSH_CMD_ARR=()

WARN_COUNT=0
FAIL_COUNT=0

ROOT_PATH="/"
ROOT_TOTAL_BYTES=0
ROOT_USED_BYTES=0
ROOT_AVAIL_BYTES=0
ROOT_USED_PCT=0
ROOT_DEV=""
ROOT_MOUNT=""
ROOT_DF_SOURCE="df"

KVCACHE_FILES=0
KVCACHE_BYTES=0

TOTAL_APPARENT=0
TOTAL_ENTRIES=0
TOTAL_UNIQUE=0
TOTAL_UNIQ_INODES=0
TOTAL_HL_ENTRIES=0
TOTAL_HL_EXTRA=0
TOTAL_SHARED_INODES=0
TOTAL_SHARED_BYTES=0

CLUSTER_NODES=0
CLUSTER_PASS=0
CLUSTER_WARN=0
CLUSTER_FAIL=0
CLUSTER_UNREACHABLE=0
CLUSTER_SEVERITY=0

usage() {
    cat <<'EOF'
dsv41-storage-inventory.sh — 只读存储容量与 inode 去重库存巡检（PASS/WARN/FAIL, 0/1/2）
用法:
  dsv41-storage-inventory.sh [--label NAME] [--no-remote]
  dsv41-storage-inventory.sh --fixture DIR [--label NAME]
  dsv41-storage-inventory.sh --self-test
  dsv41-storage-inventory.sh --help
说明:
  - 只读【无需回滚】；不删除/移动/剪枝任何数据，不打印 API key 或 prompt 文本。
  - 阈值: 根盘 >=70% WARN、>=80% FAIL；kvcache >=70% 配额 WARN、>=85% FAIL；
          根盘可用 <225GiB WARN、<210GiB FAIL（200GiB 配额 + 10% 余量护栏）。
  - 环境变量覆盖见脚本头部注释。
EOF
}

cleanup_tmp() {
    if [[ -n "$TMP_DIR" && -d "$TMP_DIR" ]]; then
        rm -rf -- "$TMP_DIR"
    fi
}

init_tmp() {
    TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-storage-inv.XXXXXX")"
    trap cleanup_tmp EXIT
}

parse_args() {
    while (( $# > 0 )); do
        case "$1" in
            --self-test)
                SELF_TEST=1
                shift
                ;;
            --fixture)
                [[ $# -ge 2 ]] || { echo "--fixture 需要目录参数" >&2; exit 2; }
                FIXTURE_MODE=1
                FIXTURE_DIR="${2%/}"
                shift 2
                ;;
            --fixture=*)
                FIXTURE_MODE=1
                FIXTURE_DIR="${1#*=}"
                FIXTURE_DIR="${FIXTURE_DIR%/}"
                shift
                ;;
            --remote)
                REMOTE_MODE=1
                shift
                ;;
            --label)
                [[ $# -ge 2 ]] || { echo "--label 需要名称参数" >&2; exit 2; }
                LABEL="$2"
                shift 2
                ;;
            --label=*)
                LABEL="${1#*=}"
                shift
                ;;
            --no-remote)
                NO_REMOTE=1
                shift
                ;;
            --help|-h)
                usage
                exit 0
                ;;
            *)
                echo "未知参数: $1" >&2
                usage >&2
                exit 2
                ;;
        esac
    done
}

validate_int() {
    local name="$1"
    local value="$2"
    local min="$3"
    local max="$4"
    if ! [[ "$value" =~ ^[0-9]+$ ]]; then
        echo "环境变量 $name 必须是非负整数: $value" >&2
        exit 2
    fi
    if (( value < min || value > max )); then
        echo "环境变量 $name 超出范围 [$min,$max]: $value" >&2
        exit 2
    fi
}

validate_safe_value() {
    local name="$1"
    local value="$2"
    if [[ "$value" == *"'"* || "$value" == *$'\n'* || "$value" == *" "* ]]; then
        echo "环境变量 $name 含不安全字符: $value" >&2
        exit 2
    fi
}

human_bytes() {
    local bytes="${1:-0}"
    awk -v b="$bytes" 'BEGIN {
        split("KiB MiB GiB TiB PiB", unit, " ");
        if (b < 1024) { printf "%d B", b; exit }
        v = b; i = 0;
        while (v >= 1024 && i < 5) { v /= 1024; i++ }
        printf "%.2f %s", v, unit[i];
    }'
}

record_pass() {
    printf '[PASS] %s\n' "$*"
}

record_warn() {
    WARN_COUNT=$((WARN_COUNT + 1))
    printf '[WARN] %s\n' "$*"
}

record_fail() {
    FAIL_COUNT=$((FAIL_COUNT + 1))
    printf '[FAIL] %s\n' "$*"
}

record_info() {
    printf '[INFO] %s\n' "$*"
}

prefix_path() {
    printf '%s%s' "$FIXTURE_PREFIX" "$1"
}

detect_label() {
    if [[ -n "$LABEL" ]]; then
        return
    fi
    if [[ "$FIXTURE_MODE" == "1" ]]; then
        LABEL="fixture"
        return
    fi
    local host_short
    host_short="$(hostname -s 2>/dev/null || hostname 2>/dev/null || echo unknown)"
    case "$host_short" in
        spark1) LABEL="rank0" ;;
        spark2) LABEL="rank1" ;;
        spark3) LABEL="rank2" ;;
        spark4) LABEL="rank3" ;;
        *) LABEL="$host_short" ;;
    esac
}

load_config() {
    WARN_PCT="${STORAGE_WARN_PCT:-$DEFAULT_WARN_PCT}"
    FAIL_PCT="${STORAGE_FAIL_PCT:-$DEFAULT_FAIL_PCT}"
    KVCACHE_QUOTA_GIB="${STORAGE_KVCACHE_QUOTA_GIB:-$DEFAULT_KVCACHE_QUOTA_GIB}"
    KVCACHE_WARN_FRACTION="${STORAGE_KVCACHE_WARN_FRACTION:-$DEFAULT_KVCACHE_WARN_FRACTION}"
    KVCACHE_FAIL_FRACTION="${STORAGE_KVCACHE_FAIL_FRACTION:-$DEFAULT_KVCACHE_FAIL_FRACTION}"
    FREE_WARN_GIB="${STORAGE_FREE_WARN_GIB:-$DEFAULT_FREE_WARN_GIB}"
    FREE_FAIL_GIB="${STORAGE_FREE_FAIL_GIB:-$DEFAULT_FREE_FAIL_GIB}"
    TOP_N="${STORAGE_TOP_N:-$DEFAULT_TOP_N}"
    SSH_KEY="${STORAGE_SSH_KEY:-$HOME/.ssh/id_ed25519}"
    SSH_USER="${STORAGE_SSH_USER:-root}"
    SSH_TIMEOUT="${STORAGE_SSH_TIMEOUT:-$DEFAULT_SSH_TIMEOUT_SEC}"
    WORKER_TIMEOUT="${STORAGE_WORKER_TIMEOUT:-$DEFAULT_WORKER_TIMEOUT_SEC}"
    DOCKER_DIR="${STORAGE_DOCKER_DIR:-/var/lib/docker}"

    validate_int "STORAGE_WARN_PCT" "$WARN_PCT" 1 100
    validate_int "STORAGE_FAIL_PCT" "$FAIL_PCT" 1 100
    if (( WARN_PCT > FAIL_PCT )); then
        echo "STORAGE_WARN_PCT($WARN_PCT) 不能大于 STORAGE_FAIL_PCT($FAIL_PCT)" >&2
        exit 2
    fi
    validate_int "STORAGE_KVCACHE_QUOTA_GIB" "$KVCACHE_QUOTA_GIB" 1 100000
    validate_int "STORAGE_KVCACHE_WARN_FRACTION" "$KVCACHE_WARN_FRACTION" 1 100
    validate_int "STORAGE_KVCACHE_FAIL_FRACTION" "$KVCACHE_FAIL_FRACTION" 1 100
    if (( KVCACHE_WARN_FRACTION > KVCACHE_FAIL_FRACTION )); then
        echo "STORAGE_KVCACHE_WARN_FRACTION($KVCACHE_WARN_FRACTION) 不能大于 STORAGE_KVCACHE_FAIL_FRACTION($KVCACHE_FAIL_FRACTION)" >&2
        exit 2
    fi
    validate_int "STORAGE_FREE_WARN_GIB" "$FREE_WARN_GIB" 1 1000000
    validate_int "STORAGE_FREE_FAIL_GIB" "$FREE_FAIL_GIB" 1 1000000
    validate_int "STORAGE_TOP_N" "$TOP_N" 1 1000
    validate_int "STORAGE_SSH_TIMEOUT" "$SSH_TIMEOUT" 1 300
    validate_int "STORAGE_WORKER_TIMEOUT" "$WORKER_TIMEOUT" 1 86400

    if [[ "$FIXTURE_MODE" == "1" ]]; then
        FIXTURE_PREFIX="$FIXTURE_DIR"
        ROOT_PATH="$FIXTURE_DIR"
        SKIP_DOCKER="${STORAGE_SKIP_DOCKER:-1}"
    else
        SKIP_DOCKER="${STORAGE_SKIP_DOCKER:-0}"
    fi
    if [[ "$SKIP_DOCKER" != "0" && "$SKIP_DOCKER" != "1" ]]; then
        echo "STORAGE_SKIP_DOCKER 必须为 0 或 1: $SKIP_DOCKER" >&2
        exit 2
    fi

    if [[ -n "${STORAGE_KVCACHE_DIR:-}" ]]; then
        KVCACHE_DIR="$STORAGE_KVCACHE_DIR"
    elif [[ "$FIXTURE_MODE" == "1" ]]; then
        KVCACHE_DIR="${FIXTURE_DIR}/root/route-a-1214/kvcache"
    else
        KVCACHE_DIR="/root/route-a-1214/kvcache"
    fi
    validate_safe_value "STORAGE_KVCACHE_DIR" "$KVCACHE_DIR"

    local default_paths
    if [[ "$FIXTURE_MODE" == "1" ]]; then
        default_paths="${FIXTURE_DIR}/models ${FIXTURE_DIR}/root ${FIXTURE_DIR}/var/lib/docker ${FIXTURE_DIR}/var/log/journal ${KVCACHE_DIR}"
    else
        default_paths="/models /root /var/lib/docker /var/log/journal ${KVCACHE_DIR}"
    fi
    local raw_paths="${STORAGE_SCAN_PATHS:-$default_paths}"
    SCAN_ROOTS=()
    local candidate
    for candidate in $raw_paths; do
        [[ -n "$candidate" ]] || continue
        local duplicate=0
        local existing
        for existing in "${SCAN_ROOTS[@]:-}"; do
            if [[ "$existing" == "$candidate" ]]; then
                duplicate=1
                break
            fi
        done
        if (( duplicate == 0 )); then
            SCAN_ROOTS+=("$candidate")
        fi
    done

    detect_label

    WORKERS=()
    if [[ "$REMOTE_MODE" == "1" || "$NO_REMOTE" == "1" ]]; then
        :
    elif [[ -n "${STORAGE_WORKERS:-}" ]]; then
        local spec
        for spec in $STORAGE_WORKERS; do
            WORKERS+=("$spec")
        done
    elif [[ "$FIXTURE_MODE" != "1" ]]; then
        local host_short
        host_short="$(hostname -s 2>/dev/null || hostname 2>/dev/null || echo unknown)"
        if [[ "$host_short" == "$DEFAULT_RANK0_HOSTNAME" || "${STORAGE_ENABLE_WORKERS:-0}" == "1" ]]; then
            local spec
            for spec in $DEFAULT_RANK0_WORKERS; do
                WORKERS+=("$spec")
            done
        fi
    fi

    read -r -a SSH_CMD_ARR <<< "${STORAGE_SSH_CMD:-ssh}"
}

collect_root_usage() {
    if [[ "$FIXTURE_MODE" == "1" ]]; then
        local pct="${STORAGE_DF_PCT:-10}"
        validate_int "STORAGE_DF_PCT" "$pct" 0 100
        local total=$((1024 * 1024 * 1024 * 1024))
        local used=$(( total * pct / 100 ))
        ROOT_TOTAL_BYTES="$total"
        ROOT_USED_BYTES="$used"
        ROOT_AVAIL_BYTES=$(( total - used ))
        ROOT_USED_PCT="$pct"
        ROOT_DEV="fixture"
        ROOT_MOUNT="$FIXTURE_DIR"
        ROOT_DF_SOURCE="fixture:STORAGE_DF_PCT=${pct}"
        return
    fi
    local line=""
    if ! line="$(df -P -B1 -- "$ROOT_PATH" 2>/dev/null | awk 'NR==2 { gsub(/%/, "", $5); print $2, $3, $4, $5, $1, $6 }')"; then
        line=""
    fi
    if [[ -z "$line" ]]; then
        record_fail "ROOT path=$ROOT_PATH df_failed=1"
        ROOT_DF_SOURCE="df_failed"
        return
    fi
    read -r ROOT_TOTAL_BYTES ROOT_USED_BYTES ROOT_AVAIL_BYTES ROOT_USED_PCT ROOT_DEV ROOT_MOUNT <<< "$line"
    ROOT_DF_SOURCE="df"
}

evaluate_root_usage() {
    local detail="device=$ROOT_DEV mount=$ROOT_MOUNT used_pct=${ROOT_USED_PCT}% total=$(human_bytes "$ROOT_TOTAL_BYTES") used=$(human_bytes "$ROOT_USED_BYTES") avail=$(human_bytes "$ROOT_AVAIL_BYTES") warn=${WARN_PCT}% fail=${FAIL_PCT}%"
    if (( ROOT_USED_PCT >= FAIL_PCT )); then
        record_fail "ROOT path=$ROOT_PATH $detail"
    elif (( ROOT_USED_PCT >= WARN_PCT )); then
        record_warn "ROOT path=$ROOT_PATH $detail"
    else
        record_pass "ROOT path=$ROOT_PATH $detail"
    fi

    local free_warn_bytes=$(( FREE_WARN_GIB * 1024 * 1024 * 1024 ))
    local free_fail_bytes=$(( FREE_FAIL_GIB * 1024 * 1024 * 1024 ))
    local guard_detail="avail_bytes=$ROOT_AVAIL_BYTES avail=$(human_bytes "$ROOT_AVAIL_BYTES") min_warn=${FREE_WARN_GIB}GiB min_fail=${FREE_FAIL_GIB}GiB kvcache_quota=${KVCACHE_QUOTA_GIB}GiB"
    if (( ROOT_AVAIL_BYTES < free_fail_bytes )); then
        record_fail "GUARD free_space path=$ROOT_PATH $guard_detail"
    elif (( ROOT_AVAIL_BYTES < free_warn_bytes )); then
        record_warn "GUARD free_space path=$ROOT_PATH $guard_detail"
    else
        record_pass "GUARD free_space path=$ROOT_PATH $guard_detail"
    fi
}

scan_inventory() {
    local raw="$TMP_DIR/raw.tsv"
    : > "$raw"
    : > "$TMP_DIR/uniq_files.tsv"
    : > "$TMP_DIR/dirs.tsv"
    PRESENT_ROOTS=()

    local root
    for root in "${SCAN_ROOTS[@]}"; do
        if [[ ! -d "$root" ]]; then
            record_warn "PATH path=$root missing=1"
            continue
        fi
        PRESENT_ROOTS+=("$root")
        local -a find_args=("$root")
        if [[ "$root" != *"/var/lib/docker"* ]]; then
            find_args+=(-xdev)
        fi
        local -a prune_roots=()
        local other
        for other in "${SCAN_ROOTS[@]}"; do
            if [[ "$other" != "$root" && "$other" == "$root/"* ]]; then
                prune_roots+=("$other")
            fi
        done
        local prune_path
        for prune_path in "${prune_roots[@]:-}"; do
            [[ -n "$prune_path" ]] || continue
            find_args+=(-path "$prune_path" -prune -o)
        done
        find_args+=(-type f -printf "%i\t%n\t%s\t${root}\t%p\n")
        find "${find_args[@]}" 2>/dev/null >> "$raw" || true
    done

    local roots_csv=""
    local existing
    for existing in "${PRESENT_ROOTS[@]:-}"; do
        [[ -n "$existing" ]] || continue
        if [[ -z "$roots_csv" ]]; then
            roots_csv="$existing"
        else
            roots_csv="${roots_csv},${existing}"
        fi
    done

    awk -F'\t' -v outdir="$TMP_DIR" -v roots_str="$roots_csv" '
        BEGIN {
            n = split(roots_str, R, ",");
            for (i = 1; i <= n; i++) {
                if (R[i] == "") continue;
                entries[R[i]] = 0; uniq[R[i]] = 0; apparent[R[i]] = 0; uniq_bytes[R[i]] = 0;
                hl_entries[R[i]] = 0; hl_extra[R[i]] = 0; shared_inodes[R[i]] = 0; shared_bytes[R[i]] = 0;
            }
        }
        {
            ino = $1; links = $2 + 0; sz = $3 + 0; root = $4; path = $5;
            entries[root]++; entries_all++; apparent[root] += sz; apparent_all += sz;
            if (ino in seen) {
                hl_entries[root]++; hl_extra[root] += sz; hl_entries_all++; hl_extra_all += sz;
            } else {
                seen[ino] = 1;
                uniq[root]++; uniq_all++; uniq_bytes[root] += sz; uniq_bytes_all += sz;
                if (links > 1) {
                    shared_inodes[root]++; shared_inodes_all++; shared_bytes[root] += sz; shared_bytes_all += sz;
                }
                printf "%.0f\t%d\t%s\n", sz, links, path > (outdir "/uniq_files.tsv");
                top = root;
                prefix = root "/";
                if (index(path, prefix) == 1) {
                    rest = substr(path, length(prefix) + 1);
                    slash = index(rest, "/");
                    if (slash > 0) top = root "/" substr(rest, 1, slash - 1);
                }
                dir_bytes[top] += sz;
            }
        }
        END {
            printf "%.0f\t%d\t%.0f\t%d\t%d\t%.0f\t%d\t%.0f\n", apparent_all, entries_all, uniq_bytes_all, uniq_all, hl_entries_all, hl_extra_all, shared_inodes_all, shared_bytes_all > (outdir "/stats_total.tsv");
            for (i = 1; i <= n; i++) {
                r = R[i];
                if (r == "") continue;
                printf "%s\t%d\t%d\t%.0f\t%.0f\t%d\t%.0f\t%d\t%.0f\n", r, entries[r], uniq[r], apparent[r], uniq_bytes[r], hl_entries[r], hl_extra[r], shared_inodes[r], shared_bytes[r] > (outdir "/stats_roots.tsv");
            }
            for (d in dir_bytes) {
                printf "%s\t%.0f\n", d, dir_bytes[d] > (outdir "/dirs.tsv");
            }
        }
    ' "$raw"

    if [[ -s "$TMP_DIR/stats_total.tsv" ]]; then
        read -r TOTAL_APPARENT TOTAL_ENTRIES TOTAL_UNIQUE TOTAL_UNIQ_INODES TOTAL_HL_ENTRIES TOTAL_HL_EXTRA TOTAL_SHARED_INODES TOTAL_SHARED_BYTES < "$TMP_DIR/stats_total.tsv"
    else
        TOTAL_APPARENT=0
        TOTAL_ENTRIES=0
        TOTAL_UNIQUE=0
        TOTAL_UNIQ_INODES=0
        TOTAL_HL_ENTRIES=0
        TOTAL_HL_EXTRA=0
        TOTAL_SHARED_INODES=0
        TOTAL_SHARED_BYTES=0
    fi

    record_info "DEDUP method=inode-first-seen roots=${#PRESENT_ROOTS[@]} entries=${TOTAL_ENTRIES} unique_inodes=${TOTAL_UNIQ_INODES} apparent_bytes=${TOTAL_APPARENT} apparent=$(human_bytes "$TOTAL_APPARENT") unique_bytes=${TOTAL_UNIQUE} unique=$(human_bytes "$TOTAL_UNIQUE") hardlink_entries=${TOTAL_HL_ENTRIES} hardlink_extra_bytes=${TOTAL_HL_EXTRA} hardlink_extra=$(human_bytes "$TOTAL_HL_EXTRA") shared_inodes=${TOTAL_SHARED_INODES} shared_bytes=${TOTAL_SHARED_BYTES} shared=$(human_bytes "$TOTAL_SHARED_BYTES")"
    record_info "DEDUP note=shared_inode_bytes_attributed_to_first_path_seen; TOPFILES links>1 and PROTECT lines identify shared assets; no_data_deleted_or_moved"

    if [[ -s "$TMP_DIR/stats_roots.tsv" ]]; then
        local rpath rentries runiq rapp ractual rhle rhlx rsino rsbytes
        while IFS=$'\t' read -r rpath rentries runiq rapp ractual rhle rhlx rsino rsbytes; do
            [[ -n "$rpath" ]] || continue
            record_info "PATH path=$rpath entries=$rentries unique_inodes=$runiq apparent_bytes=$rapp apparent=$(human_bytes "$rapp") dedup_bytes=$ractual dedup=$(human_bytes "$ractual") hardlink_entries=$rhle hardlink_extra_bytes=$rhlx hardlink_extra=$(human_bytes "$rhlx") shared_inodes=$rsino shared_bytes=$rsbytes"
        done < "$TMP_DIR/stats_roots.tsv"
    fi

    local fsize flinks fpath
    while IFS=$'\t' read -r fsize flinks fpath; do
        [[ -n "$fpath" ]] || continue
        record_info "TOPFILE size=$(human_bytes "$fsize") bytes=$fsize links=$flinks path=$fpath"
    done < <(sort -t $'\t' -k1,1nr "$TMP_DIR/uniq_files.tsv" | head -n "$TOP_N")

    local dpath dbytes
    while IFS=$'\t' read -r dpath dbytes; do
        [[ -n "$dpath" ]] || continue
        record_info "TOPDIR size=$(human_bytes "$dbytes") bytes=$dbytes path=$dpath"
    done < <(sort -t $'\t' -k2,2nr "$TMP_DIR/dirs.tsv" | head -n "$TOP_N")
}

collect_kvcache_usage() {
    KVCACHE_FILES=0
    KVCACHE_BYTES=0
    if [[ ! -d "$KVCACHE_DIR" ]]; then
        record_fail "KVCACHE path=$KVCACHE_DIR exists=0"
        return
    fi
    local line=""
    if ! line="$(find "$KVCACHE_DIR" -xdev -type f -printf '%s\n' 2>/dev/null | awk '{ n++; s += $1 } END { printf "%d %.0f", n + 0, s + 0 }')"; then
        line=""
    fi
    if [[ -n "$line" ]]; then
        read -r KVCACHE_FILES KVCACHE_BYTES <<< "$line"
    fi
    local quota_bytes=$(( KVCACHE_QUOTA_GIB * 1024 * 1024 * 1024 ))
    local warn_bytes=$(( quota_bytes * KVCACHE_WARN_FRACTION / 100 ))
    local fail_bytes=$(( quota_bytes * KVCACHE_FAIL_FRACTION / 100 ))
    local usage_pct
    usage_pct="$(awk -v b="$KVCACHE_BYTES" -v q="$quota_bytes" 'BEGIN { if (q > 0) printf "%.1f", b * 100 / q; else printf "0.0" }')"
    local detail="path=$KVCACHE_DIR files=$KVCACHE_FILES bytes=$KVCACHE_BYTES size=$(human_bytes "$KVCACHE_BYTES") quota=${KVCACHE_QUOTA_GIB}GiB warn=${KVCACHE_WARN_FRACTION}%($(human_bytes "$warn_bytes")) fail=${KVCACHE_FAIL_FRACTION}%($(human_bytes "$fail_bytes")) used_pct=${usage_pct}%"
    if (( KVCACHE_BYTES >= fail_bytes )); then
        record_fail "KVCACHE $detail"
    elif (( KVCACHE_BYTES >= warn_bytes )); then
        record_warn "KVCACHE $detail"
    else
        record_pass "KVCACHE $detail"
    fi
    local rank_dir rline
    for rank_dir in "$KVCACHE_DIR"/rank*; do
        [[ -d "$rank_dir" ]] || continue
        rline="$(find "$rank_dir" -xdev -type f -printf '%s\n' 2>/dev/null | awk '{ n++; s += $1 } END { printf "%d %.0f", n + 0, s + 0 }')" || rline="0 0"
        local rn rs
        read -r rn rs <<< "$rline"
        record_info "KVCACHE_RANK dir=$rank_dir files=$rn bytes=$rs size=$(human_bytes "$rs")"
    done
}

check_required_path() {
    local label="$1"
    local path="$2"
    if [[ -e "$path" ]]; then
        local ino links size
        ino="$(stat -c '%i' -- "$path" 2>/dev/null || echo unknown)"
        links="$(stat -c '%h' -- "$path" 2>/dev/null || echo 0)"
        size="$(stat -c '%s' -- "$path" 2>/dev/null || echo 0)"
        record_pass "PROTECT $label path=$path exists=1 inode=$ino links=$links size=$size"
    else
        record_fail "PROTECT $label path=$path exists=0 MISSING"
    fi
}

check_engram_protection() {
    local route_base
    route_base="$(prefix_path /root/route-a-1214)"
    local -a dirs=("${route_base}/engram" "$(prefix_path /root/.cache/dsv41-tensorfold/engram-1214nvfp)")
    local found=0
    local dir
    for dir in "${dirs[@]}"; do
        [[ -d "$dir" ]] || continue
        found=1
        local count=0
        local ino links size fpath
        while IFS=$'\t' read -r ino links size fpath; do
            [[ -n "$fpath" ]] || continue
            count=$((count + 1))
            local shared="no"
            if (( links > 1 )); then
                shared="yes"
            fi
            record_pass "PROTECT ENGRAM path=$fpath dir=$dir inode=$ino links=$links size=$size size_human=$(human_bytes "$size") hardlink_shared=$shared"
        done < <(find "$dir" -maxdepth 1 -type f -name 'model-*.safetensors' -printf '%i\t%n\t%s\t%p\n' 2>/dev/null | sort)
        if (( count == 0 )); then
            record_warn "PROTECT ENGRAM dir=$dir model_files=0"
        fi
    done
    if (( found == 0 )); then
        record_fail "PROTECT ENGRAM dirs=${dirs[*]} exists=0 MISSING"
    fi
}

check_rollback_protection() {
    local route_base
    route_base="$(prefix_path /root/route-a-1214)"
    local legacy_base
    legacy_base="$(prefix_path /root/dsv41-1214)"
    local -a assets=(
        "${route_base}/rollback.sh"
        "${route_base}/start.sh"
        "${route_base}/stop.sh"
        "${route_base}/scripts"
        "${route_base}/systemd"
        "${route_base}/engine"
        "${legacy_base}"
    )
    local found=0
    local asset
    for asset in "${assets[@]}"; do
        if [[ -e "$asset" ]]; then
            found=$((found + 1))
            record_pass "PROTECT ROLLBACK path=$asset exists=1"
        else
            record_info "PROTECT ROLLBACK path=$asset exists=0 skipped=1"
        fi
    done
    if (( found == 0 )); then
        record_warn "PROTECT ROLLBACK assets_found=0"
    fi
}

run_protection_checks() {
    local models_base
    models_base="$(prefix_path /models)"
    local route_base
    route_base="$(prefix_path /root/route-a-1214)"

    check_required_path "1214unc1" "${models_base}/hf/tensorfold-dsv41/1214unc1"
    check_required_path "hub_nvfp4_blobs" "${models_base}/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs"
    check_required_path "kvcache" "$KVCACHE_DIR"
    check_required_path "state" "${route_base}/state"
    check_required_path "logs" "${route_base}/logs"
    check_engram_protection
    check_rollback_protection

    if [[ -e "${models_base}/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs" ]]; then
        record_pass "PROTECT hub_uncensored_blobs path=${models_base}/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs exists=1"
    else
        record_info "PROTECT hub_uncensored_blobs path=${models_base}/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs exists=0 skipped=1"
    fi
}

print_asset_candidates() {
    local models_base
    models_base="$(prefix_path /models)"
    local -a candidates=(
        "T1:$(prefix_path /root/cleanup-2026-12-12)"
        "T1:${models_base}/LTX-2.5-uncensored-v1.1-FP8"
        "T1:$(prefix_path /root/ltx25-comfy)"
        "T1:$(prefix_path /root/upgrade-1214)"
        "T1:$(prefix_path /root/.cache/pip)"
        "T2:${models_base}/hf/tensorfold-dsv41/1214nvfp/rank-cache"
        "T2_metadata:${models_base}/hf/tensorfold-dsv41/1214nvfp/model"
        "T3:${models_base}/DeepSeek-V4.1-Flash-1214-src"
    )
    local entry category path
    for entry in "${candidates[@]}"; do
        category="${entry%%:*}"
        path="${entry#*:}"
        if [[ -e "$path" ]]; then
            record_info "ASSET candidate=$category path=$path exists=1 note=no_move_no_delete"
        else
            record_info "ASSET candidate=$category path=$path exists=0 note=no_move_no_delete"
        fi
    done
}

collect_docker_info() {
    if [[ "$SKIP_DOCKER" == "1" ]]; then
        record_info "DOCKER skipped=1 reason=fixture_or_STORAGE_SKIP_DOCKER note=no_prune_executed"
        return
    fi
    if ! command -v docker >/dev/null 2>&1; then
        record_warn "DOCKER command_missing=1"
        return
    fi
    local df_out=""
    if ! df_out="$(docker system df 2>/dev/null)"; then
        df_out=""
    fi
    if [[ -z "$df_out" ]]; then
        record_warn "DOCKER system_df_failed=1"
        return
    fi
    local line
    while IFS= read -r line; do
        [[ -n "$line" ]] || continue
        record_info "DOCKER_SYSTEM_DF $line"
    done <<< "$df_out"

    local parsed
    parsed="$(printf '%s\n' "$df_out" | awk '
        function tobytes(v,    num, unit) {
            if (v == "") return 0;
            num = v; gsub(/[^0-9.]/, "", num);
            unit = v; gsub(/[0-9.]/, "", unit);
            if (unit == "B") return num;
            if (unit == "kB" || unit == "KB") return num * 1000;
            if (unit == "MB") return num * 1000000;
            if (unit == "GB") return num * 1000000000;
            if (unit == "TB") return num * 1000000000000;
            return num;
        }
        {
            if ($1 == "Images") { total += tobytes($4); reclaim += tobytes($5); }
            else if ($1 == "Containers") { total += tobytes($4); reclaim += tobytes($5); }
            else if ($1 == "Build" && $2 == "Cache") { total += tobytes($5); reclaim += tobytes($6); }
        }
        END { printf "%.0f %.0f", total, reclaim }
    ')"
    local reported_total=0 reported_reclaim=0
    read -r reported_total reported_reclaim <<< "$parsed"

    local du_bytes=0
    if [[ -d "$DOCKER_DIR" ]]; then
        local du_line=""
        if du_line="$(du -s -B1 -- "$DOCKER_DIR" 2>/dev/null | awk '{print $1}')"; then
            du_bytes="${du_line:-0}"
        fi
    fi
    local delta=$(( reported_total - du_bytes ))
    record_info "DOCKER_DIFF reported_total_bytes=${reported_total} reported_reclaimable_bytes=${reported_reclaim} du_bytes=${du_bytes} du=$(human_bytes "$du_bytes") delta_bytes=${delta} note=logical_vs_physical_gap_not_counted_as_reclaimable"
    local sub_size sub_path
    while read -r sub_size sub_path; do
        [[ -n "$sub_path" ]] || continue
        record_info "DOCKER_DU_ENTRY bytes=$sub_size size=$(human_bytes "$sub_size") path=$sub_path"
    done < <(du -s -B1 -- "$DOCKER_DIR"/* 2>/dev/null | sort -rn | head -n 10)
}

collect_journal_info() {
    if command -v journalctl >/dev/null 2>&1; then
        local out=""
        if out="$(journalctl --disk-usage 2>/dev/null)"; then
            if [[ -n "$out" ]]; then
                record_info "JOURNAL journalctl_disk_usage=$out"
            fi
        fi
    fi
}

status_from_counts() {
    if (( FAIL_COUNT > 0 )); then
        printf 'FAIL'
    elif (( WARN_COUNT > 0 )); then
        printf 'WARN'
    else
        printf 'PASS'
    fi
}

rc_from_status() {
    local status="$1"
    case "$status" in
        PASS) printf '0' ;;
        WARN) printf '1' ;;
        *) printf '2' ;;
    esac
}

run_inventory() {
    WARN_COUNT=0
    FAIL_COUNT=0
    local host_name
    host_name="$(hostname 2>/dev/null || echo unknown)"

    printf '# %s v%s mode=%s fixture=%s label=%s host=%s readonly=1 %s\n' \
        "$SCRIPT_NAME" "$SCRIPT_VERSION" \
        "$([[ "$FIXTURE_MODE" == "1" ]] && echo fixture || echo live)" \
        "${FIXTURE_DIR:-none}" "$LABEL" "$host_name" "$READONLY_NOTE"

    collect_root_usage
    evaluate_root_usage
    scan_inventory
    collect_kvcache_usage
    run_protection_checks
    print_asset_candidates
    collect_docker_info
    collect_journal_info

    local status
    status="$(status_from_counts)"
    local rc
    rc="$(rc_from_status "$status")"
    printf 'SUMMARY host=%s label=%s mode=%s status=%s exit=%s root_used_pct=%s root_avail_bytes=%s kvcache_files=%s kvcache_bytes=%s unique_bytes=%s hardlink_extra_bytes=%s shared_inodes=%s entries=%s warnings=%d fails=%d readonly=1\n' \
        "$host_name" "$LABEL" \
        "$([[ "$FIXTURE_MODE" == "1" ]] && echo fixture || echo live)" \
        "$status" "$rc" "$ROOT_USED_PCT" "$ROOT_AVAIL_BYTES" "$KVCACHE_FILES" "$KVCACHE_BYTES" \
        "$TOTAL_UNIQUE" "$TOTAL_HL_EXTRA" "$TOTAL_SHARED_INODES" "$TOTAL_ENTRIES" "$WARN_COUNT" "$FAIL_COUNT"
    return "$rc"
}

severity_from_rc() {
    local rc="$1"
    case "$rc" in
        0) printf '0' ;;
        1) printf '1' ;;
        *) printf '2' ;;
    esac
}

run_remote_node() {
    local spec="$1"
    local label="${spec%%:*}"
    local host="${spec#*:}"
    if [[ -z "$label" || -z "$host" || "$label" == "$host" ]] || ! [[ "$label" =~ ^[A-Za-z0-9._-]+$ ]] || ! [[ "$host" =~ ^[A-Za-z0-9.:_-]+$ ]]; then
        record_warn "WORKER spec=$spec invalid=1"
        CLUSTER_NODES=$((CLUSTER_NODES + 1))
        CLUSTER_WARN=$((CLUSTER_WARN + 1))
        if (( CLUSTER_SEVERITY < 1 )); then CLUSTER_SEVERITY=1; fi
        return
    fi
    if [[ ! -r "$SELF" ]]; then
        record_warn "NODE label=$label host=$host reachable=0 unreachable=1 reason=self_not_readable"
        CLUSTER_NODES=$((CLUSTER_NODES + 1))
        CLUSTER_WARN=$((CLUSTER_WARN + 1))
        if (( CLUSTER_SEVERITY < 1 )); then CLUSTER_SEVERITY=1; fi
        return
    fi

    local out="$TMP_DIR/remote-${label}.log"
    local -a ssh_opts=(
        -o BatchMode=yes
        -o ConnectTimeout="$SSH_TIMEOUT"
        -o StrictHostKeyChecking=no
        -o UserKnownHostsFile=/dev/null
        -o LogLevel=ERROR
    )
    if [[ -n "$SSH_KEY" && -f "$SSH_KEY" ]]; then
        ssh_opts+=(-i "$SSH_KEY")
    fi
    local remote_env="STORAGE_WORKERS='' STORAGE_WARN_PCT='${WARN_PCT}' STORAGE_FAIL_PCT='${FAIL_PCT}' STORAGE_KVCACHE_QUOTA_GIB='${KVCACHE_QUOTA_GIB}' STORAGE_KVCACHE_WARN_FRACTION='${KVCACHE_WARN_FRACTION}' STORAGE_KVCACHE_FAIL_FRACTION='${KVCACHE_FAIL_FRACTION}' STORAGE_FREE_WARN_GIB='${FREE_WARN_GIB}' STORAGE_FREE_FAIL_GIB='${FREE_FAIL_GIB}' STORAGE_TOP_N='${TOP_N}' STORAGE_SKIP_DOCKER='${SKIP_DOCKER}' STORAGE_KVCACHE_DIR='${KVCACHE_DIR}'"
    local remote_cmd="${remote_env} bash -s -- --remote --label '${label}'"
    local -a cmd=("${SSH_CMD_ARR[@]}" "${ssh_opts[@]}" "${SSH_USER}@${host}" "$remote_cmd")

    local rc=0
    if command -v timeout >/dev/null 2>&1; then
        timeout "$WORKER_TIMEOUT" "${cmd[@]}" < "$SELF" > "$out" 2>&1 || rc=$?
    else
        "${cmd[@]}" < "$SELF" > "$out" 2>&1 || rc=$?
    fi

    CLUSTER_NODES=$((CLUSTER_NODES + 1))
    if (( rc < 0 || rc > 2 )) || [[ ! -s "$out" ]] || ! grep -q '^SUMMARY ' "$out"; then
        local reason="exit_${rc}"
        if [[ -s "$out" ]]; then
            local first_line
            first_line="$(head -n 1 "$out" | tr -d '\r' | cut -c 1-160)"
            reason="${reason} msg=${first_line}"
        fi
        record_warn "NODE label=$label host=$host reachable=0 unreachable=1 status=WARN reason=$reason"
        CLUSTER_WARN=$((CLUSTER_WARN + 1))
        CLUSTER_UNREACHABLE=$((CLUSTER_UNREACHABLE + 1))
        if (( CLUSTER_SEVERITY < 1 )); then CLUSTER_SEVERITY=1; fi
        return
    fi

    printf '===== NODE %s (%s) =====\n' "$label" "$host"
    cat "$out"
    local remote_status
    remote_status="$(printf '%s\n' "$out" | awk '/^SUMMARY / { for (i = 1; i <= NF; i++) if ($i ~ /^status=/) { sub(/^status=/, "", $i); print $i } }' | tail -n 1)"
    local node_status
    case "$rc" in
        0) node_status="PASS"; CLUSTER_PASS=$((CLUSTER_PASS + 1)) ;;
        1) node_status="WARN"; CLUSTER_WARN=$((CLUSTER_WARN + 1)) ;;
        *) node_status="FAIL"; CLUSTER_FAIL=$((CLUSTER_FAIL + 1)) ;;
    esac
    local sev
    sev="$(severity_from_rc "$rc")"
    if (( sev > CLUSTER_SEVERITY )); then CLUSTER_SEVERITY="$sev"; fi
    record_info "NODE_END label=$label host=$host exit=$rc status=$node_status summary_status=${remote_status:-unknown} reachable=1"
}

SELFTEST_FIXTURE=""
SELFTEST_TMP=""

cleanup_selftest() {
    if [[ -n "$SELFTEST_FIXTURE" && -d "$SELFTEST_FIXTURE" ]]; then
        rm -rf -- "$SELFTEST_FIXTURE"
    fi
    if [[ -n "$SELFTEST_TMP" && -d "$SELFTEST_TMP" ]]; then
        rm -rf -- "$SELFTEST_TMP"
    fi
}

run_self_test() {
    local self_path="$SELF"
    if [[ ! -r "$self_path" ]]; then
        echo "[FAIL] SELF-TEST self script not readable: $self_path"
        exit 2
    fi
    SELFTEST_FIXTURE="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-storage-fixture.XXXXXX")"
    SELFTEST_TMP="$(mktemp -d "${TMPDIR:-/tmp}/dsv41-storage-selftest.XXXXXX")"
    local fx="$SELFTEST_FIXTURE"
    local test_tmp="$SELFTEST_TMP"
    local passed=0
    local failed=0
    trap cleanup_selftest EXIT

    mkfile() {
        local path="$1"
        local kib="$2"
        mkdir -p "$(dirname "$path")"
        dd if=/dev/zero of="$path" bs=1024 count="$kib" 2>/dev/null
    }

    mkfile "$fx/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/model-00048-of-00048.safetensors" 4096
    mkfile "$fx/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-Uncensored-NVFP4/blobs/zz.safetensors" 1024
    mkfile "$fx/models/hf/tensorfold-dsv41/1214unc1/rank-cache/rank0of4.bin" 3072
    mkfile "$fx/models/hf/tensorfold-dsv41/1214nvfp/rank-cache/rank0of4.bin" 2048
    mkfile "$fx/models/LTX-2.5-uncensored-v1.1-FP8/dummy.bin" 256
    mkdir -p "$fx/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1"
    mkdir -p "$fx/root/route-a-1214/engram"
    mkfile "$fx/root/cleanup-2026-12-12/root/pkg/dummy.tar" 512
    mkfile "$fx/root/route-a-1214/kvcache/rank0/snap1.tfsnap" 1024
    mkfile "$fx/root/route-a-1214/kvcache/rank0/snap2.tfsnap" 256
    mkfile "$fx/root/route-a-1214/state/start.lock" 1
    mkfile "$fx/root/route-a-1214/logs/start.log" 1
    mkfile "$fx/root/route-a-1214/rollback.sh" 1
    mkfile "$fx/root/route-a-1214/start.sh" 1
    mkfile "$fx/root/route-a-1214/stop.sh" 1
    mkfile "$fx/root/route-a-1214/scripts/verify-route-a.sh" 1
    mkfile "$fx/root/route-a-1214/systemd/dsv41-route-a.service" 1
    mkfile "$fx/root/route-a-1214/engine/bin/tensorfold-native" 64
    mkfile "$fx/root/dsv41-1214/original/README" 1
    mkfile "$fx/var/lib/docker/rootfs/overlayfs/abc/fs/layer.bin" 2048
    mkfile "$fx/var/lib/docker/buildkit/cache.bin" 512
    mkfile "$fx/var/log/journal/machine/system.journal" 1024

    ln "$fx/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/model-00048-of-00048.safetensors" \
        "$fx/models/DeepSeek-V4.1-Flash-1214-NVFP4-v1/model-00048-of-00048.safetensors"
    ln "$fx/models/hf/hub/models--local--DeepSeek-V4.1-Flash-1214-NVFP4/blobs/model-00048-of-00048.safetensors" \
        "$fx/root/route-a-1214/engram/model-00048-of-00048.safetensors"

    local expected_unique_kib=$(( 4096 + 1024 + 3072 + 2048 + 256 + 512 + 1024 + 256 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 64 + 1 + 2048 + 512 + 1024 ))
    local expected_unique=$(( expected_unique_kib * 1024 ))
    local expected_hl_extra=$(( 2 * 4096 * 1024 ))

    local snapshot_before snapshot_after
    snapshot_before="$(find "$fx" -printf '%i\t%n\t%s\t%T@\t%p\n' 2>/dev/null | LC_ALL=C sort)"

    local case_log="$test_tmp/case.log"
    local rc=0

    pass_case() {
        local name="$1"
        passed=$((passed + 1))
        printf '[PASS] SELF-TEST case=%s\n' "$name"
    }

    fail_case() {
        local name="$1"
        local reason="$2"
        failed=$((failed + 1))
        printf '[FAIL] SELF-TEST case=%s reason=%s\n' "$name" "$reason"
    }

    # Case 1: clean PASS, inode dedup, protected assets, hardlink visibility
    rc=0
    env STORAGE_DF_PCT=55 STORAGE_WORKERS= STORAGE_SKIP_DOCKER=1 \
        "$self_path" --fixture "$fx" --label fixture --no-remote > "$case_log" 2>&1 || rc=$?
    if [[ "$rc" -ne 0 ]]; then
        fail_case "fixture_pass" "exit=$rc expected=0"
    elif ! grep -q '^SUMMARY .*status=PASS' "$case_log"; then
        fail_case "fixture_pass" "missing summary status=PASS"
    elif ! grep -q "unique_bytes=${expected_unique} " "$case_log"; then
        fail_case "fixture_pass" "dedup unique_bytes mismatch expected=$expected_unique"
    elif ! grep -q "hardlink_extra_bytes=${expected_hl_extra} " "$case_log"; then
        fail_case "fixture_pass" "hardlink_extra mismatch expected=$expected_hl_extra"
    elif ! grep -q 'PROTECT 1214unc1 .*exists=1' "$case_log"; then
        fail_case "fixture_pass" "missing 1214unc1 protection"
    elif ! grep -q 'PROTECT hub_nvfp4_blobs .*exists=1' "$case_log"; then
        fail_case "fixture_pass" "missing hub blobs protection"
    elif ! grep -q 'PROTECT ENGRAM .*links=3 .*hardlink_shared=yes' "$case_log"; then
        fail_case "fixture_pass" "missing engram link=3 hardlink protection"
    elif ! grep -q 'PROTECT kvcache .*exists=1' "$case_log"; then
        fail_case "fixture_pass" "missing kvcache protection"
    elif ! grep -q 'PROTECT ROLLBACK .*exists=1' "$case_log"; then
        fail_case "fixture_pass" "missing rollback protection"
    else
        pass_case "fixture_pass"
    fi

    # Case 2: 70% threshold => WARN (exit 1)
    rc=0
    env STORAGE_DF_PCT=70 STORAGE_WORKERS= STORAGE_SKIP_DOCKER=1 \
        "$self_path" --fixture "$fx" --label fixture --no-remote > "$case_log" 2>&1 || rc=$?
    if [[ "$rc" -ne 1 ]] || ! grep -q '^SUMMARY .*status=WARN' "$case_log"; then
        fail_case "threshold_warn_70" "exit=$rc expected=1"
    else
        pass_case "threshold_warn_70"
    fi

    # Case 3: 80% threshold => FAIL (exit 2)
    rc=0
    env STORAGE_DF_PCT=80 STORAGE_WORKERS= STORAGE_SKIP_DOCKER=1 \
        "$self_path" --fixture "$fx" --label fixture --no-remote > "$case_log" 2>&1 || rc=$?
    if [[ "$rc" -ne 2 ]] || ! grep -q '^SUMMARY .*status=FAIL' "$case_log"; then
        fail_case "threshold_fail_80" "exit=$rc expected=2"
    else
        pass_case "threshold_fail_80"
    fi

    # Case 4: free-space guardrail WARN (<500GiB) and FAIL (<600GiB)
    rc=0
    env STORAGE_DF_PCT=55 STORAGE_FREE_WARN_GIB=500 STORAGE_WORKERS= STORAGE_SKIP_DOCKER=1 \
        "$self_path" --fixture "$fx" --label fixture --no-remote > "$case_log" 2>&1 || rc=$?
    if [[ "$rc" -ne 1 ]] || ! grep -q '^\[WARN\] GUARD free_space' "$case_log"; then
        fail_case "guard_free_warn" "exit=$rc expected=1"
    else
        pass_case "guard_free_warn"
    fi

    rc=0
    env STORAGE_DF_PCT=55 STORAGE_FREE_WARN_GIB=600 STORAGE_FREE_FAIL_GIB=500 STORAGE_WORKERS= STORAGE_SKIP_DOCKER=1 \
        "$self_path" --fixture "$fx" --label fixture --no-remote > "$case_log" 2>&1 || rc=$?
    if [[ "$rc" -ne 2 ]] || ! grep -q '^\[FAIL\] GUARD free_space' "$case_log"; then
        fail_case "guard_free_fail" "exit=$rc expected=2"
    else
        pass_case "guard_free_fail"
    fi

    # Case 5: unreachable worker => WARN (exit 1) with unreachable=1, no network used
    rc=0
    env STORAGE_DF_PCT=55 STORAGE_WORKERS="rankX:127.0.0.1" STORAGE_SSH_CMD=false STORAGE_SKIP_DOCKER=1 \
        "$self_path" --fixture "$fx" --label fixture > "$case_log" 2>&1 || rc=$?
    if [[ "$rc" -ne 1 ]] || ! grep -q 'unreachable=1' "$case_log" || ! grep -q '^\[OVERALL\] status=WARN' "$case_log"; then
        fail_case "worker_unreachable_warn" "exit=$rc expected=1 unreachable=1"
    else
        pass_case "worker_unreachable_warn"
    fi

    # Case 6: read-only guarantee (fixture metadata unchanged, no new files)
    snapshot_after="$(find "$fx" -printf '%i\t%n\t%s\t%T@\t%p\n' 2>/dev/null | LC_ALL=C sort)"
    if [[ "$snapshot_before" != "$snapshot_after" ]]; then
        fail_case "readonly_fixture_unchanged" "fixture metadata changed"
    else
        pass_case "readonly_fixture_unchanged"
    fi

    local status="PASS"
    if (( failed > 0 )); then
        status="FAIL"
    fi
    printf 'SELF-TEST summary passed=%d failed=%d status=%s\n' "$passed" "$failed" "$status"
    if (( failed > 0 )); then
        return 2
    fi
    return 0
}

main() {
    SELF="${BASH_SOURCE[0]:-$0}"
    parse_args "$@"

    if [[ "$SELF_TEST" == "1" ]]; then
        run_self_test
        exit $?
    fi

    load_config
    init_tmp

    local local_rc=0
    run_inventory || local_rc=$?

    if [[ "$REMOTE_MODE" == "1" ]]; then
        exit "$local_rc"
    fi

    CLUSTER_NODES=1
    CLUSTER_PASS=0
    CLUSTER_WARN=0
    CLUSTER_FAIL=0
    CLUSTER_UNREACHABLE=0
    case "$local_rc" in
        0) CLUSTER_PASS=$((CLUSTER_PASS + 1)); CLUSTER_SEVERITY=0 ;;
        1) CLUSTER_WARN=$((CLUSTER_WARN + 1)); CLUSTER_SEVERITY=1 ;;
        *) CLUSTER_FAIL=$((CLUSTER_FAIL + 1)); CLUSTER_SEVERITY=2 ;;
    esac

    local spec
    for spec in "${WORKERS[@]:-}"; do
        [[ -n "$spec" ]] || continue
        run_remote_node "$spec"
    done

    local overall_status="PASS"
    if (( CLUSTER_SEVERITY >= 2 )); then
        overall_status="FAIL"
    elif (( CLUSTER_SEVERITY >= 1 )); then
        overall_status="WARN"
    fi
    local overall_rc
    overall_rc="$(severity_from_rc "$CLUSTER_SEVERITY")"
    printf '[OVERALL] status=%s exit=%s nodes=%d pass=%d warn=%d fail=%d unreachable=%d readonly=1\n' \
        "$overall_status" "$overall_rc" "$CLUSTER_NODES" "$CLUSTER_PASS" "$CLUSTER_WARN" "$CLUSTER_FAIL" "$CLUSTER_UNREACHABLE"
    exit "$overall_rc"
}

main "$@"
