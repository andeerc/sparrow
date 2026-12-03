#!/usr/bin/env bash
# Experimental, static WireGuard + rootful Podman bridge setup for one Linux host.
# This is a manual Phase 1 PoC; it is not invoked by Sparrow's daemon.
set -euo pipefail

readonly INTERFACE="sparrow0"
readonly NETWORK="sparrow-overlay"
readonly OVERLAY_PREFIX="10.42.0"
readonly STATE_DIR="${SPARROW_DATA_DIR:-/var/lib/sparrow}/wireguard"
readonly CONFIG_FILE="$STATE_DIR/sparrow0.conf"
readonly PRIVATE_KEY_FILE="$STATE_DIR/private.key"
readonly MANAGED_MARKER="$STATE_DIR/overlay-poc-managed"

usage() {
    cat <<'EOF'
Usage:
  sudo bash scripts/overlay-poc.sh up --node-id ID [--listen-port PORT] --peer ID@ENDPOINT@PUBLIC_KEY [...]
  sudo bash scripts/overlay-poc.sh down

ENDPOINT is IPv4/DNS:PORT or [IPv6]:PORT. Repeat --peer for every other node.
  validate-endpoint ENDPOINT   Validate a peer endpoint without changing host state.
The private key is generated locally at $SPARROW_DATA_DIR/wireguard/private.key
(default: /var/lib/sparrow/wireguard/private.key). Exchange only the printed public key.

This manual PoC requires Linux, root/CAP_NET_ADMIN, WireGuard tools, nftables,
iproute2, jq, sysctl, and rootful Podman with Netavark.
EOF
}

fail() {
    printf 'overlay-poc: %s\n' "$1" >&2
    exit 1
}

require_command() {
    command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

validate_id() {
    [[ "$1" =~ ^[0-9]{1,3}$ ]] || fail "node ID must be an integer in 1..=254"
    local id=$((10#$1))
    ((id >= 1 && id <= 254)) || fail "node ID must be in 1..=254"
    printf '%s' "$id"
}

validate_endpoint() {
    local endpoint=$1 host port
    if [[ "$endpoint" =~ ^\[([0-9A-Fa-f:]+)\]:([0-9]{1,5})$ ]]; then
        host=${BASH_REMATCH[1]}
        port=${BASH_REMATCH[2]}
        [[ "$host" == *:* ]] || fail "bracketed endpoint must contain IPv6"
        command -v python3 >/dev/null 2>&1 || fail "python3 is required to validate IPv6 endpoints"
        python3 -c 'import ipaddress,sys; ipaddress.IPv6Address(sys.argv[1])' "$host" >/dev/null 2>&1 || fail "invalid IPv6 endpoint address"
    elif [[ "$endpoint" =~ ^([A-Za-z0-9.-]+):([0-9]{1,5})$ ]]; then
        host=${BASH_REMATCH[1]}
        port=${BASH_REMATCH[2]}
        [[ "$host" != .* && "$host" != *..* && "$host" != *- ]] || fail "invalid endpoint host"
    else
        fail "invalid endpoint '$endpoint'; use host:port or [IPv6]:port"
    fi
    local numeric_port=$((10#$port))
    ((numeric_port >= 1 && numeric_port <= 65535)) || fail "endpoint port must be in 1..=65535"
}

require_root_and_tools() {
    ((EUID == 0)) || fail "run as root (the host tunnel, forwarding and Podman bridge require CAP_NET_ADMIN)"
    for tool in wg wg-quick ip podman jq nft sysctl python3; do
        require_command "$tool"
    done
    [[ "$STATE_DIR" == /* ]] || fail "SPARROW_DATA_DIR must be an absolute path"
    [[ ! -L "$STATE_DIR" ]] || fail "refusing symlink state directory"
}

ensure_state_dir() {
    install -d -m 0700 "$STATE_DIR"
    [[ -d "$STATE_DIR" && ! -L "$STATE_DIR" ]] || fail "state path is not a real directory"
}

ensure_network() {
    local subnet="10.42.$1.0/24" gateway="10.42.$1.1" existing
    if podman network exists "$NETWORK"; then
        existing=$(podman network inspect "$NETWORK" | jq -r '.[0].subnets[0].subnet // .[0].Subnets[0].subnet // empty')
        [[ "$existing" == "$subnet" ]] || fail "$NETWORK already exists with subnet '$existing'; expected '$subnet'"
    else
        podman network create --driver bridge --subnet "$subnet" --gateway "$gateway" "$NETWORK" >/dev/null
    fi
}

ensure_private_key() {
    [[ ! -L "$PRIVATE_KEY_FILE" ]] || fail "refusing symlink private-key path"
    if [[ ! -s "$PRIVATE_KEY_FILE" ]]; then
        local temp="$PRIVATE_KEY_FILE.tmp.$$"
        (umask 077; wg genkey > "$temp")
        chmod 0600 "$temp"
        mv -n "$temp" "$PRIVATE_KEY_FILE"
        rm -f "$temp"
    fi
    chmod 0600 "$PRIVATE_KEY_FILE"
    wg pubkey < "$PRIVATE_KEY_FILE"
}

write_config() {
    local node_id=$1 listen_port=$2
    shift 2
    local temp="$CONFIG_FILE.tmp.$$"
    (umask 077
        {
            printf '[Interface]\nPrivateKey = %s\nAddress = %s.%s/32\nListenPort = %s\nMTU = 1420\n' \
                "$(<"$PRIVATE_KEY_FILE")" "$OVERLAY_PREFIX" "$node_id" "$listen_port"
            for peer in "$@"; do
                local peer_id=${peer%%@*}
                local rest=${peer#*@}
                local endpoint=${rest%%@*}
                local public_key=${rest#*@}
                printf '\n[Peer]\nPublicKey = %s\nEndpoint = %s\nAllowedIPs = 10.42.0.%s/32, 10.42.%s.0/24\nPersistentKeepalive = 25\n' \
                    "$public_key" "$endpoint" "$peer_id" "$peer_id"
            done
        } > "$temp"
    )
    chmod 0600 "$temp"
    mv -f "$temp" "$CONFIG_FILE"
}

ensure_firewall() {
    local id=$1 subnet="10.42.$1.0/24"
    local table_init=''
    [[ ! -L "$MANAGED_MARKER" ]] || fail "refusing symlink ownership marker"
    if nft list table inet sparrow_overlay >/dev/null 2>&1; then
        [[ -f "$MANAGED_MARKER" ]] || fail "nft table inet sparrow_overlay exists but is not marked as managed by this PoC"
    else
        table_init='add table inet sparrow_overlay'
    fi
    local forward_init postrouting_init
    if nft list chain inet sparrow_overlay forward >/dev/null 2>&1; then
        forward_init='flush chain inet sparrow_overlay forward'
    else
        forward_init="add chain inet sparrow_overlay forward { type filter hook forward priority -5; policy accept; }"
    fi
    if nft list chain inet sparrow_overlay postrouting >/dev/null 2>&1; then
        postrouting_init='flush chain inet sparrow_overlay postrouting'
    else
        postrouting_init='add chain inet sparrow_overlay postrouting { type nat hook postrouting priority srcnat - 10; policy accept; }'
    fi
    local nft_script
    nft_script=$(cat <<EOF
$table_init
$forward_init
add rule inet sparrow_overlay forward iifname $INTERFACE ip daddr $subnet accept comment "sparrow overlay ingress node $id"
add rule inet sparrow_overlay forward oifname $INTERFACE ip saddr $subnet accept comment "sparrow overlay egress node $id"
$postrouting_init
add rule inet sparrow_overlay postrouting oifname $INTERFACE ip saddr $subnet ip daddr 10.42.0.0/16 snat ip to ip saddr comment "sparrow overlay preserve source ip node $id"
EOF
)
    # nft processes a script as a single netlink transaction. A syntax or
    # kernel error rolls the whole update back; no transient empty chain lets
    # Netavark create persistent masquerade bindings during refresh.
    nft -f - <<<"$nft_script" || return $?
    (umask 077; printf 'managed-by-overlay-poc\n' > "$MANAGED_MARKER")
    chmod 0600 "$MANAGED_MARKER"
    sysctl -w net.ipv4.ip_forward=1 >/dev/null
}

up() {
    local node_id='' listen_port=51820
    local -a peers=()
    while (($#)); do
        case "$1" in
            --node-id)
                (($# >= 2)) || fail "--node-id needs a value"
                node_id=$(validate_id "$2")
                shift 2
                ;;
            --listen-port)
                (($# >= 2)) || fail "--listen-port needs a value"
                [[ "$2" =~ ^[0-9]{1,5}$ ]] || fail "listen port must be an integer"
                listen_port=$((10#$2))
                ((listen_port >= 1 && listen_port <= 65535)) || fail "listen port must be in 1..=65535"
                shift 2
                ;;
            --peer)
                (($# >= 2)) || fail "--peer needs ID@ENDPOINT@PUBLIC_KEY"
                peers+=("$2")
                shift 2
                ;;
            -h|--help)
                usage
                return 0
                ;;
            *) fail "unknown option: $1" ;;
        esac
    done
    [[ -n "$node_id" ]] || fail "--node-id is required"
    require_root_and_tools

    local -A seen_ids=()
    for peer in "${peers[@]}"; do
        [[ "$peer" =~ ^([0-9]{1,3})@([^@]+)@([A-Za-z0-9+/=]{44})$ ]] || fail "invalid peer; expected ID@ENDPOINT@44-character-base64-public-key"
        local peer_id
        peer_id=$(validate_id "${BASH_REMATCH[1]}")
        ((peer_id != node_id)) || fail "a node cannot be its own peer"
        [[ -z "${seen_ids[$peer_id]:-}" ]] || fail "duplicate peer node ID: $peer_id"
        seen_ids[$peer_id]=1
        validate_endpoint "${BASH_REMATCH[2]}"
    done

    # Parse every endpoint before creating state, keys, interfaces, routes, or firewall rules.
    ensure_state_dir
    ensure_network "$node_id"
    local public_key
    public_key=$(ensure_private_key)
    write_config "$node_id" "$listen_port" "${peers[@]}"
    ensure_firewall "$node_id"

    if ip link show "$INTERFACE" >/dev/null 2>&1; then
        wg-quick down "$CONFIG_FILE"
    fi
    wg-quick up "$CONFIG_FILE"
    printf 'Overlay PoC is up on node %s (%s.%s/32); public key: %s\n' "$node_id" "$OVERLAY_PREFIX" "$node_id" "$public_key"
    printf 'Containers must explicitly join rootful Podman network %s (10.42.%s.0/24).\n' "$NETWORK" "$node_id"
    printf 'Peer membership is static; update every node config manually when peers change.\n'
}

down() {
    ((EUID == 0)) || fail "run as root (host network cleanup requires CAP_NET_ADMIN)"
    for tool in wg-quick ip nft; do
        require_command "$tool"
    done
    [[ "$STATE_DIR" == /* && -d "$STATE_DIR" && ! -L "$STATE_DIR" ]] || fail "invalid overlay state directory"
    [[ -f "$MANAGED_MARKER" && ! -L "$MANAGED_MARKER" ]] || fail "no overlay PoC ownership marker found; refusing to change host networking"
    if ip link show "$INTERFACE" >/dev/null 2>&1; then
        wg-quick down "$CONFIG_FILE"
    fi
    nft delete table inet sparrow_overlay
    rm -f "$MANAGED_MARKER"
    printf 'Overlay interface and PoC firewall table removed. Podman network %s and private key were retained.\n' "$NETWORK"
    printf 'net.ipv4.ip_forward remains enabled; restore its previous host setting manually if appropriate.\n'
}

main() {
    (($#)) || { usage >&2; exit 2; }
    local action=$1
    shift
    case "$action" in
        up) up "$@" ;;
        validate-endpoint)
            (($# == 1)) || fail "validate-endpoint needs exactly one endpoint"
            validate_endpoint "$1"
            printf "Valid endpoint: %s\n" "$1"
            ;;
        down) (($# == 0)) || fail "down takes no options"; down ;;
        -h|--help) usage ;;
        *) usage >&2; fail "action must be up or down" ;;
    esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    main "$@"
fi
