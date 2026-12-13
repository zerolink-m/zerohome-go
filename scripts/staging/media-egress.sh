#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

fail() { printf 'media-egress: %s\n' "$*" >&2; exit 1; }
have() { command -v "$1" >/dev/null 2>&1; }

usage() {
    printf 'Usage: %s [--backend nft|iptables] FIXTURE_IPV4 FIXTURE_TCP_PORT\n' "${0##*/}"
}

# These functions run only in the child created by unshare. No caller-supplied
# PID, namespace path, or command is accepted.
apply_nft() {
    local rules actual
    rules=$(printf '%s\n' \
        'table inet staging_media_egress {' \
        'chain input {' \
        'type filter hook input priority 0; policy drop;' \
        "ip saddr $fixture tcp sport $port ct state established ct direction reply accept" \
        '}' \
        'chain forward {' \
        'type filter hook forward priority 0; policy drop;' \
        '}' \
        'chain output {' \
        'type filter hook output priority 0; policy drop;' \
        "ip daddr $fixture tcp dport $port ct state { established, new } ct direction original accept" \
        '}' \
        '}')
    nft -f - <<< "$rules" || fail 'could not install nft policy'
    # nft already prints addresses and ports numerically by default. -n
    # would also replace the symbolic conntrack states and directions.
    actual=$(nft -y list ruleset) || fail 'could not read back nft policy'
    actual=$(trim_lines <<< "$actual")
    [[ $actual == "$rules" ]] || fail 'live nft ruleset did not match the expected policy'
}

trim_lines() {
    local line
    while read -r line; do
        if [[ -n $line ]]; then printf '%s\n' "$line"; fi
    done
}

apply_iptables() {
    local policies ipv4 ipv6 input output
    policies=$'-P INPUT DROP\n-P FORWARD DROP\n-P OUTPUT DROP'
    input="-A INPUT -s $fixture/32 -p tcp -m tcp --sport $port -m conntrack --ctstate ESTABLISHED --ctdir REPLY -j ACCEPT"
    output="-A OUTPUT -d $fixture/32 -p tcp -m tcp --dport $port -m conntrack --ctstate NEW,ESTABLISHED --ctdir ORIGINAL -j ACCEPT"
    # Install the all-drop IPv6 table before opening the IPv4 allowance.
    ip6tables-restore <<'RULES' || fail 'could not install IPv6 drop policy'
*filter
:INPUT DROP [0:0]
:FORWARD DROP [0:0]
:OUTPUT DROP [0:0]
COMMIT
RULES
    iptables-restore <<RULES || fail 'could not install IPv4 policy'
*filter
:INPUT DROP [0:0]
:FORWARD DROP [0:0]
:OUTPUT DROP [0:0]
$input
$output
COMMIT
RULES
    ipv4=$(iptables -S) || fail 'could not read back IPv4 policy'
    ipv6=$(ip6tables -S) || fail 'could not read back IPv6 policy'
    [[ $ipv4 == "$policies"$'\n'"$input"$'\n'"$output" && $ipv6 == "$policies" ]] ||
        fail 'live iptables policies did not match the expected policies'
}

prepare() {
    local backend=$1 fixture=$2 port=$3
    case $backend in
        nft) apply_nft ;;
        iptables) apply_iptables ;;
        *) fail 'invalid backend' ;;
    esac
    printf 'READY %s %s\n' "$$" "$backend"
    exec sleep infinity
}

backend=auto
if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
if [[ ${1:-} == --backend ]]; then
    [[ $# -ge 2 && ( $2 == nft || $2 == iptables ) ]] || fail 'choose nft or iptables'
    backend=$2
    shift 2
fi
[[ $# == 2 ]] || { usage >&2; exit 1; }
fixture=$1 port=$2

# Strict literals only: no DNS lookups, CIDRs, alternate numeric forms, or
# public destinations. Private addressing is necessary, not proof of isolation.
octet='(0|[1-9][0-9]{0,2})'
[[ $fixture =~ ^$octet\.$octet\.$octet\.$octet$ ]] || fail 'expected a canonical dotted-decimal fixture IPv4 address'
IFS=. read -r a b c d <<< "$fixture"
(( a <= 255 && b <= 255 && c <= 255 && d <= 255 )) || fail 'IPv4 octet out of range'
(( a == 10 || (a == 172 && b >= 16 && b <= 31) || (a == 192 && b == 168) )) ||
    fail 'fixture IPv4 must be in RFC 1918 private space'
[[ $port =~ ^[1-9][0-9]{0,4}$ ]] && (( port <= 65535 )) || fail 'expected a TCP port in 1..65535'
case $port in 53|853|5353|5355) fail 'DNS and local name-resolution ports are not fixture ports' ;; esac

for tool in unshare bash sleep; do have "$tool" || fail "required tool unavailable: $tool"; done
if [[ $backend == auto ]]; then
    if have nft; then backend=nft; else backend=iptables; fi
fi
case $backend in
    nft) have nft || fail 'nft unavailable' ;;
    iptables)
        for tool in iptables ip6tables iptables-restore ip6tables-restore; do
            have "$tool" || fail "required firewall tool unavailable: $tool"
        done
        ;;
esac

exec unshare --net -- bash -c "set -euo pipefail
$(declare -f fail trim_lines apply_nft apply_iptables prepare)
prepare \"\$@\"" media-egress "$backend" "$fixture" "$port"
