#!/bin/sh
# (Re)start netimpair on the router container and send every forwarded packet
# through it. Usage: router.sh SIDE_A_CIDR [netimpair flags...]
# Safe to run again with new flags: the old netimpair is stopped first.
set -eu
a_cidr=$1
shift

if pidof netimpair >/dev/null 2>&1; then
	kill -TERM $(pidof netimpair) 2>/dev/null || true
	while pidof netimpair >/dev/null 2>&1; do sleep 0.05; done
fi
while ip rule del lookup 100 2>/dev/null; do :; done

echo 1 >/proc/sys/net/ipv4/ip_forward
for f in /proc/sys/net/ipv4/conf/*/rp_filter; do echo 0 >"$f"; done
echo 0 >/proc/sys/net/ipv4/conf/default/rp_filter

nohup netimpair -dev tun0 -a "$a_cidr" "$@" >>/tmp/netimpair.log 2>&1 &
i=0
until ip link show tun0 >/dev/null 2>&1; do
	i=$((i + 1))
	[ "$i" -lt 100 ] || { echo "tun0 did not appear" >&2; exit 1; }
	sleep 0.05
done
for f in /proc/sys/net/ipv4/conf/*/rp_filter; do echo 0 >"$f"; done
ip link set tun0 up mtu 1500

# Packets arriving from either Docker network go to the TUN device; packets
# that netimpair writes back arrive on tun0 and use the main table, which
# forwards them to the destination network.
for ifc in $(ls /sys/class/net); do
	case "$ifc" in lo | tun0) continue ;; esac
	ip rule add iif "$ifc" lookup 100
done
ip route replace default dev tun0 table 100
echo "router ready: $*"
