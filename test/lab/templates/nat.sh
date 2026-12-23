# check: the regions' traffic that leaves the lab VM is masqueraded
# (.specs/drun-lab.md §3); the bridges do not NAT, so that the WAN sees the
# regions' addresses. lib/wan.sh keeps the same table. $1: the regions' /16.
check() {
	nft list chain ip drun_nat postrouting 2>/dev/null | grep -q "ip saddr $1 masquerade"
}

apply() {
	uplink=$(ip -4 route show default | awk '{print $5; exit}')
	nft delete table ip drun_nat 2>/dev/null || true
	nft add table ip drun_nat
	nft add chain ip drun_nat postrouting '{ type nat hook postrouting priority srcnat; policy accept; }'
	nft add rule ip drun_nat postrouting oifname "$uplink" ip saddr "$1" masquerade
}
