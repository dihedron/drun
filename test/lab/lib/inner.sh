# shellcheck shell=bash
# The lab VM, "lxd", and the LXD that runs inside it: every server of the lab
# is a container of that inner LXD, on one of three region bridges
# (.specs/drun-lab.md §2). Copied from ligo 9f11da9 (test/lab/lib/inner.sh):
# three region bridges and a profile per region instead of one bridge;
# containers only.

# inner ARGS: lxc on the inner LXD.
inner() { lxd exec lxd -- lxc "$@"; }

# inner_exec NAME ARGS: runs ARGS in an inner instance, as root.
inner_exec() {
	local name="$1"
	shift
	lxd exec lxd -- lxc exec "$name" -- "$@"
}

# inner_push FILE NAME PATH MODE: copies a file of the lab host into an inner
# instance, owned by root.
inner_push() {
	local tmp="/root/push.$$"
	lxd file push "$1" "lxd$tmp" --mode 0600 >/dev/null
	inner file push "$tmp" "$2$3" --uid 0 --gid 0 --mode "$4" >/dev/null
	lxd exec lxd -- rm -f "$tmp"
}

# inner_write NAME PATH MODE: writes stdin to PATH in an inner instance.
inner_write() {
	inner_exec "$1" sh -c "umask 077 && cat >'$2.new' && chmod $3 '$2.new' && mv '$2.new' '$2'"
}

# inner_proxy NAME DEVICE PORT TARGET: publishes TARGET (a port of NAME) on
# the lab VM's lab address at PORT; nat mode keeps the client's address.
inner_proxy() {
	inner config device get "$1" "$2" type >/dev/null 2>&1 && return
	inner config device add "$1" "$2" proxy nat=true \
		listen="tcp:$(lxd_ip):$3" connect="tcp:$(inner_ip "$1"):$4" >/dev/null
}
