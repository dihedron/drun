# shellcheck shell=bash
# The drun nodes: containers in the regions, the release's packages, their
# certificates and configuration, and PostgreSQL for the fenced-counter
# (.specs/drun-lab.md §2).

all_nodes() { echo "$LAB_VOTERS $LAB_SPARE"; }

# node_config NAME PROFILE: the node's drun.yaml
node_config() {
	local name="$1" profile="$2" v n
	cat <<YAML
node: { id: $name, data_dir: /var/lib/drun }
cluster:
  name: drun-lab
  bind: 0.0.0.0:7350
  advertise: $(inner_ip "$name"):7350
  voters:
YAML
	for v in $LAB_VOTERS; do echo "    - { id: $v, address: $(inner_ip "$v"):7350 }"; done
	cat <<YAML
  tls:
    cert: /etc/drun/tls/node.crt
    key: /etc/drun/tls/node.key
    ca: /etc/drun/tls/ca.crt
    peers:
YAML
	for n in $(all_nodes); do echo "      $n: \"$(identity "$n")\""; done
	cat <<YAML
raft: { profile: $profile, snapshot_threshold: 2000, trailing_logs: 1000 }
admin:
  socket: /run/drun/admin.sock
  allowed_groups: [drun-admin]
metrics:
  listen: $(inner_ip "$name"):9350
runnables:
  - name: ticker
    kind: service
    binary: /usr/libexec/drun/runnables/drun-runnable-ticker
    key: drun
    config: { interval: 200ms }
  - name: fenced-counter
    kind: service
    binary: /usr/libexec/drun/runnables/drun-runnable-fenced-counter
    key: drun
    config: { dsn_file: /etc/drun/fenced-counter/dsn, interval: 200ms }
YAML
}

# node_profile PROFILE: rewrites every node's raft.profile (no restart)
node_profile() {
	local n
	for n in $(all_nodes); do
		node_config "$n" "$1" | inner_write "$n" /etc/drun/drun.yaml 0640
		inner_exec "$n" chgrp drun /etc/drun/drun.yaml
	done
}

cmd_node() {
	local verb="${1:?node start|stop|restart|kill|pause|resume|wipe|profile NAME}" name="${2:?a node}"
	case "$verb" in
	start) inner_exec "$name" bash -c 'systemctl reset-failed drun 2>/dev/null; systemctl start drun' ;;
	stop) inner_exec "$name" systemctl stop drun ;;
	restart) inner_exec "$name" systemctl restart drun ;;
	# the whole unit's cgroup, the runnables' processes included (systemctl
	# kill fails on the auxiliary processes inside a container)
	kill) inner_exec "$name" bash -c 'c=/sys/fs/cgroup/system.slice/drun.service; [ -e $c/cgroup.kill ] && echo 1 >$c/cgroup.kill || true' ;;
	pause) inner_exec "$name" bash -c 'c=/sys/fs/cgroup/system.slice/drun.service; [ -e $c/cgroup.freeze ] && echo 1 >$c/cgroup.freeze || true' ;;
	resume) inner_exec "$name" bash -c 'c=/sys/fs/cgroup/system.slice/drun.service; [ -e $c/cgroup.freeze ] && echo 0 >$c/cgroup.freeze || true' ;;
	wipe) inner_exec "$name" bash -c 'systemctl stop drun; find /var/lib/drun -mindepth 1 -delete' ;;
	*) die "node: start, stop, restart, kill, pause, resume or wipe" ;;
	esac
}

# cmd_drun NAME ARGS: the drun CLI on a node
cmd_drun() {
	local name="${1:?a node}"
	shift
	inner_exec "$name" drun "$@"
}

# node_binary FILE: replaces /usr/bin/drun on every node, restarting the
# running ones (a fix under test, before the next release)
node_binary() {
	[[ -f "$1" ]] || die "binary: no file $1"
	local n
	for n in $(all_nodes); do
		# a running binary cannot be written over: push beside it, then rename
		inner_push "$1" "$n" /usr/bin/drun.new 0755
		inner_exec "$n" mv -f /usr/bin/drun.new /usr/bin/drun
		if inner_exec "$n" systemctl is-active -q drun; then inner_exec "$n" systemctl restart drun; fi
		info "$n: $(inner_exec "$n" sha256sum /usr/bin/drun | cut -c1-16)"
	done
}
