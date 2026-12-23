# shellcheck shell=bash
# The lab's courses (.specs/drun-lab-courses.md): what they need that a
# course cannot make (random values, keys, the PKI), and how lab.sh runs
# them.

# courses_state makes what the courses read from the state directory: the
# SSH key, the client certificate of the inner LXD, the password of the
# database and the nodes' certificates. Each is made once.
courses_state() {
	local n dir="$LAB_STATE_DIR"
	mkdir -p "$dir" && chmod 0700 "$dir"
	[[ -f "$dir/env.json" ]] || echo '{}' >"$dir/env.json"
	# LXD makes a pool in a directory that exists and is empty
	[[ -z "$LAB_STORAGE_SOURCE" || "$LAB_STORAGE_DRIVER" != dir ]] || lxc storage show "$LAB_STORAGE_POOL" >/dev/null 2>&1 || mkdir -p "$LAB_STORAGE_SOURCE"
	[[ -f "$dir/id_ed25519" ]] || ssh-keygen -q -t ed25519 -N '' -C drun-lab -f "$dir/id_ed25519"
	: >"$dir/known_hosts"
	if [[ ! -f "$dir/inner-client.crt" ]]; then
		openssl req -x509 -new -nodes -newkey ec -pkeyopt ec_paramgen_curve:P-256 -days 3650 \
			-keyout "$dir/inner-client.key" -out "$dir/inner-client.crt" -subj "/CN=drun-lab courses" 2>/dev/null
		chmod 0600 "$dir/inner-client.key"
	fi
	password pg-drun >/dev/null
	pki_up
	for n in $(all_nodes); do pki_node "$n"; done
}

# lab_course COURSE [ARGS]: one of the lab's courses, with the settings of
# lab.env, by LAB_SIDEREAL.
lab_course() {
	local course="$1"
	shift
	(cd "$LAB_DIR" && "$LAB_SIDEREAL" course apply -o human "courses/$course" \
		-p project="$LAB_PROJECT" -p network="$LAB_NETWORK" -p subnet="$(prefix24 "$LAB_SUBNET")" \
		-p pool="$LAB_STORAGE_POOL" -p pool_driver="$LAB_STORAGE_DRIVER" -p pool_size="$LAB_STORAGE_SIZE" \
		-p storage="$LAB_STORAGE_SOURCE" -p image="$LAB_IMAGE" \
		-p cpus="$LAB_LXD_CPUS" -p memory="$LAB_LXD_MEMORY" -p disk="$LAB_LXD_DISK" -p lxd_host="$LAB_LXD_HOST" \
		-p inner_channel="$LAB_INNER_LXD_CHANNEL" -p inner_port="$LAB_INNER_LXD_PORT" -p region_prefix="$LAB_REGION_PREFIX" \
		-p node_memory="$LAB_NODE_MEMORY" -p pg_memory="$LAB_PG_MEMORY" -p voters="$LAB_VOTERS" -p spare="$LAB_SPARE" \
		"$@") || die "course $course failed"
}

# preflight_sidereal: the courses need sidereal 0.3.0 or later and its LXD
# plugin, pinned in sidereal.lock.
preflight_sidereal() {
	local have
	have="$("$LAB_SIDEREAL" version 2>/dev/null | awk 'NF {print $2; exit}')" ||
		die "sidereal not found ($LAB_SIDEREAL): install it, https://github.com/dihedron/sidereal"
	have="${have#v}"
	[[ "$have" == 0.0.0 || "$(printf '%s\n0.3.0\n' "$have" | sort -V | head -1)" == 0.3.0 ]] ||
		die "sidereal $have: the lab needs 0.3.0 or later"
	(cd "$LAB_DIR" && "$LAB_SIDEREAL" plugin list 2>/dev/null | grep -q '^lxd') ||
		die "sidereal's LXD plugin does not answer: (cd test/lab && sidereal plugin install)"
}
