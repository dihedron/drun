# check: PostgreSQL listens on every address, takes the role drun from the
# regions ($1, a /16) by password, and the role and the database drun exist
# with the password in $PASSWORD (its SHA-256 recorded in a marker, as the
# server keeps only a hash).
conf() { ls -d /etc/postgresql/*/main; }
marker=/etc/drun-lab-pg

check() {
	c=$(conf) || return 1
	grep -qx "listen_addresses = '\*'" "$c/conf.d/drun-lab.conf" 2>/dev/null || return 1
	grep -qx "host drun drun $1 scram-sha-256" "$c/pg_hba.conf" || return 1
	[ "$(cat "$marker" 2>/dev/null)" = "$(printf %s "$PASSWORD" | sha256sum | cut -d' ' -f1)" ] || return 1
	su postgres -c "psql -tAc \"select 1 from pg_database where datname = 'drun'\"" | grep -qx 1
}

apply() {
	c=$(conf)
	mkdir -p "$c/conf.d"
	echo "listen_addresses = '*'" >"$c/conf.d/drun-lab.conf"
	grep -qx "host drun drun $1 scram-sha-256" "$c/pg_hba.conf" || echo "host drun drun $1 scram-sha-256" >>"$c/pg_hba.conf"
	systemctl restart postgresql
	# the password goes on stdin, never in an argument
	if su postgres -c "psql -tAc \"select 1 from pg_roles where rolname = 'drun'\"" | grep -qx 1; then
		verb=alter
	else
		verb=create
	fi
	printf "%s role drun login password '%s';\n" "$verb" "$PASSWORD" | su postgres -c "psql -q -v ON_ERROR_STOP=1"
	su postgres -c "psql -tAc \"select 1 from pg_database where datname = 'drun'\"" | grep -qx 1 || su postgres -c 'createdb -O drun drun'
	printf %s "$PASSWORD" | sha256sum | cut -d' ' -f1 >"$marker"
	chmod 0600 "$marker"
}
