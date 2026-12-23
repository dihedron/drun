# shellcheck shell=bash
# The lab's LXD objects: storage pool, network, project and its profile.
# Copied from veho (test/lab/lib), itself from ligo 9f11da9 (test/lab/lib/lxd.sh), with the drun-lab tag.
# Every object carries user.drun-lab=yes, so that the lab never takes over or
# removes what it did not create.

# vm_exists NAME / vm_running NAME
vm_exists() { lxd info "$1" >/dev/null 2>&1; }