"""Saves the lab's baseline: a snapshot of each inner container, stopped, so
that the snapshot is clean; lab.sh starts the lab after.

The containers are snapshotted, not the lab VM: in a dir pool of the host, a
snapshot and a restore of the VM copy its whole disk (.specs/drun-lab-courses.md)."""

load("@op//lxd", "lxd")
load("//courses/settings.star", "SNAPSHOT", "cloud_init_done", "inner", "inner_names", "lab_params", "outer")

PARAMS = lab_params()

def main(ctx):
    p = ctx.params
    lp = outer(p)
    lxd.instance(lp, name = "lxd", type = "virtual-machine", state = "running", wait_agent = True)
    cloud_init_done(lp, "lxd")
    # a baseline of the VM, from the shell lab, takes the size of its disk
    lxd.snapshot(lp, instance = "lxd", name = SNAPSHOT, state = "absent")
    il = inner(p)
    join([spawn(baseline, il, n) for n in inner_names(il)])

def baseline(il, name):
    lxd.instance(il, name = name, state = "stopped")
    lxd.snapshot(il, instance = name, name = SNAPSHOT, state = "absent")
    lxd.snapshot(il, instance = name, name = SNAPSHOT)
