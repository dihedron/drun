"""Returns the lab to its baseline: each inner container's baseline snapshot
restored to it, stopped. lab.sh then starts the lab and applies the WAN."""

load("@op//lxd", "lxd")
load("//courses/settings.star", "SNAPSHOT", "cloud_init_done", "inner", "inner_names", "lab_params", "outer")

PARAMS = lab_params()

def main(ctx):
    p = ctx.params
    lp = outer(p)
    lxd.instance(lp, name = "lxd", type = "virtual-machine", state = "running", wait_agent = True)
    cloud_init_done(lp, "lxd")
    il = inner(p)
    names = inner_names(il)
    missing = [n for n in names if not lxd.query(il, path = "/1.0/instances/%s/snapshots/%s" % (n, SNAPSHOT)).out.exists]
    if missing:
        fail("no snapshot %s of %s: run lab.sh snapshot" % (SNAPSHOT, ", ".join(missing)))
    join([spawn(restore, il, n) for n in names])

def restore(il, name):
    lxd.instance(il, name = name, state = "stopped")
    lxd.restore(il, instance = name, snapshot = SNAPSHOT)
