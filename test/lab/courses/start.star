"""Starts the lab as it was: the lab VM with the settings' size (a stopped VM
takes it), then the inner containers. lab.sh applies the WAN after."""

load("@op//lxd", "lxd")
load("//courses/settings.star", "cloud_init_done", "inner", "inner_names", "lab_params", "outer", "running")

PARAMS = lab_params()

def main(ctx):
    p = ctx.params
    lp = outer(p)
    vm = {"name": "lxd", "type": "virtual-machine", "state": "running", "wait_agent": True}
    if not running(lp, "lxd"):
        vm["config"] = {"limits.cpu": p.cpus, "limits.memory": p.memory}
    lxd.instance(lp, **vm)
    cloud_init_done(lp, "lxd")
    il = inner(p)
    names = inner_names(il)
    join([spawn(lambda n: lxd.instance(il, name = n, state = "running"), n) for n in names])
    join([spawn(cloud_init_done, il, n) for n in names])
