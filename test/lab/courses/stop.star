"""Stops the lab cleanly: the inner containers, then the lab VM."""

load("@op//lxd", "lxd")
load("//courses/settings.star", "inner", "inner_names", "lab_params", "outer", "running")

PARAMS = lab_params()

def main(ctx):
    p = ctx.params
    lp = outer(p)
    if not running(lp, "lxd"):
        return
    il = inner(p)
    join([spawn(lambda n: lxd.instance(il, name = n, state = "stopped"), n) for n in inner_names(il)])
    lxd.instance(lp, name = "lxd", type = "virtual-machine", state = "stopped")
