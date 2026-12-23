"""Builds the lab, or completes a partial one (.specs/drun-lab-courses.md):
the host's LXD objects and the lab VM, the inner LXD with its regions, then
PostgreSQL for the fenced-counter and the drun nodes from the release's
packages. lab.sh applies the WAN after."""

load("@op//cmd", "cmd")
load("@op//file", "file")
load("@op//http", "http")
load("@op//local", "local")
load("@op//lxd", "lxd")
load("@op//pkg", "pkg")
load("@op//service", "service")
load("@op//user", "user")
load("//courses/settings.star", "OWNER", "REGIONS", "cloud_init_done", "container", "ct_host", "inner", "inner_ip",
     "lab_params", "outer", "region_gateway", "vm_host", "vm_ip")

PARAMS = lab_params(
    release = param.string(default = "v0.2.0"),
    repo = param.string(default = "dihedron/drun"),
)

def main(ctx):
    p = ctx.params
    key = local.read(src = ".state/id_ed25519.pub").out.content.strip()
    lp = host_lxd(p, key)
    vm = vm_host(lp, p)
    il = inner_lxd(p, lp, vm)
    regions(p, il)
    cmd.ensure(vm, src = "templates/nat.sh", args = [p.region_prefix + ".0.0/16"], _become = True)
    voters = p.voters.split(" ")
    nodes = voters + [p.spare]
    join([spawn(container, il, p, "pg-b", p.pg_memory)] + [spawn(container, il, p, n, p.node_memory) for n in nodes])
    pg(p, ct_host(il, p, vm, "pg-b"))
    debs = packages(p)
    join([spawn(node, p, ct_host(il, p, vm, n), n, voters, nodes, debs, n in voters) for n in nodes])

def host_lxd(p, key):
    """The storage pool, network and project of the host's LXD, and the lab VM."""
    lx = lxd.connect(owner = OWNER)
    pool = {"name": p.pool, "driver": p.pool_driver}
    if p.storage:
        pool["source"] = p.storage
    if p.pool_driver != "dir" and not p.storage:  # a loop file; a source has its own size
        pool["config"] = {"size": p.pool_size}
    lxd.storage_pool(lx, **pool)
    # IPv6 too: the snap store can be reachable only over IPv6 (2026-11-11)
    lxd.network(lx, name = p.network, config = {
        "ipv4.address": p.subnet + ".1/24",
        "ipv4.nat": "true",
        "ipv6.address": "auto",
        "ipv6.nat": "true",
        "dns.domain": "drun.lab",
    })
    lxd.project(lx, name = p.project, features = {"images": False, "profiles": True})

    lp = outer(p)
    lxd.instance(lp, name = "lxd", type = "virtual-machine", image = p.image, state = "running", wait_agent = True,
        config = {
            "limits.cpu": p.cpus,
            "limits.memory": p.memory,
            "cloud-init.user-data": template.render(local.read(src = "templates/vm-user-data.yaml").out.content,
                                                    key = key, channel = p.inner_channel),
        },
        devices = {
            "root": {"type": "disk", "path": "/", "pool": p.pool, "size": p.disk},
            "eth0": {"type": "nic", "network": p.network, "name": "eth0", "ipv4.address": vm_ip(p)},
        })
    cloud_init_done(lp, "lxd")
    return lp

def inner_lxd(p, lp, vm):
    """The inner LXD's bootstrap, the one imperative step: the preseed and the
    trust of the client certificate; then its server certificate, pinned."""
    file.directory(vm, path = "/etc/drun-lab", mode = "0755", _become = True)
    file.content(vm, path = "/etc/drun-lab/preseed.yaml", mode = "0644", _become = True,
                 data = local.read(src = "templates/preseed.yaml").out.content)
    file.copy(vm, src = ".state/inner-client.crt", dest = "/etc/drun-lab/inner-client.crt", mode = "0644", _become = True)
    cmd.ensure(vm, src = "templates/inner.sh", _become = True,
               args = ["/etc/drun-lab/preseed.yaml", "/etc/drun-lab/inner-client.crt", "%s:%d" % (vm_ip(p), p.inner_port)])
    crt = lxd.file_get(lp, instance = "lxd", path = "/var/snap/lxd/common/lxd/server.crt").out.content
    local.write(dest = ".state/inner-server.crt", content = crt, mode = "0600", overwrite = True)
    return inner(p)

def regions(p, il):
    """A bridge and a profile per region. The bridges do not NAT: the WAN
    classifies the traffic by its source address; nat.sh masquerades only
    what leaves the lab VM."""
    for x in REGIONS:
        lxd.network(il, name = "region-" + x, config = {
            "ipv4.address": region_gateway(p, x) + "/24",
            "ipv4.nat": "false",
            "ipv6.address": "none",
            "dns.domain": x + ".drun.lab",
        })
        lxd.profile(il, name = "region-" + x, devices = {
            "root": {"type": "disk", "path": "/", "pool": "default"},
            "eth0": {"type": "nic", "network": "region-" + x, "name": "eth0"},
        })

def pg(p, h):
    """PostgreSQL on pg-b, the database drun of the fenced-counter."""
    pkg.package(h, name = "postgresql", _become = True)
    cmd.ensure(h, src = "templates/pg.sh", args = [p.region_prefix + ".0.0/16"], _become = True,
               secret_env = {"PASSWORD": secret("file:.state/passwords/pg-drun")})

def packages(p):
    """The release's two packages for amd64, with the SHA-256 of its
    checksums file."""
    v = p.release.removeprefix("v")
    base = "https://github.com/%s/releases/download/%s" % (p.repo, p.release)
    sums = {}
    for line in http.get(url = "%s/drun_%s_checksums.txt" % (base, v)).out.body.split("\n"):
        f = line.split()
        if len(f) == 2:
            sums[f[1].lstrip("*")] = f[0]
    debs = {}
    for name in ["drun", "drun-runnable-examples"]:
        deb = "%s_%s_linux_amd64.deb" % (name, v)
        if deb not in sums:
            fail("%s: no SHA-256 for %s in its checksums" % (p.release, deb))
        debs[name] = {"url": base + "/" + deb, "sha256": sums[deb], "file": deb, "version": v}
    return debs

def node(p, h, name, voters, nodes, debs, voter):
    """A drun node: the packages, its certificate, the DSN of the
    fenced-counter and its configuration; the service runs on the voters."""
    file.directory(h, path = "/var/cache/drun-lab", mode = "0755", _become = True)
    for pkgname, d in debs.items():
        path = "/var/cache/drun-lab/" + d["file"]
        file.download(h, url = d["url"], sha256 = d["sha256"], dest = path, mode = "0644", _become = True)
        cmd.ensure(h, src = "templates/deb.sh", args = [pkgname, d["version"], path], _become = True)
    for d in ["/etc/drun/tls", "/etc/drun/fenced-counter"]:
        file.directory(h, path = d, owner = "root", group = "drun", mode = "0750", _become = True)
    data = {
        "name": name,
        "address": inner_ip(p, name),
        "voters": [{"id": v, "address": inner_ip(p, v)} for v in voters],
        "peers": [{"id": n, "identity": "spiffe://drun-lab/node/" + n} for n in nodes],
        "profile": "lan",
    }
    dsn = template.render(local.read(src = "templates/dsn").out.content, address = inner_ip(p, "pg-b"),
                          password = secret("file:.state/passwords/pg-drun"))
    file.copy(h, src = ".state/pki/ca.crt", dest = "/etc/drun/tls/ca.crt", mode = "0644", _become = True)
    file.copy(h, src = ".state/pki/%s.crt" % name, dest = "/etc/drun/tls/node.crt", mode = "0644", _become = True)
    file.copy(h, src = ".state/pki/%s.key" % name, dest = "/etc/drun/tls/node.key", group = "drun", mode = "0640", _become = True)
    file.content(h, path = "/etc/drun/fenced-counter/dsn", group = "drun", mode = "0640", _become = True, secret_data = dsn)
    file.content(h, path = "/etc/drun/drun.yaml", group = "drun", mode = "0640", _become = True,
                 data = template.render(local.read(src = "templates/drun.yaml").out.content, **data))
    user.user(h, name = "root", groups = ["drun-admin"], append = True, create_home = False, _become = True)
    if voter:
        service.service(h, name = "drun", state = "started", enabled = True, _become = True)
