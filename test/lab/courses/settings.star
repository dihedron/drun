"""The settings of the lab's courses, as lab.env has them (lab.sh passes them
as parameters), and what the courses share: the addresses, the endpoints and
the hosts (.specs/drun-lab-courses.md)."""

load("@op//local", "local")
load("@op//lxd", "lxd")

OWNER = "user.drun-lab"
REGIONS = ["a", "b", "c"]
SNAPSHOT = "baseline"

def lab_params(**more):
    """The parameters of the lab's courses: lab.sh passes those of lab.env."""
    return params(
        project = param.string(default = "drun-lab"),
        network = param.string(default = "drun-lab"),
        subnet = param.string(default = "10.249.0"),  # the first three parts of LAB_SUBNET
        pool = param.string(default = "drun-lab"),
        pool_driver = param.string(default = "dir"),
        pool_size = param.string(default = "60GiB"),
        storage = param.string(default = ""),  # the pool's directory; empty: where LXD keeps its own
        image = param.string(default = "ubuntu:24.04"),
        cpus = param.string(default = "8"),
        memory = param.string(default = "10GiB"),
        disk = param.string(default = "60GiB"),
        lxd_host = param.int(default = 20),
        inner_channel = param.string(default = "5.21/stable"),
        inner_port = param.int(default = 8400),  # the inner LXD's HTTPS listener on the lab VM's address
        region_prefix = param.string(default = "10.70"),
        node_memory = param.string(default = "1GiB"),
        pg_memory = param.string(default = "1GiB"),
        voters = param.string(default = "drun-a1 drun-a2 drun-b1 drun-b2 drun-c1"),
        spare = param.string(default = "drun-x"),
        **more
    )

def region_num(x):
    return REGIONS.index(x) + 1

def vm_ip(p):
    return "%s.%d" % (p.subnet, p.lxd_host)

def region_gateway(p, x):
    return "%s.%d.1" % (p.region_prefix, region_num(x))

def region(name):
    """An inner instance's region: pg-X and drun-X1 in X, the spare drun-x in c."""
    if name == "drun-x":
        return "c"
    return name.partition("-")[2][0]

def inner_ip(p, name):
    """pg-X .10, drun-X1 .31, drun-X2 .32, drun-x (the spare, region c) .39."""
    if name == "drun-x":
        host = 39
    elif name.startswith("pg-"):
        host = 10
    else:
        host = 30 + int(name[-1])
    return "%s.%d.%d" % (p.region_prefix, region_num(region(name)), host)

def outer(p):
    """The host's LXD, in the lab's project."""
    return lxd.connect(project = p.project, owner = OWNER)

def inner(p):
    """The LXD of the lab VM, over HTTPS: the client certificate lab.sh made,
    the server certificate up.star read. No owner: all of it is the lab's."""
    return lxd.connect(url = "https://%s:%d" % (vm_ip(p), p.inner_port),
                       client_cert = secret("file:.state/inner-client.crt"),
                       client_key = secret("file:.state/inner-client.key"),
                       server_cert = secret("file:.state/inner-server.crt"))

def container(il, p, name, memory):
    """An inner container in its region, at its address, with the user
    deploy, running, cloud-init done."""
    x = region(name)
    key = local.read(src = ".state/id_ed25519.pub").out.content.strip()
    lxd.instance(il, name = name, image = p.image, state = "running", profiles = ["region-" + x],
        config = {
            "limits.memory": memory,
            "boot.autostart": "true",
            "cloud-init.user-data": template.render(local.read(src = "templates/ct-user-data.yaml").out.content, key = key),
        },
        devices = {"eth0": {"type": "nic", "network": "region-" + x, "name": "eth0", "ipv4.address": inner_ip(p, name)}})
    cloud_init_done(il, name)

def host_key(lx, name):
    return lxd.file_get(lx, instance = name, path = "/etc/ssh/ssh_host_ed25519_key.pub").out.content

def vm_host(lp, p):
    """The lab VM, by SSH, as deploy."""
    return host("lxd", address = vm_ip(p), user = "deploy", become = "sudo", host_key = host_key(lp, "lxd"))

def ct_host(il, p, vm, name):
    """An inner container, by SSH through the lab VM, as deploy."""
    return host(name, address = inner_ip(p, name), user = "deploy", become = "sudo", host_key = host_key(il, name), jump = vm)

def cloud_init_done(lx, name):
    """Waits for cloud-init in an instance; 2 is done, with warnings."""
    r = lxd.exec_query(lx, instance = name, argv = ["cloud-init", "status", "--wait"]).out
    if r.rc not in (0, 2):
        fail("%s: cloud-init status --wait exited %d: %s (lab.sh ssh %s)" % (name, r.rc, r.stdout.strip(), name))

def running(lx, name):
    return json.decode(lxd.info(lx, kind = "instance", name = name).out.json).get("status") == "Running"

def inner_names(il):
    return [i["name"] for i in json.decode(lxd.query(il, path = "/1.0/instances?recursion=1").out.json)]
