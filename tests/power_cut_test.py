"""Boot three native servers in a disposable guest. No host mounts or service changes."""
import argparse
import contextlib
import gzip
import os
from pathlib import Path
import secrets
import stat
import subprocess
import tempfile
import time

from e2e_live_test import RespClient
from live_catchup_test import reserve_ports, check_info


def initrd(path, busybox, binary, password):
    # Linux newc archive. BusyBox init runs the applets directly.
    data = bytearray()

    def put(name, mode, contents=b"", major=0, minor=0):
        filename = name.encode()+b"\0"
        fields = (len(data)+1, mode, 0, 0, 1, 0, len(contents), 0, 0,
                  major, minor, len(filename), 0)
        data.extend(b"070701"+"".join(f"{n:08x}" for n in fields).encode()+filename)
        data.extend(bytes(-len(data) % 4))
        data.extend(contents)
        data.extend(bytes(-len(data) % 4))

    for name in ("bin", "data", "dev", "proc", "sys", "etc", "tmp"):
        put(name, stat.S_IFDIR | 0o755)
    put("dev/console", stat.S_IFCHR | 0o600, major=5, minor=1)
    put("dev/null", stat.S_IFCHR | 0o666, major=1, minor=3)
    put("bin/busybox", stat.S_IFREG | 0o755, busybox.read_bytes())
    put("bin/deltadbd", stat.S_IFREG | 0o755, binary.read_bytes())
    put("init", stat.S_IFLNK | 0o777, b"/bin/busybox")
    setup = ["mount -t devtmpfs devtmpfs /dev", "mount -t proc proc /proc",
             "mount -t sysfs sysfs /sys", "ip link set lo up", "ip link set eth0 up",
             "ip addr add 10.0.2.15/24 dev eth0", "mount -t ext4 /dev/vda /data"]
    lines = ["::sysinit:/bin/busybox "+cmd for cmd in setup]
    for i in (1, 2, 3):
        peers = ",".join(f"127.0.0.1:730{j}" for j in (1, 2, 3) if j != i)
        lines.append(f"::once:/bin/deltadbd --data /data/n{i} --raft-id {i} --peers {peers} "
                     f"--raft 127.0.0.1:730{i} --pg 127.0.0.1:530{i} --resp 0.0.0.0:630{i} "
                     f"--raft-voters 1,2,3 --password {password}")
    put("etc/inittab", stat.S_IFREG | 0o600, ("\n".join(lines)+"\n").encode())
    put("TRAILER!!!", 0)
    path.write_bytes(gzip.compress(data, mtime=0))


def stop(proc):
    if proc.poll() is None:
        proc.kill()
    proc.wait(timeout=10)


@contextlib.contextmanager
def client(port, password, timeout=5):
    with contextlib.closing(RespClient(port, timeout=timeout)) as c:
        assert c.cmd("AUTH", password) == "OK"
        yield c


def synchronized(ports, after, password):
    states = []
    for p in ports:
        with client(p, password, 3) as c:
            state = c.info()
            check_info(state)
            states.append(state)
    leader = states[0]["leader"]
    if not 1 <= leader <= 3:
        return None
    first = states[leader-1]
    if all(s["published_lsn"] == s["durable_lsn"] == first["published_lsn"] >= after
           and s["leader"] == leader and s["term"] == first["term"]
           and s["raft_voters"] == first["raft_voters"] and s["raft_next_voters"] == 0
           and s["raft_config_lsn"] == s["raft_effective_lsn"] == first["raft_config_lsn"]
           for s in states):
        assert first["raft_voters"] & (1 << (leader-1))
        return ports[leader-1], first
    return None


def guest(args, root, boot, known, previous, password, final):
    disk_port, *ports = reserve_ports(4)
    forwards = "".join(f",hostfwd=tcp:127.0.0.1:{port}-:630{i}" for i, port in enumerate(ports, 1))
    qcmd = ["qemu-system-x86_64", "-nodefaults", "-no-reboot", "-display", "none",
            "-accel", "tcg", "-cpu", "max", "-smp", "2", "-m", "896M",
            "-kernel", str(args.kernel), "-initrd", str(root/"initrd"),
            "-append", "console=ttyS0 quiet panic=-1 random.trust_cpu=on",
            "-serial", "stdio", "-netdev", "user,id=n,restrict=on"+forwards,
            "-device", "virtio-net-pci,netdev=n", "-drive",
            f"file=nbd:127.0.0.1:{disk_port},format=raw,if=virtio,cache=writeback"]
    log = root/f"serial{boot}"
    with contextlib.ExitStack() as stack:
        disk = subprocess.Popen([args.disk, f"127.0.0.1:{disk_port}"], cwd=root,
                                stdout=subprocess.PIPE, text=True)
        stack.callback(stop, disk)
        assert disk.stdout.readline().strip() == "POWER_DISK_READY"
        output = stack.enter_context(log.open("wb"))
        vm = subprocess.Popen(qcmd, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT)
        stack.callback(stop, vm)
        try:
            def wait(after):
                deadline = time.monotonic()+100
                while vm.poll() is None and disk.poll() is None and time.monotonic() < deadline:
                    try:
                        leader = synchronized(ports, after, password)
                        if leader:
                            return leader
                    except (OSError, EOFError):
                        pass
                    time.sleep(.15)
                raise RuntimeError("guest did not converge")

            leader, state = wait(len(known))
            possible = previous["voters"]
            assert state["raft_voters"] in possible, (state, possible)
            assert state["raft_config_lsn"] >= previous["config"]
            assert state["published_lsn"] >= previous["published"]
            assert "mount: mounting" not in log.read_text(errors="replace")
            uncertain = []
            for p in ports:
                with client(p, password) as c:
                    for k, v in known.items():
                        assert c.cmd("GET", k) == v, (boot, k)
                    for lost in previous["absent"]:
                        assert c.cmd("GET", lost) is None
                    if previous["key"]:
                        uncertain.append(c.cmd("GET", previous["key"]))
            if uncertain:
                # A crash before a client sees OK can still leave a committed entry.
                assert len(set(uncertain)) == 1 and uncertain[0] in (None, "pending")
                if uncertain[0] is None:
                    previous["absent"].add(previous["key"])
                else:
                    known[previous["key"]] = "pending"
            previous["key"] = None
            print("guest", boot, "all three nodes agree on", len(known), "keys, voters",
                  state["raft_voters"], "configuration index", state["raft_config_lsn"])
            if final:
                return
            with client(leader, password, 15) as c:
                for j in range(4):
                    k, v = f"round{boot}-{j}", secrets.token_hex(6)
                    assert c.cmd("SET", k, v) == "OK"
                    known[k] = v
                    if j == 2:
                        assert c.cmd("SAVE") == "OK"
                _, state = wait(c.info()["published_lsn"])
                voters = state["raft_voters"]
                previous.update(voters={voters}, config=state["raft_config_lsn"],
                                published=state["published_lsn"])
                if boot % 2:
                    target = 3 if voters == 7 else 7
                    previous["voters"].add(target)
                    command = ("RAFT.VOTERS", str(state["raft_config_lsn"]),
                               "1,2" if target == 3 else "1,2,3")
                else:
                    previous["key"] = f"inflight{boot}"
                    command = ("SET", previous["key"], "pending")
                # Pair each fault point with both operations. Alternating
                # operations and indexing by boot alone misses half the cuts.
                skip = (boot // 2) % 7
                after_ok = skip == 6
                if not after_ok:
                    (root/"arm").write_bytes(bytes(skip))
                    (root/"arm").rename(root/"power.cut")
                reply = None
                try:
                    reply = c.cmd(*command)
                except (OSError, EOFError):
                    pass
                if after_ok:
                    assert reply == "OK", (command[0], reply)
                    # Drop the write-back cache immediately after the
                    # client reply, without waiting for a new disk request.
                    assert disk.poll() is None
                    stop(disk)
                    stop(vm)
                if reply == "OK":
                    previous["published"] += 1
                    if boot % 2:
                        previous["voters"] = {target}
                        previous["config"] += 2
                    else:
                        known[previous["key"]] = "pending"
                        previous["key"] = None
                if after_ok:
                    print(command[0], "POWER_CUT after client OK")
                    return
                if skip == 0:
                    assert reply != "OK", "acknowledged a volatile write"
                    if boot % 2:
                        previous["voters"] = {voters}
                    else:
                        previous["absent"].add(previous["key"])
                        previous["key"] = None
                assert disk.wait(timeout=10) == 0
                stop(vm)
                cut = disk.stdout.read().strip()
                assert "POWER_CUT" in cut and "flushes=0 " not in cut, cut
                assert f"skipped={skip} " in cut, cut
                print(command[0], cut, "client OK", reply == "OK")
                (root/"power.cut").unlink()
        except Exception:
            print(log.read_text(errors="replace")[-1800:])
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("disk", type=Path)
    parser.add_argument("kernel", type=Path)
    parser.add_argument("--busybox", type=Path, default=Path("/usr/bin/busybox"))
    parser.add_argument("--cuts", type=int, default=14)
    args = parser.parse_args()
    args.disk = args.disk.resolve()
    if args.cuts < 1:
        parser.error("at least one power cut required")
    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        secret = secrets.token_hex(16)
        initrd(directory/"initrd", args.busybox, args.binary, secret)
        subprocess.run(["mkfs.ext4", "-q", "-F", "-b", "1024", "-E", "lazy_itable_init=0,lazy_journal_init=0",
                        str(directory/"power.img"), "65536"], check=True)
        assert (directory/"power.img").stat().st_size == 67108864
        keys = {}
        prior = dict(voters={7}, config=0, published=0, key=None, absent=set())
        for cycle in range(args.cuts+1):
            guest(args, directory, cycle, keys, prior, secret, cycle == args.cuts)
