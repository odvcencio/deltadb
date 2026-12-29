"""Test voter changes on real disk-backed servers in a private loopback cluster."""
import argparse
import contextlib
import os
from pathlib import Path
import subprocess
import tempfile
import time

from e2e_live_test import NodeProc, RespClient
from live_catchup_test import reserve_ports, check_info


def mask(ids):
    return sum(1 << (i-1) for i in ids)


def names(ids):
    return ",".join(str(i) for i in sorted(ids))


def until(probe, seconds=18):
    deadline = time.monotonic()+seconds
    while True:
        result = probe()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out waiting for {probe}")
        time.sleep(.035)


class Cluster:
    def __init__(self, binary, root):
        self.binary = binary
        self.root = Path(root)
        self.ports = reserve_ports(15)
        self.nodes = {}
        self.ids = set(range(1, 6))
        self.password = os.urandom(16).hex()

    def start(self, i):
        pos = 3*(i-1)
        peers = [self.ports[3*j-1] for j in sorted(self.ids-{i})]
        self.nodes[i] = NodeProc(self.binary, str(self.root / f"data{i}"),
                                 *self.ports[pos:pos+3], i, peers,
                                 extra=("--password", self.password, "--raft-voters", "1,2,3",
                                        "--raft-batch", "4"),
                                 log_path=self.root / f"server{i}.log")

    def stop(self, ids):
        for i in list(ids):
            self.nodes.pop(i).kill()

    @contextlib.contextmanager
    def client(self, i):
        with contextlib.closing(RespClient(self.nodes[i].resp_port)) as c:
            assert c.cmd("AUTH", self.password) == "OK"
            yield c

    def states(self):
        result = {}
        for i in self.nodes:
            with self.client(i) as c:
                result[i] = c.info()
                check_info(result[i])
        return result

    def show(self):
        print({i: (s["term"], s["leader"], s["published_lsn"], s["durable_lsn"],
                   s["raft_voters"], s["raft_next_voters"], s["raft_effective_lsn"])
               for i, s in self.states().items()})

    def stable(self, voters, after=0):
        def ready():
            states = self.states()
            leaders = [i for i, s in states.items() if i == s["leader"]]
            if len(leaders) != 1 or leaders[0] not in voters:
                return None
            first = states[leaders[0]]
            for s in states.values():
                if (s["leader"] != leaders[0] or s["term"] != first["term"] or
                        s["raft_voters"] != mask(voters) or s["raft_next_voters"] or
                        s["raft_config_lsn"] != first["raft_config_lsn"] or
                        s["raft_effective_lsn"] != first["raft_config_lsn"] or
                        s["published_lsn"] < after or s["published_lsn"] != first["durable_lsn"]):
                    return None
            return leaders[0], first
        return until(ready)

    def propose(self, leader, index, voters):
        with self.client(leader) as c:
            return c.cmd("RAFT.VOTERS", str(index), names(voters))

    def blocked(self, leader, state, target):
        reply = self.propose(leader, state["raft_config_lsn"], target)
        assert isinstance(reply, tuple) and "no quorum" in reply[1], reply
        before = state["published_lsn"]
        time.sleep(.24)
        with self.client(leader) as c:
            current = c.info()
            assert current["published_lsn"] == before, current
            assert current["raft_effective_lsn"] == before+1, current
            assert current["raft_config_lsn"] == state["raft_config_lsn"], current
            assert c.cmd("SET", "blocked", "wrong")[0] == "ERR"
        assert self.propose(leader, state["raft_config_lsn"], target)[0] == "ERR"

    def run(self, rounds):
        initial = {1, 2, 3}
        for i in sorted(self.ids):
            self.start(i)
        leader, _ = self.stable(initial)
        with contextlib.closing(RespClient(self.nodes[leader].resp_port)) as c:
            denied = c.cmd("RAFT.VOTERS", "0", "4,5")
            assert denied[0] == "ERR" and "NOAUTH" in denied[1], denied
        learner_denied = self.propose(4, 0, {4, 5})
        assert learner_denied[0] == "ERR" and "READONLY" in learner_denied[1], learner_denied
        with self.client(leader) as c:
            for i in range(24):
                assert c.cmd("SET", f"saved{i}", str(i)) == "OK"
            for bad in ("", "0", "1,1", "6", "1,", "1,2,3"):
                assert c.cmd("RAFT.VOTERS", "0", bad)[0] == "ERR"
        leader, state = self.stable(initial, 24)
        target = {leader, 4, 5}
        self.stop({4, 5})
        self.blocked(leader, state, target)
        # Restart the old electorate with the joint entry still pending.
        # An election using only that electorate must not succeed.
        self.stop(self.nodes)
        for i in sorted(initial):
            self.start(i)
        time.sleep(1.1)
        for i, s in self.states().items():
            assert s["leader"] != i and s["published_lsn"] == 24, s
        print("old majority alone blocked, including after restart")
        for i in (4, 5):
            self.start(i)
        leader, state = self.stable(target, 26)
        assert self.propose(leader, 0, initial)[0] == "ERR"
        # Keep a majority of only the requested new electorate.
        second = (self.ids-target) | {leader}
        lost = target-{leader}
        self.stop(lost)
        self.blocked(leader, state, second)
        print("new majority alone blocked")
        for i in sorted(lost):
            self.start(i)
        leader, state = self.stable(second, state["published_lsn"]+2)
        current = second
        for turn in range(rounds):
            # Demote the serving leader, including disjoint transitions
            # between two- and three-voter configurations.
            new = self.ids-current
            old_term = state["term"]
            reply = self.propose(leader, state["raft_config_lsn"], new)
            assert reply == "OK", reply
            leader, state = self.stable(new, state["published_lsn"]+2)
            assert state["term"] > old_term
            with self.client(leader) as c:
                assert c.cmd("SET", f"epoch{turn}", str(turn)) == "OK"
            current = new
            leader, state = self.stable(current, state["published_lsn"]+1)
        learner = min(self.ids-current)
        self.stop({learner})
        with self.client(leader) as c:
            assert c.cmd("SET", "checkpoint", "ok") == "OK"
            assert c.cmd("SAVE") == "OK"
            base = c.info()["base_lsn"]
            for i in range(20):
                assert c.cmd("SET", f"tail{i}", str(i)) == "OK"
        self.start(learner)
        leader, state = self.stable(current, base+20)
        assert self.states()[learner]["base_lsn"] == base
        self.stop(self.nodes)
        # A restart cannot drop voter mode or change its bootstrap mask.
        data = str(self.root / "data1")
        peers = ["--peers", ",".join(f"127.0.0.1:{self.ports[3*i-1]}" for i in (2, 3, 4, 5))]
        original = {p: p.read_bytes() for p in Path(data).iterdir() if p.is_file()}
        for options in ([], peers, peers+["--raft-voters", "1,2,4"],
                        peers+["--raft-id", "2", "--raft-voters", "1,2,3"],
                        ["--peers", "127.0.0.1:1", "--raft-voters", "1"]):
            result = subprocess.run([self.binary, "--data", data, "--raft-id", "1", *options],
                                    timeout=4, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            assert result.returncode == 1, result
            assert original == {p: p.read_bytes() for p in Path(data).iterdir() if p.is_file()}
        print("unauthenticated and learner changes refused, five restart mismatches left disks intact")
        for i in sorted(self.ids):
            self.start(i)
        self.stable(current, base+20)
        for i in self.nodes:
            with self.client(i) as c:
                assert c.cmd("GET", "blocked") is None
                assert c.cmd("GET", "checkpoint") == "ok"
                for prefix, count in (("saved", 24), ("epoch", rounds), ("tail", 20)):
                    for j in range(count):
                        assert c.cmd("GET", f"{prefix}{j}") == str(j)
        print("joint consensus passed", rounds+2, "changes,", rounds, "leader removals,",
              45+rounds, "keys per replica after snapshot and full restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary")
    parser.add_argument("--rounds", type=int, default=4)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as root:
        cluster = Cluster(args.binary, root)
        try:
            cluster.run(args.rounds)
        except Exception:
            with contextlib.suppress(OSError, EOFError):
                cluster.show()
            for log in Path(root).glob("*.log"):
                print(log.name, log.read_text()[-240:])
            raise
        finally:
            cluster.stop(cluster.nodes)
