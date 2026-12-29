"""Recovery after a crash, at the end of a max-throughput case, on its filled store.

K1 kills the store's server process on one storage host with SIGKILL and starts
it again at once with the same command; for distributed TideHunter that is one
owner. K2 kills the application process with SIGKILL and starts it again; for
distributed TideHunter it holds the index. Neither is a power failure: the page
cache of every host stays.

The application is `kv-research --restart-load`: a constant load of versioned
values that logs every acknowledged write. Its keys are keys of the fill, each
written at most once while the run lasts, so a lost write shows as the fill's
value. Afterwards `--restart-verify` reads every key with a write acknowledged
since 60 s before the kill. A failure here is recorded and does not fail the
case: its cells were checked before.
"""
import json
import math
import os
import shutil
import subprocess
import time
from pathlib import Path

import store_trial

# Garnet without `--recover` takes writes again and has lost its keys: once it
# has done so this long after the kill, waiting longer shows nothing.
GONE_AFTER_SECONDS = 180
DEFAULTS = {
    "write_rate": 10_000, "read_rate": 7_000, "probe_rate": 3_000, "probe_keys": 300,
    "pre_seconds": 75,
    # The least and the most that is watched after a kill. A cluster declares a
    # node failed after 15 s.
    "least_after_seconds": 45, "recover_limit_seconds": 900,
    # A server that serves again while the writes stay below the rate is given
    # this long; then the application is started again, and that is reported.
    "client_grace_seconds": 60,
    "since_before_kill_seconds": 60,
    "call_timeout_ms": 5_000,
    "gone_after_seconds": GONE_AFTER_SECONDS,
    # Every Nth write of K2, whose kill should lose nothing, is logged as
    # acknowledged but not sent: the check must find exactly these.
    "drop_every": 0,
    # A test whose check fails by this setting, to rehearse what follows a
    # failed test.
    "fail_check_of": "",
    # Garnet loads its files only with `--recover`, which the matrix's command
    # does not have.
    "garnet_recover": False,
    # K1 this often instead of K1 and K2 once, to count what a kill loses; only
    # a rehearsal sets it. 0: the two tests.
    "kills": 0,
    # The same for K2, the kill of the application.
    "application_kills": 0,
}
# Of the rate before the kill.
RECOVERED = 0.9
# A wider window averages a short outage of one server's share away: 2 s of
# a third of the calls failing are under 90% only in a window of 2 or 3 s.
WINDOW_SECONDS = 2
# The rates are back once every window has been at them this long.
STABLE_SECONDS = 15
# Runs of the application per test, each with keys of its own.
INCARNATIONS = 2
SERVER = 0
OPEN_LIMIT_SECONDS = 900
STOP_SECONDS = 40
VERIFY_LIMIT_SECONDS = 1200
MIGRATION_LIMIT_SECONDS = 600
# Stores whose servers form a cluster: their verify client needs every link.
CLUSTER_KINDS = ("aerospike", "garnet", "valkey", "kvrocks")
TESTS = ("k1-server", "k2-application")
# A test is not started with less left of the fleet's time, and stops watching
# while the case can still end in order.
TEST_SECONDS = 1200
END_MARGIN_SECONDS = 600


def extra_seconds(job):
    """What the two tests may take, added to the case's limit."""
    chosen = settings(job)
    return 2 * (chosen["pre_seconds"] + chosen["recover_limit_seconds"]) + 900


def settings(job):
    found = job["restart_test"] if isinstance(job["restart_test"], dict) else {}
    if set(found) - set(DEFAULTS):
        raise ValueError(f"unknown settings of the recovery test: {sorted(set(found) - set(DEFAULTS))}")
    if set(found) - {"garnet_recover", "drop_every", "recover_limit_seconds"} and "test_limits" not in job:
        raise ValueError("only a rehearsal changes the recovery test")
    return {**DEFAULTS, **found}


def key_ranges(keys, test, probe_keys):
    """The ids test number `test` writes, one part per run of the application,
    and the probe keys, which no test writes."""
    written = keys * 9 // 20
    low = test * written
    part = written // INCARNATIONS
    probe_low = 2 * written
    return ([(low + run * part, low + (run + 1) * part) for run in range(INCARNATIONS)],
            (probe_low, min(keys, probe_low + probe_keys)))


def backend(job, options, revision, directory, call_timeout_ms):
    """The backend of the case's client, as its cells had it. Calls to a dead
    server end sooner than in the matrix, so that they do not pile up."""
    # The hosts run `restart_kill` of this module and need none of this.
    import store_trial_case
    reopened = store_trial_case.requeued_options(options, directory, None)
    found = store_trial_case.client_config(job, reopened, revision, 3600)["backend"]
    kind = store_trial.STORES[job["store"]]["kind"]
    if kind not in ("tidehunter", "single"):
        found["options"] = {**found["options"], "request_timeout_ms": call_timeout_ms}
    if kind in ("kvrocks", "garnet"):
        # The asynchronous client: a call on a dead server holds no connection
        # of the others.
        found["options"]["calls_on_caller_thread"] = False
    return found


def lines(path):
    """The whole lines of a JSON-lines file; a line cut by a kill is left out."""
    if not path.is_file():
        return []
    found = []
    for line in path.read_text(errors="replace").split("\n")[:-1]:
        try:
            found.append(json.loads(line))
        except ValueError:
            continue
    return found


def rate(timeline, field, start, end):
    """Calls per second of `field` in (start, end]. A line holds the calls of the
    `seconds` before its time; a part of them falls in the range in proportion.
    A time without a line, as of a dead application, counts as no call."""
    total = 0.0
    for row in timeline:
        overlap = min(end, row["t"]) - max(start, row["t"] - row["seconds"])
        if overlap > 0:
            total += row[field] * overlap / row["seconds"]
    return total / (end - start)


def analyze(timeline, events, t_kill, client_killed):
    """What one test gave, from the application's logs and the kill time.

    `first_read_s`: after a server kill, the first good read of a probe key
    whose reads had failed; after an application kill, the first good read of
    the new application. `failed_reads_back_s`: the time by which every probe
    key that failed was read again. `rates_recovered_s`: the start of the first
    `STABLE_SECONDS` in which every window has reads and writes at 90% of the
    rate before the kill. `rates_fell_again`: a later window was below."""
    last = max((row["t"] for row in timeline if row["t"] <= t_kill - 0.5), default=None)
    pre = {field: 0.0 for field in ("reads_ok", "writes_ok")}
    if last is not None:
        first_line = next(row for row in timeline if row["t"] > last - 30)
        start = first_line["t"] - first_line["seconds"]
        pre = {field: rate(timeline, field, start, last) for field in pre}
    end = timeline[-1]["t"] if timeline else t_kill
    # A read that began just before the kill and failed after it counts too.
    failed = {event["probe"] for event in events
              if "down" in event and event["down"] >= t_kill - 1}
    # Per failed key, its first good read after the kill that no later failure
    # followed.
    back = {}
    for event in sorted(events, key=lambda event: event.get("up", event.get("down", 0))):
        if event.get("probe") in failed:
            if event.get("up", 0) > t_kill:
                back.setdefault(event["probe"], event["up"])
            elif event.get("down", 0) >= t_kill - 1:
                back.pop(event["probe"], None)
    if client_killed:
        first = min((event["first_read"] for event in events
                     if event.get("first_read", 0) > t_kill), default=None)
    else:
        first = min((event["up"] for event in events
                     if event.get("up", 0) > t_kill and event["probe"] in failed), default=None)
    recovered, fell_again = None, False
    if pre["reads_ok"] and pre["writes_ok"]:
        since = None
        start = math.ceil(t_kill)
        while start + WINDOW_SECONDS <= end:
            good = all(rate(timeline, field, start, start + WINDOW_SECONDS) >= RECOVERED * pre[field]
                       for field in pre)
            if not good:
                since = None
                fell_again = recovered is not None
            elif since is None:
                since = start
            if (recovered is None and since is not None
                    and start + WINDOW_SECONDS - since >= STABLE_SECONDS):
                recovered = since
            start += 1
    until = first if first is not None else end
    meanwhile = None
    if until - t_kill >= 2:
        # The first second still holds calls of before the kill.
        meanwhile = {"seconds": round(until - t_kill - 1, 1),
                     **{f"{field}_per_s": round(rate(timeline, field, t_kill + 1, until), 1)
                        for field in ("reads_ok", "reads_failed", "writes_ok", "writes_failed")}}
    return {
        "probe_keys_still_unreadable": len(failed) - len(back),
        "reads_per_s_before": round(pre["reads_ok"], 1),
        "writes_per_s_before": round(pre["writes_ok"], 1),
        "first_read_s": None if first is None else round(first - t_kill, 2),
        "failed_reads_back_s": (round(max(back.values()) - t_kill, 2)
                                if failed and len(back) == len(failed) else None),
        "rates_recovered_s": None if recovered is None else round(recovered - t_kill, 1),
        "rates_fell_again": fell_again,
        "probe_keys_with_failed_reads": len(failed),
        "meanwhile": meanwhile,
        "not_sent": sum(row["not_sent"] for row in timeline if row["t"] > t_kill),
    }


def finished(found, t_kill, now, least_after_seconds):
    """Whether a test has seen enough: the rates are back, stayed for some
    windows, and the least time after the kill has passed."""
    return (found["rates_recovered_s"] is not None
            # A client that retries until the server is back fails no read.
            and (found["first_read_s"] is not None or not found["probe_keys_with_failed_reads"])
            and now - t_kill >= least_after_seconds)


def repeated_turns(chosen):
    """Whether the tests are turns of one kind of kill, each with its own directory."""
    return bool(chosen["kills"] or chosen["application_kills"])


class Application:
    """One run of the load, killable, with its plan and output in `directory`."""

    def __init__(self, test, directory, number):
        self.test, self.directory, self.number = test, directory, number
        plan = directory / f"plan-{number}.json"
        plan.write_text(json.dumps(test.plan(number), indent=1))
        self.log = directory / f"application-{number}.log"
        with self.log.open("w") as log:
            self.process = subprocess.Popen(
                [*test.launch(f"{number}"), test.binary, "--restart-load", str(plan), str(directory)],
                stdin=subprocess.PIPE, stdout=log, stderr=subprocess.STDOUT,
                env=test.environment, text=True)
        self.started = time.time()

    def ready(self):
        return self.log.is_file() and "restart-load ready" in self.log.read_text(errors="replace")

    def alive(self):
        return self.process.poll() is None

    def kill(self):
        if self.alive():
            self.process.kill()
        self.process.wait(timeout=60)

    def stop(self):
        """Ask it to end its calls and close the store; kill it if it does not.
        Returns whether it ended by itself with success."""
        if self.alive():
            try:
                self.process.stdin.write("stop\n")
                self.process.stdin.close()
            except (BrokenPipeError, OSError):
                pass
            try:
                self.process.wait(timeout=STOP_SECONDS)
            except subprocess.TimeoutExpired:
                self.kill()
                return False
        return self.process.returncode == 0

    def tail(self):
        return self.log.read_text(errors="replace")[-2000:] if self.log.is_file() else ""


class Test:
    def __init__(self, controller, job, hosts, options, directory, api_module, number, turn=None):
        self.controller, self.job, self.hosts = controller, job, hosts
        self.settings = settings(job)
        self.kind = store_trial.STORES[job["store"]]["kind"]
        self.number, self.name = number, TESTS[number]
        # A repeated test has its own directory and versions above the turn
        # before, or a lost write would read as the same version.
        self.turn = number if turn is None else turn
        self.directory = directory / (self.name if turn is None else f"{self.name}-{turn:02d}")
        self.directory.mkdir(parents=True)
        self.binary = str(controller.config["binary"])
        self.environment = api_module.environment(controller.config)
        self.backend = backend(job, options, controller.config["source_revision"], self.directory,
                               self.settings["call_timeout_ms"])
        self.ranges, self.probes = key_ranges(job["keys"], number, self.settings["probe_keys"])
        self.unit_number = 0
        self.record = {"test": self.name, "notes": []}

    def note(self, text):
        self.record["notes"].append(f"{time.time():.1f} {text}")
        print(f"store-trial {self.job['case_id']}: restart {self.name}: {text}", flush=True)

    def plan(self, run):
        # A rehearsal's few keys are written again rather than the rate lowered;
        # the check holds either way, but a later write then hides an earlier
        # one's loss.
        return {"backend": self.backend, "key_namespace_hex": self.job["key_namespace_hex"],
                "seed": 1775, "value_size": self.job["value_size"], "keys": self.job["keys"],
                "write_ids": list(self.ranges[run % INCARNATIONS]),
                "probe_ids": list(self.probes),
                "epoch": 16 * self.turn + run + 1, "write_rate": self.settings["write_rate"],
                "read_rate": self.settings["read_rate"], "probe_rate": self.settings["probe_rate"],
                "drop_every": self.settings["drop_every"] if self.number == 1 else 0}

    def launch(self, run):
        """The prefix of the application's command: TideHunter's holds the index
        and runs in the client's memory limit."""
        if self.kind not in ("tidehunter", "single") or self.controller.local_mode is not None:
            return []
        if self.job.get("normal_memory"):
            limit_mib = self.job["coordinator_memory_mib"]
        else:
            found = self.hosts.call(-1, "writes_memory")
            if "limit_mib" not in found:
                raise RuntimeError("the client's memory limit is not known")
            limit_mib = found["limit_mib"]
        self.unit_number += 1
        return ["systemd-run", "--scope", "--quiet", "--collect",
                f"--unit=th-restart-{self.job['case_id']}-{self.name}-{run}-{self.unit_number}",
                "--property", f"MemoryMax={limit_mib}M", "--property", "MemorySwapMax=0"]

    def tick(self):
        if (self.controller.root / "campaign-stop").is_file():
            raise RuntimeError("campaign stop requested by the operator")
        self.controller.guard()

    def open_application(self, run):
        """Start the application until it has opened the store. An open may be
        refused while a server or the earlier client's leases are still there."""
        deadline = time.monotonic() + OPEN_LIMIT_SECONDS
        refused = 0
        while True:
            # After a kill the time counts, and no other store has this step:
            # compact then only when the store refused the open.
            if "kill" not in self.record or refused:
                self.compact()
            application = Application(self, self.directory, run)
            while application.alive() and not application.ready():
                self.tick()
                if time.monotonic() >= deadline:
                    application.kill()
                    raise RuntimeError(f"the application did not open the store: {application.tail()}")
                time.sleep(0.2)
            opened = {"run": run, "started": round(application.started, 3),
                      "seconds": round(time.time() - application.started, 2),
                      "ok": application.ready()}
            self.record.setdefault("opens", []).append(opened)
            if application.ready():
                if refused:
                    self.note(f"the store refused {refused} opens")
                return application
            refused += 1
            opened["error"] = application.tail()[-600:]
            application.log.rename(application.log.with_name(f"application-{run}-refused-{refused}.log"))
            # Before a kill nothing explains a refusal that stays.
            if time.monotonic() >= deadline or (refused >= 3 and "kill" not in self.record):
                raise RuntimeError(f"the application did not open the store: {application.tail()}")
            time.sleep(1)

    def compact(self):
        """TideHunter's queue pairs need contiguous memory on the owners, as
        before each session of the case."""
        if self.kind != "tidehunter":
            return
        started = time.monotonic()
        self.hosts.servers_call("compact")
        if "kill" in self.record:
            spent = round(time.monotonic() - started, 1)
            self.record["compaction_after_kill_s"] = round(
                self.record.get("compaction_after_kill_s", 0) + spent, 1)

    def observe(self):
        return lines(self.directory / "timeline.jsonl"), lines(self.directory / "events.jsonl")

    def kill_server(self):
        """K1. Returns what the host action saw."""
        if self.kind == "tidehunter":
            return restart_owner(self.controller, self.job, self.hosts, SERVER)
        extra = {}
        if self.job["store"] == "garnet" and self.settings["garnet_recover"]:
            extra["recover"] = True
        return self.hosts.call(SERVER, "restart_kill", timeout=600, **extra)

    def await_cluster(self, t_kill):
        """A returned server answers before it is a member again: the verify
        client connects only when every server sees every other with its link
        up, and Aerospike moves partitions back before what a key holds is
        settled. The time until then is recovery time, within the recovery
        limit (Aerospike's migration within its own)."""
        limit = (MIGRATION_LIMIT_SECONDS if self.kind == "aerospike"
                 else max(60, t_kill + self.settings["recover_limit_seconds"] - time.time()))
        deadline = time.monotonic() + limit
        while True:
            self.tick()
            try:
                self.hosts.call(-1, "cluster", timeout=300)
            except RuntimeError as error:
                if time.monotonic() >= deadline:
                    self.note(f"checked although the cluster is not settled: {error}"[:300])
                    return
                continue
            self.record["cluster_settled_s"] = round(time.time() - t_kill, 1)
            return

    def run(self):
        application = None
        try:
            run = 0
            application = self.open_application(run)
            warm_until = time.monotonic() + self.settings["pre_seconds"]
            while time.monotonic() < warm_until:
                self.tick()
                if not application.alive():
                    raise RuntimeError(f"the application ended before the kill: {application.tail()}")
                time.sleep(1)
            client_killed = self.number == 1
            if client_killed:
                t_kill = time.time()
                application.kill()
                self.record["kill"] = {"t_kill": t_kill, "target": "application"}
                self.note("application killed")
                run += 1
                application = self.open_application(run)
            else:
                self.record["kill"] = self.kill_server()
                t_kill = self.record["kill"]["t_kill"]
                self.note("server process killed and started again")
            run = self.watch(application, run, t_kill, client_killed)
            application = self.application
            self.record["application_closed_cleanly"] = application.stop()
            timeline, events = self.observe()
            self.record.update(analyze(timeline, events, t_kill, client_killed))
            self.record["application_runs"] = run + 1
            # A key written twice hides the loss of its first write.
            self.record["keys_written_twice"] = any(
                sum(row["writes_ok"] for row in timeline) > high - low
                for low, high in self.ranges[:1])
            self.record["errors_seen"] = (self.directory / "errors.log").read_text().splitlines()
            if drop := self.plan(run)["drop_every"]:
                self.record["injected_losses"] = injected_losses(
                    (self.directory / "acks.bin").read_bytes(), drop, self.since_ns(t_kill))
            self.note(f"first read after {self.record['first_read_s']} s, rates back after "
                      f"{self.record['rates_recovered_s']} s; reading the acknowledged keys")
            if self.kind in CLUSTER_KINDS:
                self.await_cluster(t_kill)
            self.record["verify"] = self.verify(run, t_kill)
            found = self.record["verify"]
            self.note(f"{found['keys_checked']} keys checked: {found['missing']} missing, "
                      f"{found['old']} old, {found['wrong']} wrong, "
                      f"{found['unread_with_error']} unread")
        finally:
            for current in (application, getattr(self, "application", None)):
                if current is not None:
                    current.kill()
        return self.record

    def watch(self, application, run, t_kill, client_killed):
        """Follow the load until the rates are back or the limit passes. Returns
        the number of the application's last run."""
        self.application = application
        restarted_for_client = False
        while True:
            self.tick()
            time.sleep(1)
            now = time.time()
            timeline, events = self.observe()
            found = analyze(timeline, events, t_kill, client_killed)
            if finished(found, t_kill, now, self.settings["least_after_seconds"]):
                return run
            if now - t_kill >= self.settings["recover_limit_seconds"]:
                self.note("the rates did not come back within the limit")
                return run
            if (self.job["store"] == "garnet" and not self.settings["garnet_recover"]
                    and not client_killed
                    and now - t_kill >= self.settings["gone_after_seconds"]
                    and found["probe_keys_still_unreadable"]
                    and rate(timeline, "writes_ok", now - 60, now)
                    >= RECOVERED * found["writes_per_s_before"]):
                self.note("the server takes writes again but its keys stay unreadable")
                return run
            if (self.controller.local_mode is None
                    and self.controller.remaining() < END_MARGIN_SECONDS):
                self.note("the fleet's time ends: stopped watching")
                return run
            again = None
            if not self.application.alive():
                again = f"the application ended by itself: {self.application.tail()[-500:]}"
            elif not client_killed and not restarted_for_client and run + 1 < INCARNATIONS:
                # An owner's end stops TideHunter's database until it is opened
                # again, so its application does that as soon as the owner is
                # back; the others' clients reconnect by themselves, if they can.
                span = 2 if self.kind == "tidehunter" else 10
                writes = rate(timeline, "writes_ok", now - span - 1, now - 1)
                low = writes < RECOVERED * found["writes_per_s_before"]
                if self.kind == "tidehunter":
                    since = self.record["kill"].get("t_ready", t_kill) + 1
                else:
                    since = (t_kill + found["first_read_s"] + self.settings["client_grace_seconds"]
                             if found["first_read_s"] is not None
                             else t_kill + self.settings["recover_limit_seconds"] / 2)
                if low and now >= since:
                    again = "writes stay below the rate although the server is back"
                    restarted_for_client = True
            if again is None:
                continue
            if run + 1 >= INCARNATIONS:
                self.note(f"{again}; no further application run")
                return run
            self.note(f"{again}; starting the application again")
            self.record.setdefault("application_restarts_s", []).append(round(now - t_kill, 1))
            self.application.kill()
            run += 1
            self.application = self.open_application(run)

    def since_ns(self, t_kill):
        return int((t_kill - self.settings["since_before_kill_seconds"]) * 1e9)

    def verify(self, run, t_kill):
        if self.settings["fail_check_of"] == self.name:
            raise RuntimeError("the check failed by the setting `fail_check_of`")
        plan = self.directory / "plan-verify.json"
        plan.write_text(json.dumps(self.plan(run), indent=1))
        with (self.directory / "verify.log").open("w") as log:
            subprocess.run(
                [*self.launch("verify"), self.binary, "--restart-verify", str(plan),
                 str(self.directory), str(self.since_ns(t_kill)), str(int(t_kill * 1e9))],
                stdout=log, stderr=subprocess.STDOUT, env=self.environment, check=True,
                timeout=VERIFY_LIMIT_SECONDS)
        return json.loads((self.directory / "verify.json").read_text())


def injected_losses(log, drop_every, since_ns):
    """How many keys the check must find old: those whose injected write the
    log holds with a time the check reads."""
    keys = set()
    for offset in range(0, len(log) - 23, 24):
        key, version, at_ns = (int.from_bytes(log[offset + part:offset + part + 8], "little")
                               for part in (0, 8, 16))
        if at_ns >= since_ns and (version & (1 << 40) - 1) % drop_every == drop_every - 1:
            keys.add(key)
    return len(keys)


def restart_owner(controller, job, hosts, index):
    """SIGKILL the owner of TideHunter's host `index` and start it again."""
    if controller.local_mode is not None:
        return restart_local_owner(controller.local_mode, job["case_id"], index)
    import cloud_controller
    # Owner `index` runs on host `index` modulo the hosts: a case may run
    # several owner processes on each.
    return hosts.call(
        index % len(hosts.servers), "restart_kill", timeout=600,
        unit=cloud_controller.unit_name(controller.config, job["case_id"], f"storage-{index}"),
        node=str(Path(controller.config["fleet"]["data_root"]) / "cells" / job["case_id"]
                 / f"node-{index}"))


def restart_local_owner(mode, case, index):
    """K1 of TideHunter in the desktop rehearsal, whose owners are processes in
    containers and no units."""
    import nvme_campaign_owner
    entry = mode.owners[(case, index)]
    launch, guest = entry["launch"], entry["guest"]
    old = entry["process"]
    ready = Path(launch["ready_file"])
    mode.kill_in_container(index, old.pid, "KILL")
    if not mode.wait_owner(entry, 30):
        raise RuntimeError("the owner did not end")
    # The kill counts from the process being gone: `docker exec` alone takes
    # hundreds of milliseconds, in which the owner still confirms writes.
    t_down = t_kill = time.time()
    old.close()
    os.close(entry["pidfd"])
    for marker in (ready, Path(str(ready) + ".durability.json"), guest / "owner.pid",
                   guest / "live-owner-identity.json"):
        marker.unlink(missing_ok=True)
    argv = mode.fleet.exec_argv(
        index, [mode.config["binary"], "--experimental-storage-node", entry["path"]],
        pidfile=guest / "owner.pid", environment=mode.environment())
    process = type(old)(argv, guest / "owner.pid", guest / "owner.log")
    entry.update(process=process, owner_pid=process.pid, pidfd=os.pidfd_open(process.pid))
    t_started = time.time()
    while not ready.is_file():
        if not process.alive() or time.time() - t_started > 120:
            raise RuntimeError(f"the restarted owner is not ready: see {guest / 'owner.log'}")
        time.sleep(0.05)
    t_ready = time.time()
    if mode.cloud.cloud_campaign.owner_launch_live(launch):
        nvme_campaign_owner.capture_live_owner_identity(guest, entry["path"],
                                                        {"MainPID": str(process.pid)})
    return {"t_kill": t_kill, "t_down": t_down, "t_started": t_started, "t_ready": t_ready,
            "target": f"owner {index}"}


def keep_owner_state(mode, case, turn):
    """The owners' directories as a kill that lost writes left them (rehearsal
    only), beside the fixture, which the next case removes: they show whether
    the missing version reached an owner."""
    shutil.copytree(mode.fixture / "cells" / case,
                    mode.fixture.parent / "losses" / f"{case}-{turn:02d}",
                    ignore=shutil.ignore_patterns("tls"))


def unit_state(unit):
    shown = subprocess.run(["systemctl", "show", unit, "-p", "ActiveState", "-p", "MainPID"],
                           check=True, capture_output=True, text=True, timeout=30).stdout
    return dict(line.split("=", 1) for line in shown.split())


def restart_kill(request):
    """Host action: SIGKILL this host's server and start it again, the same
    command on the same files."""
    import store_trial_host as host
    host.checked(request)
    unit = request.get("unit") or (host.unit_name(request) if request.get("valkey_binary") else None)
    if unit:
        node = Path(request["node"]) if request.get("node") else None
        t_kill = time.time()
        host.run(["systemctl", "kill", "--signal=KILL", "--kill-whom=all", unit])
        deadline = time.monotonic() + 60
        while (state := unit_state(unit))["ActiveState"] not in ("failed", "inactive"):
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{unit} did not end: {state}")
            time.sleep(0.05)
        t_down = time.time()
        if node:
            for marker in (node / "ready", node / "ready.durability.json"):
                marker.unlink(missing_ok=True)
        # A failed transient unit keeps its command and properties.
        host.run(["systemctl", "restart", unit], timeout=120)
        t_started = time.time()
        found = {"t_kill": t_kill, "t_down": t_down, "t_started": t_started, "target": unit}
        if node:
            while not (node / "ready").is_file():
                if unit_state(unit)["ActiveState"] == "failed" or time.time() - t_started > 300:
                    raise RuntimeError("the restarted owner is not ready")
                time.sleep(0.05)
            found["t_ready"] = time.time()
            # The stop at the case's end checks the shutdown proof against this
            # identity: it is the new process's now.
            import nvme_campaign_owner
            (node / "live-owner-identity.json").unlink(missing_ok=True)
            nvme_campaign_owner.capture_live_owner_identity(node, node / "launch.yaml",
                                                            unit_state(unit))
        return found
    name = host.container_name(request)
    t_kill = time.time()
    host.run(["docker", "kill", "--signal", "KILL", name])
    host.run(["docker", "wait", name])
    t_down = time.time()
    command = None
    if request.get("recover"):
        # `docker start` cannot change the command: the same container again,
        # with the one flag more.
        host.run(["docker", "rm", name])
        command = [str(part) for part in host.container(request)] + ["--recover"]
        host.run(command, timeout=600)
    else:
        host.run(["docker", "start", name], timeout=180)
    return {"t_kill": t_kill, "t_down": t_down, "t_started": time.time(), "target": name,
            **({"command": command} if command else {})}


def status(tests, names=TESTS):
    """`complete` only if every test of `names` ran and each checked the
    acknowledged keys."""
    missing = [f"{name}: {test.get('error', 'no check of the keys')}"
               for name, test in zip(names, tests) if "error" in test or "verify" not in test]
    missing += [f"{name}: not run" for name in names[len(tests):]]
    return f"INCOMPLETE: {'; '.join(missing)}"[:1000] if missing else "complete"


def run(controller, job, hosts, options, directory, api_module, receipt):
    """Both tests at the end of a case. Nothing raises: the case's cells were
    checked before, and a failure here is kept with the case."""
    report = {"page_cache": "kept on every host; no power failure is tested", "tests": []}
    receipt["restart_test"] = report
    try:
        report["settings"] = chosen = settings(job)
        # The single-node engine has no server beside the application: only the
        # application is killed.
        numbers = ((1,) * (chosen["application_kills"] or 1)
                   if store_trial.STORES[job["store"]]["kind"] == "single"
                   else (0,) * chosen["kills"] or (1,) * chosen["application_kills"]
                   or tuple(range(len(TESTS))))
        for turn, number in enumerate(numbers):
            if controller.local_mode is None and controller.remaining() < TEST_SECONDS:
                report["skipped"] = f"{TESTS[number]}: {controller.remaining():.0f} s are left"
                break
            test = Test(controller, job, hosts, options, directory / "restart", api_module, number,
                        turn if repeated_turns(chosen) else None)
            report["tests"].append(test.record)
            try:
                test.run()
            except Exception as error:  # noqa: BLE001 - kept with the test
                test.record["error"] = f"{type(error).__name__}: {error}"[:4000]
                test.note(f"failed: {test.record['error']}")
            finally:
                # The log of acknowledged writes has a line per write.
                log = test.directory / "acks.bin"
                if log.is_file():
                    test.record["acknowledged_writes"] = log.stat().st_size // 24
                    log.unlink()
                found = test.record.get("verify") or {}
                if repeated_turns(chosen) and any(found.get(kind) for kind in ("old", "missing", "wrong")):
                    try:
                        keep_owner_state(controller.local_mode, job["case_id"], turn)
                    except OSError as error:
                        test.note(f"the owners' directories were not kept: {error}"[:300])
                if number == 0 and test.kind != "tidehunter":
                    try:
                        hosts.call(SERVER, "diagnose", timeout=300)
                    except Exception as error:  # noqa: BLE001 - evidence only
                        test.note(f"no diagnosis of the server: {error}"[:300])
                try:
                    controller.export_cell(job["case_id"], "restart",
                                           turn if repeated_turns(chosen) else number,
                                           {"restart_test": test.record, "settings": chosen})
                except Exception as error:  # noqa: BLE001 - the receipt holds it too
                    test.note(f"not exported: {error!r}"[:300])
        if (store_trial.STORES[job["store"]]["kind"] == "tidehunter"
                and any("error" in test or test.get("application_closed_cleanly") is False
                        for test in report["tests"])):
            # An owner a failed test left unhealthy refuses the clean stop the
            # case ends with: fresh processes take it.
            try:
                report["owners_restarted_after_error"] = [
                    restart_owner(controller, job, hosts, index)["t_ready"]
                    for index in range(job["owner_count"])]
            except Exception as error:  # noqa: BLE001 - the case's stop then fails visibly
                report["owner_restart_error"] = f"{type(error).__name__}: {error}"[:4000]
                print(f"store-trial {job['case_id']}: restart: the owners were not restarted: "
                      f"{report['owner_restart_error']}", flush=True)
    except Exception as error:  # noqa: BLE001 - kept with the case
        report["error"] = f"{type(error).__name__}: {error}"[:4000]
        print(f"store-trial {job['case_id']}: restart test failed: {report['error']}", flush=True)
    report["status"] = status(report["tests"], [TESTS[number] for number in numbers])
    if report["status"] != "complete":
        print(f"store-trial {job['case_id']}: restart test {report['status']}", flush=True)
