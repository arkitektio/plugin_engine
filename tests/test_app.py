"""The plugin engine against fake docker, kabinet and unlok clients.

What is held here is what broke in the lab, or would have: a monitor that removes
running apps, a launch the monitor mistakes for an orphan, a failure that says
nothing, a stop that hangs on a blocking monitor. The monitor tests run
``watch_containers`` the way the runtime does, in a koil worker thread, and cancel it.
"""

import asyncio
import datetime
import threading
import time
from types import SimpleNamespace

import docker.errors
import pytest
from koil import Koil
from koil.bridge import run_threaded
from koil.errors import ThreadCancelledError
from rath.operation import GraphQLException

import app as D
from kabinet.api.schema import PodStatus

OLD = "2020-01-01T00:00:00.123456789Z"


def now_iso() -> str:
    return datetime.datetime.now(datetime.UTC).isoformat()


# --- fakes -------------------------------------------------------------------------------


class FakeStream:
    def __init__(self) -> None:
        self.closed = threading.Event()

    def __iter__(self):
        self.closed.wait()
        return iter(())

    def close(self) -> None:
        self.closed.set()


class FakeContainer:
    def __init__(self, cid, pod_key=None, status="running", exit_code=0, created=OLD, **labels):
        self.id = cid
        self.name = f"c-{cid}"
        self.status = status
        self.attrs = {"State": {"ExitCode": exit_code}, "Created": created}
        self.labels = {D.LABEL: D.DEPLOYER_ID, D.LABEL_BACKEND: "backend", **labels}
        if pod_key:
            self.labels[D.LABEL_POD] = pod_key
        self.removed = False
        self.stopped = False

    def reload(self):
        pass

    def remove(self, force=False):
        self.removed = True

    def stop(self):
        self.stopped = True
        self.status = "exited"

    def start(self):
        self.stopped = False
        self.status = "running"

    def restart(self):
        self.restarted = True
        self.status = "running"

    def update(self, restart_policy):
        self.attrs["HostConfig"] = {"RestartPolicy": restart_policy}

    def logs(self, tail=200):
        return b"last lines of the app"


class FakeDocker:
    def __init__(self, containers=()):
        self.all = list(containers)
        self.streams: list[FakeStream] = []
        self.calls: list[str] = []
        self.run_error: Exception | None = None
        self.run_kwargs: dict = {}
        self.containers = SimpleNamespace(list=self._list, get=self._get, run=self._run)

    def _live(self):
        return [c for c in self.all if not c.removed]

    def _list(self, all=False, filters=None):
        key, _, value = (filters or {}).get("label", "").partition("=")
        return [c for c in self._live() if c.labels.get(key) == value]

    def _get(self, cid):
        for c in self._live():
            if c.id == cid:
                return c
        raise docker.errors.NotFound(cid)

    def _run(self, image, name, labels, **kwargs):
        self.calls.append("docker run")
        self.run_kwargs = kwargs
        container = FakeContainer(f"new-{len(self.all)}", status="created", created=now_iso())
        container.labels.update(labels)
        container.name = name
        self.all.append(container)
        if self.run_error:
            raise self.run_error
        return container

    def events(self, **_):
        stream = FakeStream()
        self.streams.append(stream)
        return stream


def make_pod(key, status=PodStatus.RUNNING, client_id="client", app=("app", "1.0")):
    release = SimpleNamespace(app=SimpleNamespace(identifier=app[0]), version=app[1])
    return SimpleNamespace(
        id=f"pod-id-{key}",
        pod_id=key,
        status=status,
        client_id=client_id,
        deployment=SimpleNamespace(flavour=SimpleNamespace(release=release)),
    )


class FakeKabinet:
    def __init__(self, pods=(), calls=None):
        self.pods = {p.pod_id: p for p in pods}
        self.logs: dict[str, list[str]] = {}
        self.calls = calls if calls is not None else []
        self.fail_listing: Exception | None = None

    def my_pods(self, backend, limit=None, offset=0):
        if self.fail_listing:
            raise self.fail_listing
        pods = list(self.pods.values())
        return tuple(pods[offset : offset + (limit or len(pods))])

    def declare_backend(self, name, kind, instance_id):
        return SimpleNamespace(id="backend")

    def my_pod_at(self, local_id):
        return self.pods.get(local_id)

    def update_pod(self, local_id, status):
        self.pods[local_id].status = status
        return self.pods[local_id]

    def create_pod(self, deployment, local_id, resource=None, client_id=None):
        self.calls.append("create_pod")
        pod = self.pods.setdefault(local_id, make_pod(local_id, status=PodStatus.PENDING, client_id=None))
        if client_id:
            pod.client_id = client_id
        return pod

    def delete_pod(self, pod_id):
        self.calls.append("delete_pod")
        self.pods = {k: p for k, p in self.pods.items() if p.id != pod_id}
        return pod_id

    def dump_logs(self, pod_id, logs):
        self.logs.setdefault(pod_id, []).append(logs)


def make_ctx(docker_client):
    resource = SimpleNamespace(id="resource")
    return D.DeployerContext(
        docker=docker_client, backend=SimpleNamespace(id="backend"), resources=[(resource, {})], device_id="dev"
    )


def reconcile(kabinet, ctx, unlok=None, sweep=None):
    health = D.DeployerHealth()
    sweep = sweep or D._Sweep()
    D._reconcile(kabinet, unlok or SimpleNamespace(), ctx, health, sweep)
    return health, sweep


# --- the monitor stops when the app stops ---------------------------------------------------


def run_monitor(ctx, kabinet, seconds):
    """Run watch_containers as the runtime does, cancel it, and say how it ended."""
    health = D.DeployerHealth()

    async def main():
        task = asyncio.ensure_future(
            run_threaded(D.watch_containers, context=ctx, health=health, kabinet=kabinet, unlok=SimpleNamespace())
        )
        await asyncio.sleep(seconds)
        started = time.monotonic()
        task.cancel()
        try:
            await task
            outcome = "returned"
        except asyncio.CancelledError:
            outcome = "cancelled"
        except ThreadCancelledError:
            outcome = "thread-cancelled"
        return outcome, time.monotonic() - started

    outcome, took = asyncio.run(main())
    return outcome, took, health


def test_a_cancelled_monitor_stops_promptly_and_leaves_no_reader(monkeypatch):
    monkeypatch.setattr(D, "RECONCILE_SECONDS", 0.2)
    docker_client = FakeDocker([FakeContainer("a", pod_key="a")])
    kabinet = FakeKabinet([make_pod("a")])

    outcome, took, health = run_monitor(make_ctx(docker_client), kabinet, 0.5)

    assert outcome in ("cancelled", "thread-cancelled")
    assert took < 2.5
    assert docker_client.streams and all(s.closed.is_set() for s in docker_client.streams)
    time.sleep(0.2)
    assert not [t for t in threading.enumerate() if t.name == "deployer-events"]
    assert health.last_sweep_at is not None and health.containers == 1 and health.pods == 1


def test_a_failed_listing_removes_nothing(monkeypatch):
    monkeypatch.setattr(D, "RECONCILE_SECONDS", 0.2)
    container = FakeContainer("a", pod_key="a")
    kabinet = FakeKabinet([make_pod("a")])
    kabinet.fail_listing = GraphQLException("connection reset")

    _, _, health = run_monitor(make_ctx(FakeDocker([container])), kabinet, 0.5)

    assert not container.removed
    assert "connection reset" in (health.last_error or "")


def test_a_cancelled_kabinet_call_removes_nothing():
    container = FakeContainer("a", pod_key="a")
    kabinet = FakeKabinet()
    kabinet.fail_listing = ThreadCancelledError("Task was cancelled")

    with pytest.raises(ThreadCancelledError):
        reconcile(kabinet, make_ctx(FakeDocker([container])))
    assert not container.removed


# --- orphans: only the sweep removes, after a grace period, after asking twice -------------


def test_an_old_container_no_pod_wants_is_removed():
    container = FakeContainer("a", pod_key="gone")
    reconcile(FakeKabinet(), make_ctx(FakeDocker([container])))
    assert container.removed


def test_a_container_another_backend_started_is_never_removed():
    """An engine that kabinet took for a new backend saw none of its pods, and removed every app."""
    container = FakeContainer("a", pod_key="a", **{D.LABEL_BACKEND: "the one before"})
    unlabelled = FakeContainer("b", pod_key="b")
    del unlabelled.labels[D.LABEL_BACKEND]

    health, _ = reconcile(FakeKabinet(), make_ctx(FakeDocker([container, unlabelled])))

    assert not container.removed and not unlabelled.removed
    assert health.unclaimed == ["c-a", "c-b"]


def test_a_young_container_without_a_pod_is_left_alone():
    container = FakeContainer("a", pod_key="launching", created=now_iso())
    reconcile(FakeKabinet(), make_ctx(FakeDocker([container])))
    assert not container.removed


def test_a_container_whose_pod_was_registered_after_the_listing_is_kept():
    container = FakeContainer("a", pod_key="late")
    kabinet = FakeKabinet()
    kabinet.my_pods = lambda backend, limit=None, offset=0: ()  # listed before the pod existed
    kabinet.pods["late"] = make_pod("late")

    reconcile(kabinet, make_ctx(FakeDocker([container])))

    assert not container.removed


def test_docker_events_never_remove():
    container = FakeContainer("a", pod_key="gone")
    D._sync_container(FakeKabinet(), SimpleNamespace(), make_ctx(FakeDocker([container])), container)
    assert not container.removed


def test_a_container_from_before_pod_labels_is_adopted_by_its_id():
    container = FakeContainer("legacy-id", status="exited", exit_code=0)  # no pod label
    kabinet = FakeKabinet([make_pod("legacy-id", status=PodStatus.RUNNING)])
    ctx = make_ctx(FakeDocker([container]))

    reconcile(kabinet, ctx)

    assert not container.removed
    assert kabinet.pods["legacy-id"].status == PodStatus.STOPPED
    assert D._find_container(ctx, "legacy-id") is container


def test_one_failing_container_does_not_stop_the_sweep():
    bad, good = FakeContainer("bad", pod_key="bad", status="exited"), FakeContainer("good", pod_key="good", status="exited")
    kabinet = FakeKabinet([make_pod("bad"), make_pod("good")])
    original = kabinet.update_pod

    def update_pod(local_id, status):
        if local_id == "bad":
            raise GraphQLException("boom")
        return original(local_id, status)

    kabinet.update_pod = update_pod
    health, _ = reconcile(kabinet, make_ctx(FakeDocker([bad, good])))

    assert kabinet.pods["good"].status == PodStatus.STOPPED
    assert "boom" in (health.last_error or "")


def test_the_sweep_reads_every_page(monkeypatch):
    monkeypatch.setattr(D, "PAGE_SIZE", 2)
    containers = [FakeContainer(f"c{i}", pod_key=f"p{i}") for i in range(5)]
    kabinet = FakeKabinet([make_pod(f"p{i}") for i in range(5)])

    health, _ = reconcile(kabinet, make_ctx(FakeDocker(containers)))

    assert health.pods == 5
    assert not any(c.removed for c in containers)


# --- pods without containers -------------------------------------------------------------


def test_a_pending_pod_whose_container_never_started_fails_after_the_grace(monkeypatch):
    kabinet = FakeKabinet([make_pod("p", status=PodStatus.PENDING, client_id=None)])
    ctx = make_ctx(FakeDocker())

    _, sweep = reconcile(kabinet, ctx)
    assert kabinet.pods["p"].status == PodStatus.PENDING  # within the grace: a launch in flight

    monkeypatch.setattr(D, "ORPHAN_GRACE_SECONDS", 0)
    reconcile(kabinet, ctx, sweep=sweep)

    assert kabinet.pods["p"].status == PodStatus.FAILED
    assert "never started" in kabinet.logs["pod-id-p"][-1]


def test_a_running_pod_whose_container_vanished_is_stopped(monkeypatch):
    monkeypatch.setattr(D, "ORPHAN_GRACE_SECONDS", 0)
    kabinet = FakeKabinet([make_pod("p", status=PodStatus.RUNNING)])

    reconcile(kabinet, make_ctx(FakeDocker()))

    assert kabinet.pods["p"].status == PodStatus.STOPPED
    assert "removed outside the deployer" in kabinet.logs["pod-id-p"][-1]


# --- failures say why, and stay reported ---------------------------------------------------


def test_a_crashed_container_fails_its_pod_with_the_exit_code_and_logs():
    container = FakeContainer("a", pod_key="a", status="exited", exit_code=3)
    kabinet = FakeKabinet([make_pod("a")])

    reconcile(kabinet, make_ctx(FakeDocker([container])))

    assert kabinet.pods["a"].status == PodStatus.FAILED
    dump = kabinet.logs["pod-id-a"][-1]
    assert "exited with code 3" in dump and "last lines of the app" in dump


def test_an_app_that_keeps_crashing_is_failed_until_it_stays_up():
    container = FakeContainer("a", pod_key="a", status="restarting", exit_code=1)
    container.attrs["RestartCount"] = D.FAILING_RESTARTS
    kabinet, ctx = FakeKabinet([make_pod("a")]), make_ctx(FakeDocker([container]))

    reconcile(kabinet, ctx)
    assert kabinet.pods["a"].status == PodStatus.FAILED
    assert "keeps crashing" in kabinet.logs["pod-id-a"][-1]

    container.status = "running"  # one more attempt, and nothing says yet that it holds
    container.attrs["State"]["StartedAt"] = now_iso()
    reconcile(kabinet, ctx)
    assert kabinet.pods["a"].status == PodStatus.FAILED

    container.attrs["State"]["StartedAt"] = OLD
    reconcile(kabinet, ctx)
    assert kabinet.pods["a"].status == PodStatus.RUNNING


def test_apps_that_gave_up_under_the_old_policy_come_back_and_stopped_ones_do_not():
    def gave_up(cid):
        container = FakeContainer(cid, pod_key=cid, status="exited", exit_code=1)
        container.attrs |= {
            "RestartCount": 5,
            "HostConfig": {"RestartPolicy": {"Name": "on-failure", "MaximumRetryCount": 5}},
        }
        return container

    crashed, stopped = gave_up("crashed"), gave_up("stopped")
    kabinet = FakeKabinet([make_pod("crashed", PodStatus.FAILED), make_pod("stopped", PodStatus.STOPPED)])

    reconcile(kabinet, make_ctx(FakeDocker([crashed, stopped])))

    assert crashed.status == "running" and stopped.status == "exited"
    for container in (crashed, stopped):
        assert container.attrs["HostConfig"]["RestartPolicy"] == D.RESTART_POLICY


def test_a_failure_is_not_overwritten_by_a_stop():
    container = FakeContainer("a", pod_key="a", status="exited", exit_code=0)
    kabinet = FakeKabinet([make_pod("a", status=PodStatus.FAILED)])

    reconcile(kabinet, make_ctx(FakeDocker([container])))

    assert kabinet.pods["a"].status == PodStatus.FAILED


def key_mandate(clients=(), is_live=True):
    return SimpleNamespace(clients=tuple(SimpleNamespace(client_id=c) for c in clients), is_live=is_live)


def test_a_key_that_stopped_working_before_the_app_logged_in_fails_the_pod_and_stops_the_container():
    container = FakeContainer("a", pod_key="a", **{D.LABEL_KEY_MANDATE: "m1"})
    kabinet = FakeKabinet([make_pod("a", client_id=None)])
    unlok = SimpleNamespace(get_mandate=lambda _id: key_mandate(is_live=False))

    reconcile(kabinet, make_ctx(FakeDocker([container])), unlok=unlok)

    assert kabinet.pods["a"].status == PodStatus.FAILED
    assert "key was revoked or expired before it logged in" in kabinet.logs["pod-id-a"][-1]
    assert container.stopped


def test_an_app_that_has_not_logged_in_yet_is_waited_for():
    container = FakeContainer("a", pod_key="a", **{D.LABEL_KEY_MANDATE: "m1"})
    kabinet = FakeKabinet([make_pod("a", client_id=None)])
    unlok = SimpleNamespace(get_mandate=lambda _id: key_mandate())

    reconcile(kabinet, make_ctx(FakeDocker([container])), unlok=unlok)

    assert kabinet.pods["a"].status == PodStatus.RUNNING and not container.stopped
    assert kabinet.pods["a"].client_id is None


def test_the_client_a_key_logged_in_is_recorded_on_the_pod():
    """lok enforces the key's pin at login, so whatever logged in is the approved app."""
    container = FakeContainer("a", pod_key="a", **{D.LABEL_KEY_MANDATE: "m1", D.LABEL_DEPLOYMENT: "d"})
    kabinet = FakeKabinet([make_pod("a", client_id=None)])
    asked = []
    unlok = SimpleNamespace(get_mandate=lambda id: asked.append(id) or key_mandate(clients=["c1"], is_live=False))

    reconcile(kabinet, make_ctx(FakeDocker([container])), unlok=unlok)

    assert asked == ["m1"]
    # Logged in once is enough: an expired key does not take a running app down.
    assert kabinet.pods["a"].client_id == "c1" and not container.stopped


def test_an_unreadable_key_mandate_is_retried_later():
    container = FakeContainer("a", pod_key="a", **{D.LABEL_KEY_MANDATE: "m1"})
    kabinet = FakeKabinet([make_pod("a", client_id=None)])

    def unreadable(_id):
        raise GraphQLException("lok is down")

    reconcile(kabinet, make_ctx(FakeDocker([container])), unlok=SimpleNamespace(get_mandate=unreadable))

    assert kabinet.pods["a"].status == PodStatus.RUNNING and not container.stopped


# --- launching: pod first, container second ------------------------------------------------


def launch(docker_client, kabinet, ctx=None):
    release = SimpleNamespace(app=SimpleNamespace(identifier="app"), version="1.0")
    flavour = SimpleNamespace(id="f", release=release, image=SimpleNamespace(image_string="app@sha256:abc"), selectors=[], capabilities=None)
    return D._launch(
        kabinet,
        ctx or make_ctx(docker_client),
        flavour,
        "deployment",
        SimpleNamespace(id="approval"),
        "dev",
        KEY,
        SimpleNamespace(id="resource"),
    )


KEY = SimpleNamespace(key="k" * 43, mandate=SimpleNamespace(id="m1"))


def test_the_pod_exists_before_its_container_runs():
    calls: list[str] = []
    docker_client, kabinet = FakeDocker(), FakeKabinet(calls=calls)
    docker_client.calls = calls

    container, pod = launch(docker_client, kabinet)

    assert calls == ["create_pod", "docker run"]
    assert container.labels[D.LABEL_POD] == pod.pod_id
    # The monitor's first look at the new container finds its pod.
    reconcile(kabinet, make_ctx(docker_client))
    assert not container.removed


def test_a_container_that_cannot_start_takes_its_pod_with_it():
    docker_client, kabinet = FakeDocker(), FakeKabinet()
    docker_client.run_error = docker.errors.APIError("could not select device driver")

    with pytest.raises(docker.errors.APIError, match="device driver"):
        launch(docker_client, kabinet)

    assert kabinet.pods == {}
    assert all(c.removed for c in docker_client.all)


def test_a_plugin_logs_in_with_its_mandate_key_and_carries_its_mandate():
    docker_client = FakeDocker()

    container, _ = launch(docker_client, FakeKabinet())

    environment = docker_client.run_kwargs["environment"]
    assert environment["FAKTS_MANDATE_KEY"] == KEY.key
    assert environment["ARKITEKT_DEVICE_ID"] == "dev"
    assert container.labels[D.LABEL_KEY_MANDATE] == "m1"
    # The key is never on the command line.
    assert KEY.key not in docker_client.run_kwargs.get("command", "")


def test_a_recreated_container_stays_the_engines_device(monkeypatch):
    """A fresh key, the same device: every container the engine starts is its device,
    so recreating one is not a new device to the coordination server or the mesh."""
    issued, launched = [], []
    unlok = SimpleNamespace(issue_child_mandate_key=lambda **kwargs: issued.append(kwargs) or KEY)
    kabinet = FakeKabinet([make_pod("a", client_id="client-a")])
    kabinet.get_release_approval = lambda approval_id: approval_for()
    monkeypatch.setattr(D, "_check_approval", lambda ctx, approval: None)
    monkeypatch.setattr(D, "_check_mandate", lambda unlok, approval: None)
    monkeypatch.setattr(D, "_select_resource", lambda ctx, flavour: None)
    monkeypatch.setattr(D, "_revoke_key", lambda unlok, mandate_id: None)
    monkeypatch.setattr(D, "_launch_keyed", lambda *args: launched.append(args[6]) or (FakeContainer("c2"), "new-pod"))
    old = FakeContainer("c1", pod_key="a", **{D.LABEL_DEPLOYMENT: "d1", D.LABEL_APPROVAL: "ap1"})
    ctx = make_ctx(FakeDocker([old]))
    task = SimpleNamespace(progress=lambda *args: None)

    D._recreate(kabinet, unlok, task, ctx, kabinet.pods["a"], old)

    assert [kwargs["device_id"] for kwargs in issued] == ["dev"]
    assert launched == ["dev"]


def test_a_key_nobody_runs_is_revoked():
    docker_client = FakeDocker()
    docker_client.run_error = docker.errors.APIError("could not select device driver")
    revoked = []
    unlok = SimpleNamespace(revoke_mandate=revoked.append)
    release = SimpleNamespace(app=SimpleNamespace(identifier="app"), version="1.0")
    flavour = SimpleNamespace(id="f", release=release, image=SimpleNamespace(image_string="app@sha256:abc"), selectors=[], capabilities=None)

    with pytest.raises(docker.errors.APIError):
        D._launch_keyed(
            FakeKabinet(),
            unlok,
            make_ctx(docker_client),
            flavour,
            "d",
            SimpleNamespace(id="approval"),
            "dev",
            KEY,
            SimpleNamespace(id="resource"),
        )

    assert revoked == ["m1"]


def test_removing_a_pod_revokes_its_key():
    container = FakeContainer("a", pod_key="a", **{D.LABEL_KEY_MANDATE: "m1"})
    kabinet = FakeKabinet([make_pod("a")])
    revoked = []

    D.remove(make_pod("a"), make_ctx(FakeDocker([container])), kabinet, SimpleNamespace(revoke_mandate=revoked.append))

    assert revoked == ["m1"] and container.removed
    assert kabinet.pods == {}


def test_a_plugin_joins_the_engines_network():
    docker_client = FakeDocker()

    launch(docker_client, FakeKabinet())

    assert docker_client.run_kwargs["network"] == D.ARKITEKT_NETWORK
    assert "network_mode" not in docker_client.run_kwargs


def test_a_plugin_logs_in_over_plain_http_only_where_the_engine_may(monkeypatch):
    docker_client = FakeDocker()
    launch(docker_client, FakeKabinet())
    assert "FAKTS_ALLOW_INSECURE_TRANSPORT" not in docker_client.run_kwargs["environment"]

    # On a hub's own network the gateway answers plain HTTP, and the engine was told so.
    monkeypatch.setattr(D, "INSECURE_TRANSPORT", "1")
    launch(docker_client, FakeKabinet())
    assert docker_client.run_kwargs["environment"]["FAKTS_ALLOW_INSECURE_TRANSPORT"] == "1"


def test_a_plugin_names_the_engine_as_its_supervisor():
    docker_client = FakeDocker()
    launch(docker_client, FakeKabinet())
    assert docker_client.run_kwargs["environment"]["ARKITEKT_SUPERVISOR"] == D.AGENT_IDENTIFIER


def test_a_network_mode_replaces_the_network():
    # On the mesh the engine shares a sidecar's namespace, and so must every plugin.
    docker_client = FakeDocker()
    ctx = make_ctx(docker_client)
    ctx.network_mode = "container:mesh"

    launch(docker_client, FakeKabinet(), ctx)

    assert docker_client.run_kwargs["network_mode"] == "container:mesh"
    assert "network" not in docker_client.run_kwargs


# --- describing the host --------------------------------------------------------------------


class ProbeDocker:
    """A daemon with the NVIDIA runtime, whose probe container answers ``answer``."""

    def __init__(self, answer):
        self.answer = answer
        self.probes: list[dict] = []
        self.containers = SimpleNamespace(run=self._run)

    def info(self):
        return {"Architecture": "x86_64", "NCPU": 8, "MemTotal": 16 * 1024**3, "Name": "host", "Runtimes": {"nvidia": {}}}

    def _run(self, image, command, **kwargs):
        self.probes.append({"image": image, "command": command, **kwargs})
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


def test_without_nvidia_smi_of_its_own_the_engine_reads_the_gpus_in_a_probe_container(monkeypatch):
    monkeypatch.setattr(D, "_nvidia_smi_here", lambda: None)
    client = ProbeDocker(b"1, 24576, 8.6\n1, 16384, 7.5\n")

    qualifiers = D._host_qualifiers(client)

    assert qualifiers["gpu"] == "true"
    assert (qualifiers["gpu_count"], qualifiers["gpu_memory_mb"], qualifiers["compute_capability"]) == ("2", "16384", "7.5")
    [probe] = client.probes
    assert probe["image"] == D.GPU_PROBE_IMAGE
    assert probe["remove"] is True
    # Without the utility capability the runtime does not mount nvidia-smi.
    assert probe["device_requests"][0]["Capabilities"] == [["gpu", "utility"]]


def test_a_failed_gpu_probe_still_says_there_is_a_gpu(monkeypatch):
    monkeypatch.setattr(D, "_nvidia_smi_here", lambda: None)
    client = ProbeDocker(docker.errors.ImageNotFound("debian:stable-slim"))

    qualifiers = D._host_qualifiers(client)

    assert qualifiers["gpu"] == "true"
    assert "gpu_count" not in qualifiers


def test_the_engines_own_nvidia_smi_needs_no_probe(monkeypatch):
    monkeypatch.setattr(D, "_nvidia_smi_here", lambda: "1, 8192, 8.0\n")
    client = ProbeDocker(AssertionError("no probe expected"))

    assert D._host_qualifiers(client)["gpu_count"] == "1"
    assert client.probes == []


# --- the declaration ------------------------------------------------------------------------


def test_the_engine_offers_its_actions_as_plugin_engine():
    assert D.app.identifier == "plugin_engine"
    assert D.AGENT_IDENTIFIER == D.app.identifier
    assert {
        "install",
        "deploy_flavour",
        "auto_install",
        "refresh_logs",
        "stop",
        "restart",
        "reauthorize",
        "remove",
        "upgrade",
        "stop_app",
        "start_app",
        "restart_app",
    } <= set(D.app.registry.implementations)


# --- only approved content runs -------------------------------------------------------------


def test_only_digest_pinned_images_are_placed():
    tagged = SimpleNamespace(name="vanilla", image=SimpleNamespace(image_string="org/app:1.0"))
    pinned = SimpleNamespace(name="vanilla", image=SimpleNamespace(image_string="org/app@sha256:abc"))

    with pytest.raises(D.PlacementError, match="by digest"):
        D._check_image(tagged)
    D._check_image(pinned)


def test_an_app_gets_the_capabilities_this_engine_grants_and_is_refused_for_the_others():
    def flavour(*capabilities):
        return SimpleNamespace(
            name="vanilla",
            capabilities=[SimpleNamespace(**{"required": True, "min": None, "name": c["kind"], **c}) for c in capabilities],
        )

    granted = flavour({"kind": "shared_memory", "min": 2048}, {"kind": "internet"})
    assert D._check_capabilities(granted) == []
    assert D._shm_size(granted) == {"shm_size": "2048m"}
    assert D._check_capabilities(flavour({"kind": "device", "required": False})) == ["device (device)"]
    # Also a kind this engine never heard of.
    for kind in ("container_engine", "teleporter"):
        with pytest.raises(D.PlacementError, match=kind):
            D._check_capabilities(flavour({"kind": kind}))


# --- upgrade waits for the new app to enroll -------------------------------------------------


class FakeTask:
    def __init__(self, cancel_after=None):
        self.checks = 0
        self.cancel_after = cancel_after

    def check_cancelled(self):
        self.checks += 1
        if self.cancel_after is not None and self.checks > self.cancel_after:
            raise ThreadCancelledError("cancelled")


def test_an_upgrade_proceeds_once_the_new_app_enrolled(monkeypatch):
    monkeypatch.setattr(D.koil, "sleep", lambda _s: None)
    kabinet = FakeKabinet([make_pod("new", status=PodStatus.RUNNING, client_id="c1")])
    D._await_enrolled(kabinet, SimpleNamespace(), FakeTask(), make_ctx(FakeDocker()), make_pod("new"), timeout=5)


def test_an_upgrade_whose_new_pod_failed_keeps_the_old_one(monkeypatch):
    monkeypatch.setattr(D.koil, "sleep", lambda _s: None)
    kabinet = FakeKabinet([make_pod("new", status=PodStatus.FAILED, client_id=None)])
    with pytest.raises(D.PlacementError, match="failed before its app enrolled"):
        D._await_enrolled(kabinet, SimpleNamespace(), FakeTask(), make_ctx(FakeDocker()), make_pod("new"), timeout=5)


def test_a_cancelled_upgrade_stops_waiting(monkeypatch):
    monkeypatch.setattr(D.koil, "sleep", lambda _s: None)
    kabinet = FakeKabinet([make_pod("new", status=PodStatus.PENDING, client_id=None)])
    with pytest.raises(ThreadCancelledError):
        D._await_enrolled(
            kabinet, SimpleNamespace(), FakeTask(cancel_after=3), make_ctx(FakeDocker()), make_pod("new"), timeout=60
        )


def test_the_app_and_every_action_have_a_logo():
    """The engine's logo is its default, and each action is drawn by an action logo it declares."""
    declaration = D.app.registry.to_implement_agent_input().model_dump(mode="json", exclude_none=True)
    bloks = {blok["key"]: blok for blok in declaration["bloks"]}
    assert [key for key, blok in bloks.items() if blok.get("default")] == ["plugin_engine_logo"]
    assert bloks["plugin_engine_logo"]["context"] == "LOGO"
    logos = [implementation.get("logo") for implementation in declaration["implementations"]]
    assert None not in logos
    assert {bloks[logo]["context"] for logo in logos} == {"LOGO"}
    assert {D.app.registry.registered_bloks[logo].kind for logo in logos} == {"action"}


# --- the apps, as agents ----------------------------------------------------------------------


def make_agent(client_id="client", org="lab"):
    return SimpleNamespace(
        name=f"agent of {client_id}",
        client=SimpleNamespace(client_id=client_id),
        organization=SimpleNamespace(identifier=org),
    )


def test_an_agent_is_acted_on_through_the_pod_its_client_was_verified_on():
    kabinet = FakeKabinet([make_pod("a", client_id="client-a"), make_pod("b", client_id="client-b")])

    assert D._pod_of(kabinet, make_ctx(FakeDocker()), make_agent("client-b")).pod_id == "b"


def test_an_agent_this_engine_does_not_run_is_refused():
    """It may claim this engine as its supervisor; only a pod this engine verified counts."""
    kabinet = FakeKabinet([make_pod("a", client_id="client-a"), make_pod("unverified", client_id=None)])

    with pytest.raises(D.NotMine, match="not an app this engine runs"):
        D._pod_of(kabinet, make_ctx(FakeDocker()), make_agent("someone-else"))


def test_only_a_caller_of_the_agents_organization_may_act_on_it():
    D._check_caller(SimpleNamespace(org="lab"), make_agent(org="lab"))
    with pytest.raises(D.NotMine, match="another organization"):
        D._check_caller(SimpleNamespace(org="elsewhere"), make_agent(org="lab"))


def test_stopping_starting_and_restarting_an_app_act_on_its_container():
    container = FakeContainer("c1", pod_key="a")
    docker_client = FakeDocker([container])
    kabinet = FakeKabinet([make_pod("a", client_id="client-a")])
    ctx, agent, task = make_ctx(docker_client), make_agent("client-a"), SimpleNamespace(org="lab")

    D.stop_app(agent, ctx, kabinet, task)
    assert container.stopped and kabinet.pods["a"].status == PodStatus.STOPPED

    D.start_app(agent, ctx, kabinet, task)
    assert not container.stopped and kabinet.pods["a"].status == PodStatus.PENDING

    D.restart_app(agent, ctx, kabinet, task)
    assert container.restarted and kabinet.pods["a"].status == PodStatus.PENDING


def test_the_agent_actions_ask_their_picker_for_this_engines_apps():
    """The port narrows on the agent's self-declared supervisor; it decides nothing."""
    declaration = D.app.registry.to_implement_agent_input().model_dump(mode="json", exclude_none=True)
    implementations = {i["interface"]: i for i in declaration["implementations"]}
    for interface in ("stop_app", "start_app", "restart_app"):
        (agent,) = [a for a in implementations[interface]["definition"]["args"] if a["key"] == "agent"]
        assert agent["identifier"] == "@rekuest/agent"
        assert agent["requires"] == [{"key": "@rekuest/supervisor", "operator": "EQUALS", "value": "plugin_engine"}]


# --- the mandate behind an approval -----------------------------------------------------------


def approval_for(identifier="app", version="1.0", digest="sha256:d", approver="u1"):
    release = SimpleNamespace(app=SimpleNamespace(identifier=identifier), version=version)
    return SimpleNamespace(mandate_id="parent", release=release, digest=digest, approver=SimpleNamespace(sub=approver))


def parent_mandate(**over):
    mandate = dict(
        is_live=True,
        agent_identifier=D.AGENT_IDENTIFIER,
        grantor=SimpleNamespace(id="u1"),
        subject=SimpleNamespace(identifier="app", version="1.0"),
        attestation="sha256:d",
    )
    mandate.update(over)
    return SimpleNamespace(**mandate)


def test_an_approval_backed_by_its_own_mandate_passes():
    D._check_mandate(SimpleNamespace(get_mandate=lambda _id: parent_mandate()), approval_for())


def test_an_approval_borrowing_another_mandate_is_refused():
    other = parent_mandate(subject=SimpleNamespace(identifier="other", version="2.0"), attestation="sha256:x")
    with pytest.raises(D.PlacementError, match="it is for other:2.0; it attests a different release digest"):
        D._check_mandate(SimpleNamespace(get_mandate=lambda _id: other), approval_for())


# --- an unapproved release is approved by whoever called the engine ---------------------------


class CallerTask:
    """A task whose children are answered here: the approval a caller hands back, or a refusal."""

    id = "task-7"

    def __init__(self, approval=None, deny=None):
        self.approval = approval
        self.deny = deny
        self.calls = []

    def progress(self, *_args):
        pass

    def call(self, target, *args, prompt=None):
        self.calls.append((target, args, prompt))
        if self.deny is not None:
            raise D.DeniedError(self.deny, task="9")
        return self.approval


class CallerRekuest:
    def __init__(self, implementations=()):
        self.implementations = list(implementations)
        self.asked = []

    def list_implementations(self, filters, pagination):
        self.asked.append(filters)
        return tuple(self.implementations)


def flavour(name, release_id):
    release = SimpleNamespace(id=release_id, version="1.0", app=SimpleNamespace(identifier="segmenter"))
    return SimpleNamespace(id=f"flavour-{name}", capabilities=None, name=name, release=release)


def auto_install(monkeypatch, rekuest, task, approvals=()):
    flavours = [flavour("new", "r2"), flavour("old", "r1")]
    kabinet = SimpleNamespace(
        list_flavours=lambda filters, ordering: flavours,
        get_flavour=lambda id: next(f for f in flavours if f.id == id),
    )
    deployed = []
    monkeypatch.setattr(D, "_usable_approvals", lambda _k, _c: list(approvals))
    for check in ("_check_image", "_check_scopes"):
        monkeypatch.setattr(D, check, lambda _f: None)
    monkeypatch.setattr(D, "_select_resource", lambda _c, _f: None)
    monkeypatch.setattr(D, "_deploy_flavour", lambda _k, _u, _t, _c, f, a: deployed.append((f.name, a)) or "pod")
    definition = SimpleNamespace(id="d1", name="segment")
    # As the runtime runs it: inside koil, which an untyped call's `to()` needs.
    with Koil():
        pod = D.auto_install.__wrapped__(definition, make_ctx(FakeDocker()), kabinet, SimpleNamespace(), rekuest, task)
    return pod, deployed


def test_an_approved_flavour_is_installed_without_asking_anyone(monkeypatch):
    rekuest, task = CallerRekuest(), CallerTask()
    approved = SimpleNamespace(release=SimpleNamespace(id="r1"))

    _, deployed = auto_install(monkeypatch, rekuest, task, approvals=[approved])

    assert deployed == [("old", approved)]
    assert rekuest.asked == [] and task.calls == []


def test_without_an_approval_the_engine_asks_its_caller_and_installs_with_what_comes_back(monkeypatch):
    window = SimpleNamespace(id="impl-ui")
    approval = SimpleNamespace(release=SimpleNamespace(id="r2"))
    rekuest, task = CallerRekuest([window]), CallerTask(approval=approval)

    _, deployed = auto_install(monkeypatch, rekuest, task)

    [filters] = rekuest.asked
    assert filters.agent.caller_of == "task-7"
    assert filters.action_demand == D.REQUEST_APPROVAL and filters.active is True
    [(target, args, prompt)] = task.calls
    assert target is window and args == ("r2", D.AGENT_IDENTIFIER)
    assert prompt.title == "Approve segmenter:1.0"
    # The newest placeable flavour, deployed under the approval its caller made.
    assert deployed == [("new", approval)]


def test_without_an_approval_or_anyone_to_ask_the_engine_says_where_to_approve(monkeypatch):
    with pytest.raises(D.PlacementError, match="approve it in orkestrator"):
        auto_install(monkeypatch, CallerRekuest(), CallerTask())


def test_a_declined_approval_installs_nothing(monkeypatch):
    task = CallerTask(deny="not on this host")
    with pytest.raises(D.PlacementError, match="declined: not on this host"):
        auto_install(monkeypatch, CallerRekuest([SimpleNamespace(id="impl-ui")]), task)


# --- upgrade ----------------------------------------------------------------------------------


def upgrade(monkeypatch, rekuest, task, approvals=()):
    """Upgrade u1's app from r1 to r2, with the deploy itself stubbed out."""
    pod = make_pod("old")
    pod.deployment.flavour.release.id = "r1"
    old = FakeContainer("old", pod_key="old", **{D.LABEL_APPROVAL: "a1"})
    newer = SimpleNamespace(id="r2", version="1.1", app=SimpleNamespace(identifier="app"), flavours=["flavour"])
    kabinet = SimpleNamespace(
        get_release_update=lambda _id: SimpleNamespace(update=SimpleNamespace(release=newer)),
        get_release_approval=lambda _id: approval_of("u1", "r1"),
        delete_pod=lambda _id: None,
    )
    installed = []
    task.log = lambda *_args, **_kwargs: None
    monkeypatch.setattr(D, "_usable_approvals", lambda _k, _c: list(approvals))
    monkeypatch.setattr(D, "_best_flavour", lambda _c, flavours: flavours[0])
    monkeypatch.setattr(D, "_install", lambda _k, _u, _t, _c, approval: installed.append(approval) or make_pod("new"))
    monkeypatch.setattr(D, "_await_enrolled", lambda *_args: None)
    monkeypatch.setattr(D, "_revoke_key", lambda *_args: None)
    with Koil():
        D.upgrade.__wrapped__(pod, make_ctx(FakeDocker([old])), kabinet, SimpleNamespace(), rekuest, task)
    return old, installed


def approval_of(user, release):
    return SimpleNamespace(approver=SimpleNamespace(sub=user), release=SimpleNamespace(id=release, version="1.1"))


def test_an_upgrade_nobody_approved_is_asked_for(monkeypatch):
    task = CallerTask(approval=approval_of("u1", "r2"))
    # Somebody else's approval would run the app as them.
    others = [approval_of("u2", "r2"), approval_of("u1", "r1")]

    old, installed = upgrade(monkeypatch, CallerRekuest([SimpleNamespace(id="impl-ui")]), task, others)

    assert task.calls[0][1] == ("r2", D.AGENT_IDENTIFIER)
    assert installed == [task.approval] and old.removed


def test_an_upgrade_approved_by_another_user_is_refused(monkeypatch):
    task = CallerTask(approval=approval_of("u2", "r2"))
    with pytest.raises(D.PlacementError, match="act as someone else"):
        upgrade(monkeypatch, CallerRekuest([SimpleNamespace(id="impl-ui")]), task)
