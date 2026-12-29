"""A command channel from the application machine to the second one.

`peer_argv(controller, job)` returns an argument prefix that runs the one shell
string appended to it on the second application machine, with stdin and stdout
piped. The first call starts an sshd of its own on that machine, on its fabric
address, which admits only the key made here; the machine's deletion ends it.
"""
from pathlib import Path
import subprocess

PORT = 2222
STORAGE_HOSTS = 3


def peer_index(fleet):
    """The node index of the second application machine."""
    if len(fleet["nodes"]) != STORAGE_HOSTS + 1:
        raise ValueError("this fleet has no second application machine")
    return STORAGE_HOSTS


def _directory(config):
    return Path(config["fleet"]["data_root"]) / "app-peer"


def _key(path):
    """The public half of the ed25519 key at `path`, made on first use."""
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(path)],
                       check=True, capture_output=True, timeout=30)
    return path.with_suffix(".pub").read_text().strip()


def serve(config, request):
    """On the second application machine: admit `public_key`, start sshd."""
    directory = _directory(config)
    host_public = _key(directory / "host_key")
    (directory / "authorized_keys").write_text(request["public_key"] + "\n")
    (directory / "sshd_config").write_text("".join(line + "\n" for line in (
        f"Port {PORT}", f"ListenAddress {request['address']}",
        f"HostKey {directory / 'host_key'}",
        f"AuthorizedKeysFile {directory / 'authorized_keys'}",
        "PermitRootLogin prohibit-password", "PasswordAuthentication no",
        "KbdInteractiveAuthentication no", "StrictModes no", "UsePAM yes",
        f"PidFile {directory / 'sshd.pid'}")))
    unit = "tidehunter-app-peer-" + config["prefix"]
    if subprocess.run(["systemctl", "is-active", "--quiet", unit], timeout=10).returncode != 0:
        subprocess.run(["systemd-run", "--quiet", "--collect", "--unit=" + unit,
                        "--property=LimitNOFILE=524288", "--property=LimitMEMLOCK=infinity",
                        "/usr/sbin/sshd", "-D", "-f", str(directory / "sshd_config")],
                       check=True, capture_output=True, timeout=30)
    return {"host_key": host_public}


def peer_argv(controller, job):
    if controller.local_mode is not None:
        return ["sh", "-c"]
    config = controller.config
    index = peer_index(config["fleet"])
    address = config["fleet"]["nodes"][index]["rdma_address"]
    directory = _directory(config)
    public = _key(directory / "client_key")
    served = controller.request(index, {"action": "app_peer", "public_key": public,
                                        "address": address},
                                case=job["case_id"], timeout=120)
    known = directory / "known_hosts"
    known.write_text(f"[{address}]:{PORT} {served['host_key']}\n")
    options = ["BatchMode=yes", "StrictHostKeyChecking=yes", f"UserKnownHostsFile={known}",
               "ConnectTimeout=20", "ServerAliveInterval=15"]
    return ["ssh", "-F", "/dev/null", "-i", str(directory / "client_key"), "-p", str(PORT),
            *[part for option in options for part in ("-o", option)], "root@" + address, "--"]
