"""Fail-closed Docker ownership checks for a disposable Compose task.

This module does not start or stop a stack. The eventual lifecycle must call
these checks against fresh Docker observations immediately before any action.
"""
import re
import socket
import json
import subprocess


class OwnershipError(ValueError):
    pass


PROJECT = re.compile(r"rlfinal[0-9a-f]{24}\Z")
LABEL = "com.docker.compose.project"


def _require(condition, message):
    if not condition:
        raise OwnershipError(message)


def validate_project(project):
    _require(isinstance(project, str) and PROJECT.fullmatch(project) is not None,
             "invalid task project identity")


def check_ports(ports):
    """Probe all loopback TCP ports at once; callers must handle later races."""
    _require(isinstance(ports, list) and len(ports) == len(set(ports)), "invalid port inventory")
    sockets = []
    try:
        for port in ports:
            _require(type(port) is int and 0 < port < 65536, "invalid port")
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sockets.append(sock)
            sock.bind(("127.0.0.1", port))
    finally:
        for sock in sockets:
            sock.close()


def require_pristine(project, fixed_names, containers, networks, volumes):
    """Reject any fixed-name or project collision before creating resources."""
    validate_project(project)
    _require(isinstance(fixed_names, set) and fixed_names, "missing fixed-name inventory")
    for item in containers:
        _require(isinstance(item, dict), "invalid container inventory")
        name, labels = item.get("name"), item.get("labels")
        _require(isinstance(name, str) and isinstance(labels, dict), "invalid container evidence")
        _require(name not in fixed_names and not name.startswith(project + "-")
                 and not name.startswith(project + "_") and labels.get(LABEL) != project,
                 "container or project collision")
    for item in [*networks, *volumes]:
        _require(isinstance(item, dict) and isinstance(item.get("labels"), dict)
                 and isinstance(item.get("name"), str), "invalid resource evidence")
        _require(item["labels"].get(LABEL) != project and not item["name"].startswith(project + "_")
                 and not item["name"].startswith(project + "-"), "project network or volume collision")


def ownership_receipt(project, containers, networks, volumes, all_containers, all_networks, all_volumes):
    """Validate a freshly observed project inventory and return removal IDs.

    A caller must perform an initial pristine check, acquire the inventory
    directly from Docker, and repeat this verification immediately before
    removal. A matching name alone never proves ownership.
    """
    validate_project(project)
    sets = {}
    for kind, items, key in (("containers", containers, "id"), ("networks", networks, "id"),
                             ("volumes", volumes, "name")):
        _require(isinstance(items, list), "invalid project inventory")
        values = set()
        for item in items:
            _require(isinstance(item, dict) and isinstance(item.get("labels"), dict), "invalid resource")
            identity = item.get(key)
            _require(isinstance(identity, str) and identity and identity not in values,
                     "missing or duplicate resource identity")
            _require(item["labels"].get(LABEL) == project, "resource lacks task ownership label")
            values.add(identity)
        sets[kind] = values
    _require(isinstance(all_containers, list), "missing full container inventory")
    observed = set()
    for item in all_containers:
        _require(isinstance(item, dict) and isinstance(item.get("mounts"), list)
                 and isinstance(item.get("labels"), dict), "invalid mount evidence")
        identity = item.get("id")
        _require(isinstance(identity, str) and identity and identity not in observed, "missing or duplicate container identity")
        observed.add(identity)
        _require((identity in sets["containers"]) == (item["labels"].get(LABEL) == project),
                 "project container inventory mismatch")
        for mount in item["mounts"]:
            _require(isinstance(mount, dict), "invalid mount")
            if mount.get("type") == "volume":
                volume = mount.get("name")
                _require(isinstance(volume, str) and volume, "invalid volume mount")
                if volume in sets["volumes"]:
                    _require(identity in sets["containers"], "task volume attached to foreign container")
                if identity in sets["containers"]:
                    _require(volume in sets["volumes"], "task container has an unowned volume")
    _require(sets["containers"].issubset(observed), "incomplete all-container inventory")
    for kind, items, key in (("networks", all_networks, "id"), ("volumes", all_volumes, "name")):
        _require(isinstance(items, list), "missing full resource inventory")
        observed = set()
        for item in items:
            _require(isinstance(item, dict) and isinstance(item.get("labels"), dict), "invalid resource evidence")
            identity = item.get(key)
            _require(isinstance(identity, str) and identity and identity not in observed,
                     "missing or duplicate resource identity")
            observed.add(identity)
            _require((identity in sets[kind]) == (item["labels"].get(LABEL) == project),
                     "project resource inventory mismatch")
        _require(sets[kind].issubset(observed), "incomplete full resource inventory")
    for network in networks:
        attached = network.get("container_ids")
        _require(isinstance(attached, list) and all(isinstance(x, str) for x in attached),
                 "missing network attachment evidence")
        _require(set(attached).issubset(sets["containers"]), "task network has a foreign attachment")
    return {kind: sorted(values) for kind, values in sets.items()}


class DockerOwnership:
    """Collect Docker inventories and remove only a verified task project."""

    def __init__(self, project, run=None):
        validate_project(project)
        self.project = project
        self.run = run or self._run
        self.pristine = False

    @staticmethod
    def _run(argv):
        result = subprocess.run(argv, capture_output=True, text=True, timeout=30)
        if result.returncode:
            raise OwnershipError("Docker inventory or cleanup command failed")
        if len(result.stdout.encode()) > 16 * 1024 * 1024:
            raise OwnershipError("Docker inventory exceeds byte limit")
        return result.stdout

    def _list(self, kind):
        args = {"containers": ["docker", "container", "ls", "-aq", "--no-trunc"],
                "networks": ["docker", "network", "ls", "-q", "--no-trunc"],
                "volumes": ["docker", "volume", "ls", "-q"]}[kind]
        identities = self.run(args).splitlines()
        if len(identities) > 1024 or len(set(identities)) != len(identities):
            raise OwnershipError("invalid or oversized Docker inventory")
        if not identities:
            return []
        nouns = {"containers": "container", "networks": "network", "volumes": "volume"}
        try:
            values = json.loads(self.run(["docker", nouns[kind], "inspect", *identities]))
        except (ValueError, TypeError) as exc:
            raise OwnershipError("malformed Docker inspection") from exc
        if not isinstance(values, list) or len(values) != len(identities):
            raise OwnershipError("incomplete Docker inspection")
        return values

    def inventory(self):
        containers = []
        for row in self._list("containers"):
            containers.append({"id": row["Id"], "name": row["Name"].lstrip("/"),
                               "labels": row["Config"].get("Labels") or {},
                               "mounts": [{"type": x.get("Type"), "name": x.get("Name")}
                                          for x in row["Mounts"]]})
        networks = []
        for row in self._list("networks"):
            attachments = row.get("Containers") or {}
            networks.append({"id": row["Id"], "name": row["Name"], "labels": row.get("Labels") or {},
                             "container_ids": list(attachments)})
        volumes = [{"name": row["Name"], "labels": row.get("Labels") or {}}
                   for row in self._list("volumes")]
        return containers, networks, volumes

    def check_pristine(self, fixed_names, ports):
        containers, networks, volumes = self.inventory()
        require_pristine(self.project, fixed_names, containers, networks, volumes)
        check_ports(ports)
        self.pristine = True

    def receipt(self):
        if not self.pristine:
            raise OwnershipError("task has no verified pristine baseline")
        containers, networks, volumes = self.inventory()
        owned = lambda items: [x for x in items if x["labels"].get(LABEL) == self.project]
        return ownership_receipt(self.project, owned(containers), owned(networks), owned(volumes),
                                 containers, networks, volumes)

    def cleanup(self):
        """Return separate receipt only after checked removal and reinspection."""
        before = self.receipt()
        # Reinspect immediately before acting; never remove based on a name.
        if self.receipt() != before:
            raise OwnershipError("ownership changed before cleanup")
        for identity in before["containers"]:
            self.run(["docker", "container", "rm", "-f", identity])
        middle = self.receipt()
        if (middle["containers"] or middle["networks"] != before["networks"]
                or middle["volumes"] != before["volumes"]):
            raise OwnershipError("resource ownership changed during container removal")
        for identity in before["networks"]:
            self.run(["docker", "network", "rm", identity])
        for identity in before["volumes"]:
            current = self.receipt()
            if current["containers"] or current["networks"] or identity not in current["volumes"]:
                raise OwnershipError("resource ownership changed before volume removal")
            self.run(["docker", "volume", "rm", identity])
        after = self.receipt()
        if any(after.values()):
            raise OwnershipError("task resources remain after cleanup")
        return {"before": before, "after": after}
