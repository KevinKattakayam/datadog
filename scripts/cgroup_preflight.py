"""Resolve the visible cgroup v2 hierarchy without treating root as a child."""
from pathlib import Path


def inspect(membership: str, mountinfo: str, root: Path):
    reasons, headrooms, entries = [], [], []
    mounts = [line.split(' - ', 1)[0].split() for line in mountinfo.splitlines()
              if line.endswith(' - cgroup2 cgroup2 rw,nsdelegate,memory_recursiveprot') or ' - cgroup2 ' in line]
    mounts = [m for m in mounts if len(m) > 4 and m[4] == str(root)]
    paths = [line.split(':', 2)[2] for line in membership.splitlines() if line.startswith('0::')]
    if len(mounts) != 1 or len(paths) != 1 or mounts[0][3] != '/':
        return [], [], ['cgroup mount root or membership is restricted/ambiguous']
    rel = paths[0]
    if not rel.startswith('/') or '..' in Path(rel).parts:
        return [], [], ['invalid cgroup membership']
    try:
        controllers = (root / 'cgroup.controllers').read_text().split()
        if 'memory' not in controllers or 'cpu' not in controllers:
            return [], [], ['memory/CPU controller unavailable at hierarchy root']
        node = root / rel.lstrip('/')
        while True:
            entry = {'path': str(node)}
            for key in ('memory.max', 'memory.current', 'memory.swap.max', 'memory.swap.current', 'cpu.max'):
                try:
                    entry[key] = (node / key).read_text().strip()
                except OSError:
                    entry[key] = None
            if node == root:
                # cgroup v2 root intentionally has no memory.max/current.
                # Require independent root-controller evidence and complete
                # readable non-root ancestry before accepting this exception.
                pass
            elif entry['memory.max'] is None or entry['memory.current'] is None:
                reasons.append('cgroup memory limits/headroom unavailable at ' + str(node))
            elif entry['memory.max'] != 'max':
                headrooms.append(max(0, int(entry['memory.max']) - int(entry['memory.current'])))
            entries.append(entry)
            if node == root:
                break
            node = node.parent
        if len(entries) < 2:
            reasons.append('no readable non-root cgroup ancestry')
        if not any(e['cpu.max'] is not None for e in entries):
            reasons.append('cgroup CPU limit unavailable at every ancestor')
    except (OSError, ValueError) as exc:
        reasons.append('cannot inspect cgroup: ' + str(exc))
    return entries, headrooms, reasons
