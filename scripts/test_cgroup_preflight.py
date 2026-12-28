import tempfile
import unittest
from pathlib import Path
from cgroup_preflight import inspect


class CgroupInspection(unittest.TestCase):
    def check(self, root, membership='/a/b', fsroot='/', cpu_leaf=False):
        line = f'1 0 0:29 {fsroot} {root} ro - cgroup2 cgroup2 rw'
        return inspect('0::' + membership, line, root)

    def fixture(self):
        temp = tempfile.TemporaryDirectory()
        root = Path(temp.name)
        (root / 'cgroup.controllers').write_text('cpu memory io')
        for p in (root / 'a', root / 'a/b'):
            p.mkdir(parents=True, exist_ok=True)
            (p / 'memory.max').write_text('max')
            (p / 'memory.current').write_text('10')
        (root / 'a/cpu.max').write_text('max 100000')
        return temp, root

    def test_genuine_root_and_inherited_cpu(self):
        temp, root = self.fixture()
        with temp:
            entries, heads, reasons = self.check(root)
            self.assertEqual((heads, reasons), ([], []))
            self.assertIsNone(entries[-1]['memory.max'])

    def test_finite_inherited_limit(self):
        temp, root = self.fixture()
        with temp:
            (root / 'a/memory.max').write_text('100')
            _, heads, reasons = self.check(root)
            self.assertEqual((heads, reasons), ([90], []))

    def test_missing_nonroot_fails(self):
        temp, root = self.fixture()
        with temp:
            (root / 'a/b/memory.current').unlink()
            self.assertTrue(self.check(root)[2])

    def test_restricted_mount_fails(self):
        temp, root = self.fixture()
        with temp:
            self.assertTrue(self.check(root, fsroot='/a')[2])

    def test_unavailable_controller_fails(self):
        temp, root = self.fixture()
        with temp:
            (root / 'cgroup.controllers').write_text('cpu io')
            self.assertTrue(self.check(root)[2])

    def test_no_cpu_ancestor_fails(self):
        temp, root = self.fixture()
        with temp:
            (root / 'a/cpu.max').unlink()
            self.assertTrue(self.check(root)[2])


if __name__ == '__main__':
    unittest.main()
