import copy
import unittest
from unittest.mock import Mock

from replaylens_final_ownership import DockerOwnership, OwnershipError, ownership_receipt, require_pristine


class OwnershipTest(unittest.TestCase):
    def setUp(self):
        self.project = "rlfinal" + "a" * 24
        labels = {"com.docker.compose.project": self.project}
        self.containers = [{"id": "c1", "name": "obs-kafka", "labels": labels}]
        self.networks = [{"id": "n1", "labels": labels, "container_ids": ["c1"]}]
        self.volumes = [{"name": "v1", "labels": labels}]
        self.all_containers = [{"id": "c1", "labels": labels, "mounts": [{"type": "volume", "name": "v1"}]}]

    def receipt(self):
        return ownership_receipt(self.project, self.containers, self.networks,
                                 self.volumes, self.all_containers, self.networks, self.volumes)

    def test_valid_receipt_and_pristine(self):
        require_pristine(self.project, {"obs-kafka"}, [], [], [])
        self.assertEqual(self.receipt(), {"containers": ["c1"], "networks": ["n1"], "volumes": ["v1"]})

    def test_existing_name_or_label_rejected(self):
        for item in (self.containers[0], {"name": "unrelated", "labels": {"com.docker.compose.project": self.project}}):
            with self.assertRaises(OwnershipError):
                require_pristine(self.project, {"obs-kafka"}, [item], [], [])

    def test_name_without_label_is_not_owned(self):
        self.containers[0]["labels"] = {}
        with self.assertRaises(OwnershipError):
            self.receipt()

    def test_foreign_network_and_volume_attachments_rejected(self):
        self.networks[0]["container_ids"].append("foreign")
        with self.assertRaises(OwnershipError):
            self.receipt()
        self.networks[0]["container_ids"].pop()
        self.all_containers.append({"id": "foreign", "labels": {}, "mounts": [{"type": "volume", "name": "v1"}]})
        with self.assertRaises(OwnershipError):
            self.receipt()

    def test_unowned_or_missing_volume_evidence_rejected(self):
        self.all_containers[0]["mounts"][0]["name"] = "foreign-volume"
        with self.assertRaises(OwnershipError):
            self.receipt()
        self.all_containers[0].pop("mounts")
        with self.assertRaises(OwnershipError):
            self.receipt()

    def test_duplicate_and_invalid_project_rejected(self):
        self.containers.append(copy.deepcopy(self.containers[0]))
        with self.assertRaises(OwnershipError):
            self.receipt()
        with self.assertRaises(OwnershipError):
            require_pristine("default", {"obs-kafka"}, [], [], [])

    def test_cleanup_refuses_changed_inventory(self):
        runner = Mock()
        owner = DockerOwnership(self.project, run=runner)
        first = {"containers": ["c1"], "networks": ["n1"], "volumes": ["v1"]}
        changed = {"containers": ["c2"], "networks": ["n1"], "volumes": ["v1"]}
        owner.receipt = Mock(side_effect=[first, changed])
        with self.assertRaises(OwnershipError):
            owner.cleanup()
        runner.assert_not_called()

    def test_empty_cleanup_is_idempotent(self):
        runner = Mock()
        owner = DockerOwnership(self.project, run=runner)
        empty = {"containers": [], "networks": [], "volumes": []}
        owner.receipt = Mock(return_value=empty)
        self.assertEqual(owner.cleanup()["after"], empty)
        self.assertEqual(owner.cleanup()["after"], empty)
        runner.assert_not_called()


if __name__ == "__main__":
    unittest.main()
