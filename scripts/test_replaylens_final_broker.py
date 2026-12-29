import base64
import copy
import json
import unittest

from replaylens_final_broker import BrokerEvidenceError, decode


def b64(value):
    return base64.b64encode(value).decode()


class BrokerDecodeTest(unittest.TestCase):
    def setUp(self):
        payload = json.dumps({"tenant_id": "a", "name": "metric", "host": "h", "timestamp": 1700000000,
                              "value": 1, "unit": "count", "tags": {"k": "v"}}).encode()
        headers = [{"key_base64": b64(b"tenant_id"), "value_base64": b64(b"a")},
                   {"key_base64": b64(b"schema_version"), "value_base64": b64(b"2")}]
        self.snapshot = {"topic": "raw", "topic_uuid": "kafka-id:" + "a" * 32,
                         "partitions": [{"partition": 0, "start_offset": 0, "end_offset": 1},
                                        {"partition": 1, "start_offset": 4, "end_offset": 4}],
                         "records": [{"topic": "raw", "partition": 0, "offset": 0,
                                      "key_base64": b64(b"a|h"), "payload_base64": b64(payload),
                                      "headers": headers}]}

    def test_record_and_empty_partition(self):
        result = decode(self.snapshot)
        self.assertEqual(len(result), 1)
        self.assertEqual((result[0]["partition"], result[0]["offset"], result[0]["tenant"],
                          result[0]["timestamp_ms"]), (0, 0, "a", 1700000000000))

    def test_missing_or_duplicate_membership(self):
        self.snapshot["records"] = []
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)
        self.setUp()
        self.snapshot["records"].append(copy.deepcopy(self.snapshot["records"][0]))
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)

    def test_wrong_tenant_header_or_key(self):
        self.snapshot["records"][0]["headers"][0]["value_base64"] = b64(b"b")
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)
        self.setUp()
        self.snapshot["records"][0]["key_base64"] = b64(b"b|h")
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)

    def test_duplicate_json_or_header_rejected(self):
        self.snapshot["records"][0]["payload_base64"] = b64(b'{"tenant_id":"a","tenant_id":"b"}')
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)
        self.setUp()
        self.snapshot["records"][0]["headers"].append(copy.deepcopy(self.snapshot["records"][0]["headers"][0]))
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)

    def test_generation_and_size_bounds(self):
        self.snapshot["topic_uuid"] = "missing"
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)
        self.setUp()
        self.snapshot["partitions"][1]["end_offset"] = 10**12
        with self.assertRaises(BrokerEvidenceError):
            decode(self.snapshot)


if __name__ == "__main__":
    unittest.main()
