import struct
import unittest
from m1b_kafka_protocol import errors


class OffsetCommitResponseTest(unittest.TestCase):
    def test_nonflexible_rejection(self):
        body = struct.pack('>iih', 0, 1, 1) + b't' + struct.pack('>iih', 1, 0, 22)
        frame = struct.pack('>II', len(body)+4, 7) + body
        self.assertEqual(errors(frame, 7), [22])

    def test_flexible_success_and_rejection(self):
        for code in (0, 27):
            body = b'\0' + struct.pack('>i', 0) + b'\x02\x02t\x02' + struct.pack('>ih', 0, code) + b'\0\0\0'
            frame = struct.pack('>II', len(body)+4, 7) + body
            self.assertEqual(errors(frame, 8), [code])

    def test_truncated_response_fails(self):
        with self.assertRaises(ValueError):
            errors(b'\0\0\0\x10', 8)


if __name__ == '__main__':
    unittest.main()
