"""Read the pinned Kafka OffsetCommit response enough to prove partition status.

Request API key 8, versions 0..10. Kafka response framing and flexible v8+
encoding follow the protocol implemented by the pinned franz-go kmsg schema.
No synthetic success response is ever sent to the production client.
"""
import struct


def errors(frame: bytes, version: int) -> list[int]:
    if not 0 <= version <= 10 or len(frame) < 8:
        raise ValueError('unsupported or truncated OffsetCommit response')
    size = struct.unpack_from('>I', frame)[0]
    if size != len(frame) - 4:
        raise ValueError('response frame length mismatch')
    pos = 8  # length and correlation ID

    def take(n):
        nonlocal pos
        if pos + n > len(frame):
            raise ValueError('truncated OffsetCommit response')
        out = frame[pos:pos+n]
        pos += n
        return out

    def varint():
        value = 0
        for shift in range(0, 35, 7):
            b = take(1)[0]
            value |= (b & 0x7f) << shift
            if b < 128:
                return value
        raise ValueError('invalid unsigned varint')

    def tags():
        count = varint()
        for _ in range(count):
            varint()  # tag ID
            take(varint())

    def array_count():
        n = varint() - 1 if version >= 8 else struct.unpack('>i', take(4))[0]
        if n < 0 or n > 1000:
            raise ValueError('invalid OffsetCommit array size')
        return n

    if version >= 8:
        tags()  # flexible response header
    if version >= 3:
        take(4)  # throttle_ms
    result = []
    for _ in range(array_count()):
        if version >= 10:
            take(16)  # topic UUID
        else:
            n = varint() - 1 if version >= 8 else struct.unpack('>h', take(2))[0]
            if n < 0:
                raise ValueError('null OffsetCommit topic')
            take(n)
        for _ in range(array_count()):
            take(4)  # partition
            result.append(struct.unpack('>h', take(2))[0])
            if version >= 8:
                tags()
        if version >= 8:
            tags()
    if version >= 8:
        tags()
    if pos != len(frame) or not result:
        raise ValueError('trailing bytes or empty OffsetCommit response')
    return result
