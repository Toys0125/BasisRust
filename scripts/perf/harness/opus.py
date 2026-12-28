"""Read captured Ogg Opus packets without an external decoder."""

def ogg_packets(path):
    data = path.read_bytes()
    offset, pending, packets = 0, bytearray(), []
    while offset < len(data):
        if data[offset:offset + 4] != b"OggS" or offset + 27 > len(data):
            raise ValueError(f"malformed Ogg page in {path}")
        segments = data[offset + 26]
        lacing = data[offset + 27:offset + 27 + segments]
        if len(lacing) != segments:
            raise ValueError(f"truncated Ogg lacing in {path}")
        position = offset + 27 + segments
        for length in lacing:
            chunk = data[position:position + length]
            if len(chunk) != length:
                raise ValueError(f"truncated Ogg packet in {path}")
            pending.extend(chunk)
            position += length
            if length < 255:
                packet = bytes(pending)
                pending.clear()
                if not packet.startswith((b"OpusHead", b"OpusTags")):
                    packets.append(packet)
        offset = position
    if pending:
        raise ValueError(f"incomplete Ogg packet in {path}")
    return packets
