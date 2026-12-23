"""Regenerate the HPKE ciphertexts of e2ee-xwing-v1.txt independently of Rust.

Usage:
    python3 e2ee-xwing-v1.py [--write]

Needs only the Python 3 standard library. Implements RFC 9180 HPKE Base,
single-shot, with KEM 0x647a (X-Wing), HKDF-SHA256 and ChaCha20Poly1305
(RFC 8439), and shares no code with jazz-e2ee or the `hpke` crate. The X-Wing
encapsulation itself is not recomputed: each group's `ct` and `ss` are the
draft-connolly-cfrg-xwing-kem-11 Appendix C vector for its `sk` and `eseed`,
and HPKE uses them as `enc` and `shared_secret`.

Without arguments, compares each recomputed `ciphertext` with the fixture
beside this file and exits non-zero on a difference. With --write, rewrites
the `ciphertext` lines of that fixture in place.
"""

import hmac
import sys
from hashlib import sha256
from pathlib import Path
from struct import pack

MECHANISM_ID = b"jazz.wrap.hpke-xwing"
MECHANISM_VERSION = 1
# The common envelope header: magic, format version, ID length, ID, version.
HEADER = b"JE2E" + bytes([1, len(MECHANISM_ID)]) + MECHANISM_ID + pack(">I", MECHANISM_VERSION)
assert HEADER.hex() == "4a45324501146a617a7a2e777261702e68706b652d7877696e6700000001"

KEM_ID, KDF_ID, AEAD_ID = 0x647A, 0x0001, 0x0003
SUITE_ID = b"HPKE" + pack(">HHH", KEM_ID, KDF_ID, AEAD_ID)
MODE_BASE = 0
NK, NN = 32, 12

PLAINTEXT = bytes(range(32))
AAD = b"Jazz X-Wing v1"
INFO = HEADER


# RFC 5869 HKDF with SHA-256 and the RFC 9180 §4 labelled variants.
def extract(salt: bytes, ikm: bytes) -> bytes:
    return hmac.new(salt or bytes(32), ikm, sha256).digest()


def expand(prk: bytes, info: bytes, length: int) -> bytes:
    out, block, counter = b"", b"", 1
    while len(out) < length:
        block = hmac.new(prk, block + info + bytes([counter]), sha256).digest()
        out += block
        counter += 1
    return out[:length]


def labeled_extract(salt: bytes, label: bytes, ikm: bytes) -> bytes:
    return extract(salt, b"HPKE-v1" + SUITE_ID + label + ikm)


def labeled_expand(prk: bytes, label: bytes, info: bytes, length: int) -> bytes:
    return expand(prk, pack(">H", length) + b"HPKE-v1" + SUITE_ID + label + info, length)


# RFC 9180 §5.1 KeySchedule in base mode (empty PSK and PSK ID).
def key_schedule(shared_secret: bytes, info: bytes) -> tuple[bytes, bytes]:
    psk_id_hash = labeled_extract(b"", b"psk_id_hash", b"")
    info_hash = labeled_extract(b"", b"info_hash", info)
    context = bytes([MODE_BASE]) + psk_id_hash + info_hash
    secret = labeled_extract(shared_secret, b"secret", b"")
    key = labeled_expand(secret, b"key", context, NK)
    base_nonce = labeled_expand(secret, b"base_nonce", context, NN)
    return key, base_nonce


# RFC 8439 ChaCha20 and Poly1305.
def _rotl(v: int, c: int) -> int:
    return ((v << c) & 0xFFFFFFFF) | (v >> (32 - c))


def _quarter(s: list[int], a: int, b: int, c: int, d: int) -> None:
    s[a] = (s[a] + s[b]) & 0xFFFFFFFF
    s[d] = _rotl(s[d] ^ s[a], 16)
    s[c] = (s[c] + s[d]) & 0xFFFFFFFF
    s[b] = _rotl(s[b] ^ s[c], 12)
    s[a] = (s[a] + s[b]) & 0xFFFFFFFF
    s[d] = _rotl(s[d] ^ s[a], 8)
    s[c] = (s[c] + s[d]) & 0xFFFFFFFF
    s[b] = _rotl(s[b] ^ s[c], 7)


def chacha20_block(key: bytes, counter: int, nonce: bytes) -> bytes:
    init = [0x61707865, 0x3320646E, 0x79622D32, 0x6B206574]
    init += list(int.from_bytes(key[i : i + 4], "little") for i in range(0, 32, 4))
    init += [counter] + list(int.from_bytes(nonce[i : i + 4], "little") for i in range(0, 12, 4))
    s = init[:]
    for _ in range(10):
        _quarter(s, 0, 4, 8, 12)
        _quarter(s, 1, 5, 9, 13)
        _quarter(s, 2, 6, 10, 14)
        _quarter(s, 3, 7, 11, 15)
        _quarter(s, 0, 5, 10, 15)
        _quarter(s, 1, 6, 11, 12)
        _quarter(s, 2, 7, 8, 13)
        _quarter(s, 3, 4, 9, 14)
    return b"".join(((x + y) & 0xFFFFFFFF).to_bytes(4, "little") for x, y in zip(s, init))


def chacha20(key: bytes, counter: int, nonce: bytes, data: bytes) -> bytes:
    out = bytearray()
    for i in range(0, len(data), 64):
        stream = chacha20_block(key, counter + i // 64, nonce)
        out += bytes(x ^ y for x, y in zip(data[i : i + 64], stream))
    return bytes(out)


def poly1305(key: bytes, message: bytes) -> bytes:
    r = int.from_bytes(key[:16], "little") & 0x0FFFFFFC0FFFFFFC0FFFFFFC0FFFFFFF
    s = int.from_bytes(key[16:], "little")
    p = (1 << 130) - 5
    acc = 0
    for i in range(0, len(message), 16):
        block = message[i : i + 16] + b"\x01"
        acc = (acc + int.from_bytes(block, "little")) * r % p
    return ((acc + s) & ((1 << 128) - 1)).to_bytes(16, "little")


def chacha20poly1305_seal(key: bytes, nonce: bytes, aad: bytes, plaintext: bytes) -> bytes:
    ciphertext = chacha20(key, 1, nonce, plaintext)

    def pad(b: bytes) -> bytes:
        return b + bytes(-len(b) % 16)

    mac_data = pad(aad) + pad(ciphertext) + pack("<QQ", len(aad), len(ciphertext))
    tag = poly1305(chacha20_block(key, 0, nonce)[:32], mac_data)
    return ciphertext + tag


# RFC 8439 §2.8.2 checks the AEAD before it touches the fixture.
_rfc8439_key = bytes(range(0x80, 0xA0))
_rfc8439_sealed = chacha20poly1305_seal(
    _rfc8439_key,
    bytes.fromhex("070000004041424344454647"),
    bytes.fromhex("50515253c0c1c2c3c4c5c6c7"),
    b"Ladies and Gentlemen of the class of '99: "
    b"If I could offer you only one tip for the future, sunscreen would be it.",
)
assert _rfc8439_sealed[-16:].hex() == "1ae10b594f09e26a7e902ecbd0600691"
assert _rfc8439_sealed[:16].hex() == "d31a8d34648e60db7b86afbc53ef7ec2"


def seal(shared_secret: bytes) -> bytes:
    """RFC 9180 §6.1 single-shot seal: sequence number zero, so the nonce is base_nonce."""
    key, base_nonce = key_schedule(shared_secret, INFO)
    return chacha20poly1305_seal(key, base_nonce, AAD, PLAINTEXT)


def main() -> int:
    fixture = Path(__file__).resolve().parent / "e2ee-xwing-v1.txt"
    groups = fixture.read_text().strip().split("\n\n")
    assert len(groups) == 3
    differs = 0
    output = []
    for number, group in enumerate(groups, 1):
        lines = []
        for line in group.splitlines():
            name, value = line.split("=", 1)
            if name == "ss":
                ciphertext = seal(bytes.fromhex(value)).hex()
            if name == "ciphertext":
                same = value == ciphertext
                differs += not same
                print(f"vector {number}: ciphertext", "matches" if same else "differs")
                line = f"ciphertext={ciphertext}"
            lines.append(line)
        output.append("\n".join(lines))
    if "--write" in sys.argv[1:]:
        fixture.write_text("\n\n".join(output) + "\n")
        print("wrote", fixture)
        return 0
    return 1 if differs else 0


if __name__ == "__main__":
    sys.exit(main())
