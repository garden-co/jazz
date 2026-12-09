"""Regenerate the jazz.sign.mldsa65-ed25519 v1 byte fixtures independently of Rust.

Usage:
    python3 mldsa65-ed25519-v1.py [OUTPUT_DIRECTORY]

Needs dilithium-py 1.4.0 and cryptography 41.0.7. Writes
mldsa65-ed25519-v1-public.bin and mldsa65-ed25519-v1-signature.bin to
OUTPUT_DIRECTORY, or, without one, compares them with the fixtures beside
this file and exits non-zero on a difference.
"""

import sys
from hashlib import blake2b, sha512
from pathlib import Path
from struct import pack

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from dilithium_py.ml_dsa import ML_DSA_65

MECHANISM_ID = b"jazz.sign.mldsa65-ed25519"
MECHANISM_VERSION = 1
LABEL = b"COMPSIG-MLDSA65-Ed25519-SHA512"
MASTER_SEED = bytes(range(32))
RECORD = b"account/epoch/membership revision"

# The common envelope header: magic, format version, ID length, ID, version.
HEADER = b"JE2E" + bytes([1, len(MECHANISM_ID)]) + MECHANISM_ID + pack(">I", MECHANISM_VERSION)


def component_seed(component: bytes) -> bytes:
    label = b"jazz.sign.mldsa65-ed25519.v1/" + component + b"\0"
    return blake2b(label, key=MASTER_SEED, digest_size=32).digest()


ml_seed = component_seed(b"mldsa65")
ed_seed = component_seed(b"ed25519")
ml_public, ml_secret = ML_DSA_65.key_derive(ml_seed)
ed = Ed25519PrivateKey.from_private_bytes(ed_seed)

# RFC 10073 message representative, with the envelope header as context.
representative = (
    b"CompositeAlgorithmSignatures2025"
    + LABEL
    + bytes([len(HEADER)])
    + HEADER
    + sha512(RECORD).digest()
)
ml_signature = ML_DSA_65.sign(ml_secret, representative, ctx=LABEL, deterministic=True)
ed_signature = ed.sign(representative)
assert len(ml_public) == 1952 and len(ml_signature) == 3309

fixtures = {
    "mldsa65-ed25519-v1-public.bin": HEADER + ml_public + ed.public_key().public_bytes_raw(),
    "mldsa65-ed25519-v1-signature.bin": HEADER + ml_signature + ed_signature,
}
print("component seeds:", (ml_seed + ed_seed).hex())

if len(sys.argv) > 1:
    out = Path(sys.argv[1])
    for name, value in fixtures.items():
        (out / name).write_bytes(value)
else:
    here = Path(__file__).resolve().parent
    differs = [name for name, value in fixtures.items() if (here / name).read_bytes() != value]
    for name in fixtures:
        print(name, "differs" if name in differs else "matches")
    sys.exit(1 if differs else 0)
