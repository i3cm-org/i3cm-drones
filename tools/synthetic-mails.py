#!/usr/bin/env python3
"""Synthetic test mails for the cutting drone's runtime cases.

Writes .eml files with made-up content only (no real names, addresses or
documents). The same seed gives the same bytes, so a run can be repeated.

    python3 -I tools/synthetic-mails.py OUT_DIR [--seed N] [--big-mib N]

Cases (file names):
  case1-large-pdf.eml        one large random PDF attachment (default 40 MiB)
  case2-nested.eml           a nested mail that carries its own attachment,
                             more than 16 MiB in all
  case3-winmail.eml          a winmail.dat (application/ms-tnef) attachment
  case5-many-parts.eml       120 small attachments (more than one group)
  case7a-unreadable.eml      bytes that are no mail at all
  case7b-too-many-parts.eml  10 050 tiny attachments (part-NNNNN.txt): above the reader's object limit
Cases 4 (folder Junk), 6 (SIGTERM during a cut) and 8 (account without the
profile) need no mail of their own: use case1 for them.
"""

import argparse
import os
import random
import struct
import sys
from email.message import EmailMessage
from email.policy import SMTP
from email.utils import format_datetime
from datetime import datetime, timezone

MIB = 1 << 20
DOMAIN = "example.invalid"


def random_bytes(rng, n):
    return rng.getrandbits(8 * n).to_bytes(n, "little") if n else b""


def pdf(rng, size):
    """A valid one-page PDF padded with a random stream to about `size` bytes."""
    head = b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n"
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents 4 0 R >>",
    ]
    text = b"BT /F1 12 Tf 72 770 Td (Synthetic test document) Tj ET"
    pad = max(0, size - 1024)
    stream = text + b"\n%" + random_bytes(rng, pad).replace(b"endstream", b"endstreaM")
    objs.append(b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream")
    out = bytearray(head)
    offsets = []
    for i, body in enumerate(objs, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % i + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objs) + 1)
    for off in offsets:
        out += b"%010d 00000 n \n" % off
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objs) + 1, xref)
    return bytes(out)


def tnef(rng):
    """A minimal TNEF stream: signature, key, version and a message class."""
    def attr(level, attr_id, data):
        checksum = sum(data) & 0xFFFF
        return struct.pack("<BII", level, attr_id, len(data)) + data + struct.pack("<H", checksum)

    out = struct.pack("<IH", 0x223E9F78, rng.randrange(1, 0xFFFF))
    out += attr(1, 0x00089006, struct.pack("<I", 0x00010000))  # attTnefVersion
    out += attr(1, 0x00078008, b"IPM.Microsoft Mail.Note\x00")  # attMessageClass
    out += attr(1, 0x00018004, b"Synthetic test\x00")  # attSubject
    return out


def base(rng, n, subject):
    m = EmailMessage(policy=SMTP)
    m["From"] = f"Sender {n} <sender{n}@{DOMAIN}>"
    m["To"] = f"Receiver <receiver@{DOMAIN}>"
    m["Subject"] = subject
    m["Date"] = format_datetime(datetime(2026, 12, 1, 9, 0, n % 60, tzinfo=timezone.utc))
    m["Message-ID"] = f"<synthetic-{n}-{rng.getrandbits(32):08x}@{DOMAIN}>"
    m.set_content(f"Synthetic test mail {n}: {subject}.\n")
    return m


def case1(rng, big):
    m = base(rng, 1, "Large PDF attachment")
    m.add_attachment(pdf(rng, big), maintype="application", subtype="pdf", filename="large.pdf")
    return m.as_bytes()


def case2(rng, big):
    inner = base(rng, 21, "Nested mail with attachment")
    inner.add_attachment(pdf(rng, max(17 * MIB, big // 2)), maintype="application", subtype="pdf", filename="inner.pdf")
    outer = base(rng, 2, "Outer mail")
    outer.add_attachment(inner, filename="nested.eml")
    return outer.as_bytes()


def case3(rng, _big):
    m = base(rng, 3, "winmail.dat attachment")
    m.add_attachment(tnef(rng), maintype="application", subtype="ms-tnef", filename="winmail.dat")
    return m.as_bytes()


def case5(rng, _big):
    m = base(rng, 5, "Many attachments")
    for i in range(120):
        m.add_attachment(random_bytes(rng, 2048 + rng.randrange(2048)), maintype="application",
                         subtype="octet-stream", filename=f"part-{i:03d}.bin")
    return m.as_bytes()


def case7a(rng, _big):
    return random_bytes(rng, 4096).replace(b"\n", b"\x00").replace(b":", b"\x00")


def case7b(rng, _big):
    boundary = f"b{rng.getrandbits(64):016x}"
    head = (f"From: Sender <sender7@{DOMAIN}>\r\nTo: Receiver <receiver@{DOMAIN}>\r\n"
            f"Subject: Too many parts\r\nDate: Tue, 01 Dec 2026 09:00:07 +0000\r\n"
            f"Message-ID: <synthetic-7b@{DOMAIN}>\r\nMIME-Version: 1.0\r\n"
            f"Content-Type: multipart/mixed; boundary=\"{boundary}\"\r\n\r\n").encode()
    # Each part an attachment with its own filename: without one, a reader
    # takes text/plain parts as body texts and the part limit is not hit.
    parts = b"".join(
        (f"--{boundary}\r\nContent-Type: text/plain\r\n"
         f"Content-Disposition: attachment; filename=part-{i:05d}.txt\r\n\r\nx\r\n").encode()
        for i in range(10050))
    return head + parts + f"--{boundary}--\r\n".encode()


CASES = [
    ("case1-large-pdf.eml", case1),
    ("case2-nested.eml", case2),
    ("case3-winmail.eml", case3),
    ("case5-many-parts.eml", case5),
    ("case7a-unreadable.eml", case7a),
    ("case7b-too-many-parts.eml", case7b),
]


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("out")
    p.add_argument("--seed", type=int, default=20261220)
    p.add_argument("--big-mib", type=int, default=40)
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    for name, make in CASES:
        rng = random.Random(f"{a.seed}:{name}")
        # email draws MIME boundaries from the global generator: seed it too
        random.seed(f"{a.seed}:{name}:boundary")
        data = make(rng, a.big_mib * MIB)
        path = os.path.join(a.out, name)
        with open(path, "wb") as f:
            f.write(data)
        print(f"{name}\t{len(data)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
