#!/usr/bin/env python3
"""Minimal stdlib PGWire v3 SCRAM-SHA-256 simple-query client for smoke checks."""
import base64, hashlib, hmac, os, socket, ssl, struct, sys

def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise SystemExit("connection closed")
        buf.extend(chunk)
    return bytes(buf)

def read_msg(sock):
    tag = recv_exact(sock, 1)
    length = struct.unpack(">I", recv_exact(sock, 4))[0]
    if length < 4:
        raise SystemExit("bad message length")
    return tag, recv_exact(sock, length - 4)

def send_msg(sock, tag, payload):
    sock.sendall(tag + struct.pack(">I", len(payload) + 4) + payload)

def error_text(payload):
    fields = {}
    i = 0
    while i < len(payload) and payload[i] != 0:
        code = chr(payload[i]); i += 1
        end = payload.index(b"\0", i)
        fields[code] = payload[i:end].decode("utf-8", "replace")
        i = end + 1
    return f"{fields.get('C','')} {fields.get('M','')}".strip()

def parse_attrs(text):
    out = {}
    for part in text.split(","):
        if "=" in part:
            k, v = part.split("=", 1)
            out[k] = v
    return out

def main():
    if len(sys.argv) != 7:
        raise SystemExit("usage: pgwire_smoke.py HOST PORT USER PASSWORD DATABASE SQL")
    host, port, user, password, database, sql = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6]
    raw = socket.create_connection((host, port), timeout=10)
    raw.sendall(struct.pack(">II", 8, 80877103))
    if recv_exact(raw, 1) != b"S":
        raise SystemExit("server refused TLS")
    ctx = ssl._create_unverified_context()
    sock = ctx.wrap_socket(raw, server_hostname=host)
    sock.settimeout(10)

    params = {"user": user, "database": database, "application_name": "axion-smoke"}
    body = struct.pack(">I", 196608) + b"".join(
        k.encode() + b"\0" + v.encode() + b"\0" for k, v in params.items()
    ) + b"\0"
    sock.sendall(struct.pack(">I", len(body) + 4) + body)

    nonce = base64.b64encode(os.urandom(18)).decode()
    escaped_user = user.replace("=", "=3D").replace(",", "=2C")
    client_first_bare = f"n={escaped_user},r={nonce}"
    client_first = "n,," + client_first_bare

    def wait_ready():
        rows = []
        while True:
            tag, payload = read_msg(sock)
            if tag == b"E":
                raise SystemExit(f"server error: {error_text(payload)}")
            if tag == b"R":
                code = struct.unpack(">I", payload[:4])[0]
                if code == 10:
                    mechanisms = payload[4:].split(b"\0")
                    if b"SCRAM-SHA-256" not in mechanisms:
                        raise SystemExit("server did not offer SCRAM-SHA-256")
                    data = b"SCRAM-SHA-256\0" + struct.pack(">I", len(client_first.encode())) + client_first.encode()
                    send_msg(sock, b"p", data)
                elif code == 11:
                    server_first = payload[4:].decode()
                    attrs = parse_attrs(server_first)
                    salt = base64.b64decode(attrs["s"])
                    iterations = int(attrs["i"])
                    combined_nonce = attrs["r"]
                    if not combined_nonce.startswith(nonce):
                        raise SystemExit("SCRAM nonce mismatch")
                    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
                    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
                    stored_key = hashlib.sha256(client_key).digest()
                    without_proof = f"c=biws,r={combined_nonce}"
                    auth_message = f"{client_first_bare},{server_first},{without_proof}".encode()
                    client_sig = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
                    proof = bytes(a ^ b for a, b in zip(client_key, client_sig))
                    client_final = without_proof + ",p=" + base64.b64encode(proof).decode()
                    send_msg(sock, b"p", client_final.encode())
                elif code == 12:
                    final = payload[4:].decode()
                    if not final.startswith("v="):
                        raise SystemExit(f"bad SCRAM server final: {final}")
                elif code == 0:
                    pass
                else:
                    raise SystemExit(f"unsupported auth code {code}")
            elif tag == b"D":
                n = struct.unpack(">H", payload[:2])[0]
                pos = 2; row = []
                for _ in range(n):
                    ln = struct.unpack(">i", payload[pos:pos+4])[0]; pos += 4
                    if ln < 0:
                        row.append("")
                    else:
                        row.append(payload[pos:pos+ln].decode()); pos += ln
                rows.append(row)
            elif tag == b"Z":
                return rows
            # Ignore S/K/N/T/C messages.

    wait_ready()
    send_msg(sock, b"Q", sql.encode() + b"\0")
    rows = wait_ready()
    try:
        send_msg(sock, b"X", b"")
    except OSError:
        pass
    for row in rows:
        print("|".join(row))

if __name__ == "__main__":
    main()
