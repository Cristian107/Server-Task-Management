import json
import socket
import struct


HEADER_SIZE = 4
HEADER_FORMAT = "!I"
MAX_HEADER_SIZE = 64 * 1024
MAX_PAYLOAD_SIZE = 64 * 1024 * 1024
DEFAULT_TIMEOUT = 10


class ProtocolError(Exception):
    pass


class RemoteClosed(ConnectionError):
    pass


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = []
    remaining = size

    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise RemoteClosed("conexiunea a fost inchisa")
        chunks.append(chunk)
        remaining -= len(chunk)

    return b"".join(chunks)


def send_packet(
    sock: socket.socket,
    packet_type: str,
    body: dict | None = None,
    payload: bytes = b"",
) -> None:
    if body is None:
        body = {}
    if not isinstance(body, dict):
        raise TypeError("body trebuie sa fie dict")
    if payload is None:
        payload = b""
    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ProtocolError("payload prea mare")

    header = dict(body)
    header["type"] = packet_type
    header["payload_size"] = len(payload)

    encoded_header = json.dumps(
        header,
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode("utf-8")

    if len(encoded_header) > MAX_HEADER_SIZE:
        raise ProtocolError("header prea mare")

    sock.sendall(struct.pack(HEADER_FORMAT, len(encoded_header)))
    sock.sendall(encoded_header)
    if payload:
        sock.sendall(payload)


def receive_packet(sock: socket.socket) -> tuple[dict, bytes]:
    header_length_raw = _recv_exact(sock, HEADER_SIZE)
    header_length = struct.unpack(HEADER_FORMAT, header_length_raw)[0]

    if header_length <= 0 or header_length > MAX_HEADER_SIZE:
        raise ProtocolError("lungime header invalida")

    header_raw = _recv_exact(sock, header_length)
    try:
        header = json.loads(header_raw.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise ProtocolError("header JSON invalid") from exc

    if not isinstance(header, dict):
        raise ProtocolError("header-ul nu este obiect JSON")
    if not isinstance(header.get("type"), str):
        raise ProtocolError("tip mesaj lipsa sau invalid")

    payload_size = int(header.get("payload_size", 0))
    if payload_size < 0 or payload_size > MAX_PAYLOAD_SIZE:
        raise ProtocolError("lungime payload invalida")

    payload = _recv_exact(sock, payload_size) if payload_size else b""
    return header, payload


def request_response(
    host: str,
    port: int,
    packet_type: str,
    body: dict | None = None,
    payload: bytes = b"",
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[dict, bytes]:
    with socket.create_connection((host, int(port)), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send_packet(sock, packet_type, body, payload)
        return receive_packet(sock)

