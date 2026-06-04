import os
import socket
import threading
import time
import uuid
from dataclasses import dataclass

from protocol import ProtocolError, receive_packet, send_packet


SERVER_HOST = os.getenv("SERVER_HOST", os.getenv("TCP_HOST", "127.0.0.1"))
SERVER_PORT = int(os.getenv("SERVER_PORT", os.getenv("TCP_PORT", "5000")))
WORKER_CONNECT_TIMEOUT = float(os.getenv("WORKER_CONNECT_TIMEOUT", "5"))
WORKER_RESPONSE_TIMEOUT = float(os.getenv("WORKER_RESPONSE_TIMEOUT", "60"))
HEALTH_CHECK_TIMEOUT = float(os.getenv("HEALTH_CHECK_TIMEOUT", "2"))


@dataclass
class ClientInfo:
    client_id: str
    name: str
    host: str
    port: int
    registered_at: float
    last_seen: float

    def to_dict(self) -> dict:
        return {
            "client_id": self.client_id,
            "name": self.name,
            "host": self.host,
            "port": self.port,
            "registered_at": int(self.registered_at),
            "last_seen": int(self.last_seen),
        }


class ClientRegistry:
    def __init__(self) -> None:
        self.clients: list[ClientInfo] = []
        self.round_robin_index = 0
        self.lock = threading.Lock()

    def register(self, name: str, host: str, port: int) -> ClientInfo:
        now = time.time()
        with self.lock:
            for client in self.clients:
                if client.host == host and client.port == port:
                    client.name = name
                    client.last_seen = now
                    print(f"[REGISTER] actualizat {client.name} {client.host}:{client.port}", flush=True)
                    return client

            client_id = uuid.uuid4().hex[:8]
            client = ClientInfo(client_id, name, host, port, now, now)
            self.clients.append(client)
            print(f"[REGISTER] {client.name} {client.host}:{client.port}", flush=True)
            return client

    def deregister(
        self,
        client_id: str | None = None,
        host: str | None = None,
        port: int | None = None,
    ) -> ClientInfo | None:
        with self.lock:
            for index, client in enumerate(self.clients):
                by_id = client_id and client.client_id == client_id
                by_address = host and port and client.host == host and client.port == port
                if by_id or by_address:
                    removed = self.clients.pop(index)
                    self._normalize_index()
                    print(f"[DEREGISTER] {removed.name} {removed.host}:{removed.port}", flush=True)
                    return removed
        return None

    def remove_failed(self, client: ClientInfo, reason: str) -> None:
        with self.lock:
            before = len(self.clients)
            self.clients = [item for item in self.clients if item.client_id != client.client_id]
            if len(self.clients) != before:
                self._normalize_index()
                print(f"[REMOVE] {client.name} eliminat: {reason}", flush=True)

    def choose_next(self) -> ClientInfo | None:
        with self.lock:
            if not self.clients:
                return None

            self._normalize_index()
            client = self.clients[self.round_robin_index]
            self.round_robin_index = (self.round_robin_index + 1) % len(self.clients)
            return client

    def count(self) -> int:
        with self.lock:
            return len(self.clients)

    def snapshot(self) -> list[dict]:
        with self.lock:
            return [client.to_dict() for client in self.clients]

    def items(self) -> list[ClientInfo]:
        with self.lock:
            return list(self.clients)

    def _normalize_index(self) -> None:
        if not self.clients:
            self.round_robin_index = 0
        elif self.round_robin_index >= len(self.clients):
            self.round_robin_index = 0


registry = ClientRegistry()


def _advertised_host(requested_host: str | None, peer_host: str) -> str:
    if not requested_host or requested_host in {"0.0.0.0", "::", "auto"}:
        return peer_host
    return requested_host


def _send_error(conn: socket.socket, message: str, code: str = "ERROR") -> None:
    send_packet(conn, "error", {"status": "error", "code": code, "message": message})


def _worker_is_alive(worker: ClientInfo) -> bool:
    try:
        with socket.create_connection(
            (worker.host, worker.port),
            timeout=HEALTH_CHECK_TIMEOUT,
        ) as worker_socket:
            worker_socket.settimeout(HEALTH_CHECK_TIMEOUT)
            send_packet(worker_socket, "health_check", {"server_time": int(time.time())})
            response, _ = receive_packet(worker_socket)
            return response.get("type") == "health_ok"
    except (OSError, TimeoutError, ConnectionError, ProtocolError):
        return False


def prune_inactive_clients() -> None:
    for worker in registry.items():
        if not _worker_is_alive(worker):
            registry.remove_failed(worker, "health check esuat")


def _dispatch_to_worker(worker: ClientInfo, submit_header: dict, task_payload: bytes) -> dict:
    task_id = uuid.uuid4().hex
    args = submit_header.get("args", [])
    if not isinstance(args, list):
        args = [str(args)]

    request = {
        "task_id": task_id,
        "task_name": submit_header.get("task_name", "task.bin"),
        "args": [str(arg) for arg in args],
    }

    print(
        f"[DISPATCH] task={request['task_name']} catre {worker.name} "
        f"({worker.host}:{worker.port})",
        flush=True,
    )

    with socket.create_connection(
        (worker.host, worker.port),
        timeout=WORKER_CONNECT_TIMEOUT,
    ) as worker_socket:
        worker_socket.settimeout(WORKER_RESPONSE_TIMEOUT)
        send_packet(worker_socket, "process_task", request, task_payload)
        response, _ = receive_packet(worker_socket)

    if response.get("type") != "process_result":
        raise ProtocolError("worker-ul nu a trimis process_result")

    response["worker"] = worker.to_dict()
    return response


def _handle_register(conn: socket.socket, peer: tuple, header: dict) -> None:
    port = int(header.get("port", 0))
    if port <= 0:
        _send_error(conn, "port procesare invalid", "INVALID_PORT")
        return

    name = str(header.get("name") or f"client-{peer[0]}:{port}")
    host = _advertised_host(header.get("host"), peer[0])
    client = registry.register(name, host, port)

    send_packet(
        conn,
        "registered",
        {
            "status": "ok",
            "client": client.to_dict(),
            "active_clients": registry.snapshot(),
        },
    )


def _handle_deregister(conn: socket.socket, peer: tuple, header: dict) -> None:
    port = int(header.get("port", 0) or 0)
    host = _advertised_host(header.get("host"), peer[0]) if port else None
    removed = registry.deregister(header.get("client_id"), host, port)
    status = "ok" if removed else "not_found"
    send_packet(conn, "deregistered", {"status": status})


def _handle_submit(conn: socket.socket, header: dict, payload: bytes) -> None:
    if not payload:
        _send_error(conn, "task-ul nu contine cod binar", "EMPTY_TASK")
        return

    attempts = registry.count()
    if attempts == 0:
        _send_error(conn, "nu exista clienti activi", "NO_ACTIVE_CLIENTS")
        return

    failed_workers: list[str] = []
    for _ in range(attempts):
        worker = registry.choose_next()
        if worker is None:
            break

        try:
            result = _dispatch_to_worker(worker, header, payload)
            print(
                f"[RESULT] task={header.get('task_name')} worker={worker.name} "
                f"exit_code={result.get('exit_code')}",
                flush=True,
            )
            send_packet(
                conn,
                "task_result",
                {
                    "status": result.get("status", "ok"),
                    "message": result.get("message", ""),
                    "task_id": result.get("task_id"),
                    "task_name": header.get("task_name", "task.bin"),
                    "exit_code": result.get("exit_code"),
                    "worker": result["worker"],
                    "failed_workers": failed_workers,
                },
            )
            return
        except (OSError, TimeoutError, ConnectionError, ProtocolError) as exc:
            failed_workers.append(worker.name)
            registry.remove_failed(worker, str(exc))

    _send_error(
        conn,
        "niciun client de procesare disponibil dupa eliminarea celor cazuti",
        "WORKERS_UNAVAILABLE",
    )


def handle_connection(conn: socket.socket, peer: tuple) -> None:
    with conn:
        try:
            header, payload = receive_packet(conn)
            packet_type = header.get("type")

            if packet_type == "register":
                _handle_register(conn, peer, header)
            elif packet_type == "deregister":
                _handle_deregister(conn, peer, header)
            elif packet_type == "submit_task":
                _handle_submit(conn, header, payload)
            elif packet_type == "list_clients":
                prune_inactive_clients()
                send_packet(conn, "clients", {"status": "ok", "clients": registry.snapshot()})
            else:
                _send_error(conn, f"tip mesaj necunoscut: {packet_type}", "UNKNOWN_PACKET")
        except Exception as exc:
            try:
                _send_error(conn, str(exc), "SERVER_EXCEPTION")
            except Exception:
                pass
            print(f"[ERROR] {peer}: {exc}", flush=True)


def main() -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((SERVER_HOST, SERVER_PORT))
    server.listen()

    print("=" * 64, flush=True)
    print(f"SERVER DISTRIBUIRE PROCESARE pornit pe {SERVER_HOST}:{SERVER_PORT}", flush=True)
    print("Protocol: TCP, header JSON incadrat + payload binar", flush=True)
    print("=" * 64, flush=True)

    try:
        while True:
            conn, peer = server.accept()
            thread = threading.Thread(target=handle_connection, args=(conn, peer), daemon=True)
            thread.start()
    except KeyboardInterrupt:
        print("\n[SERVER] oprire", flush=True)
    finally:
        server.close()


if __name__ == "__main__":
    main()
