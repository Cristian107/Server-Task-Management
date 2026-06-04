import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from protocol import ProtocolError, receive_packet, request_response, send_packet


SERVER_HOST = os.getenv("SERVER_HOST", os.getenv("TCP_HOST", "127.0.0.1"))
SERVER_PORT = int(os.getenv("SERVER_PORT", os.getenv("TCP_PORT", "5000")))
PROCESS_HOST = os.getenv("PROCESS_HOST", "127.0.0.1")
PROCESS_PORT = int(os.getenv("PROCESS_PORT", "0"))
ADVERTISE_HOST = os.getenv("ADVERTISE_HOST") or (
    "127.0.0.1" if PROCESS_HOST in {"0.0.0.0", "::"} else PROCESS_HOST
)
CLIENT_NAME = os.getenv("CLIENT_NAME", socket.gethostname())
TASK_TIMEOUT = float(os.getenv("TASK_TIMEOUT", "30"))
REQUEST_TIMEOUT = float(os.getenv("REQUEST_TIMEOUT", "90"))
TASK_WORK_DIR = os.getenv("TASK_WORK_DIR")


class Processor:
    def __init__(self) -> None:
        self.server_socket: socket.socket | None = None
        self.actual_port: int | None = None
        self.thread: threading.Thread | None = None
        self.running = threading.Event()

    def start(self) -> int:
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((PROCESS_HOST, PROCESS_PORT))
        self.server_socket.listen()
        self.actual_port = self.server_socket.getsockname()[1]
        self.running.set()
        self.thread = threading.Thread(target=self._accept_loop, daemon=True)
        self.thread.start()
        print(f"[{CLIENT_NAME}] ascult procesari pe {PROCESS_HOST}:{self.actual_port}", flush=True)
        return self.actual_port

    def stop(self) -> None:
        self.running.clear()
        if self.server_socket:
            try:
                self.server_socket.close()
            except OSError:
                pass

    def _accept_loop(self) -> None:
        assert self.server_socket is not None
        while self.running.is_set():
            try:
                conn, peer = self.server_socket.accept()
            except OSError:
                break

            thread = threading.Thread(target=handle_processing_request, args=(conn, peer), daemon=True)
            thread.start()


def _safe_task_name(name: str | None) -> str:
    candidate = os.path.basename(name or "task.bin")
    if not candidate or candidate in {".", ".."}:
        return "task.bin"
    return candidate


def execute_task(header: dict, payload: bytes) -> tuple[str, int, str]:
    if not payload:
        return "error", 125, "payload gol"

    task_name = _safe_task_name(header.get("task_name"))
    args = header.get("args", [])
    if not isinstance(args, list):
        args = [str(args)]
    args = [str(arg) for arg in args]

    base_dir = TASK_WORK_DIR
    if base_dir:
        os.makedirs(base_dir, exist_ok=True)
        temp_dir = tempfile.mkdtemp(prefix="cluster-task-", dir=base_dir)
    else:
        temp_dir = tempfile.mkdtemp(prefix="cluster-task-")

    task_path = os.path.join(temp_dir, task_name)
    try:
        with open(task_path, "wb") as file:
            file.write(payload)

        if not task_path.endswith(".py") and os.name != "nt":
            os.chmod(task_path, 0o755)

        if task_path.endswith(".py"):
            command = [sys.executable, task_path, *args]
        else:
            command = [task_path, *args]

        print(f"[{CLIENT_NAME}] rulez: {' '.join(command)}", flush=True)
        completed = subprocess.run(command, cwd=temp_dir, timeout=TASK_TIMEOUT)
        return "ok", int(completed.returncode), "task executat"
    except subprocess.TimeoutExpired:
        return "error", 124, f"task oprit dupa timeout ({TASK_TIMEOUT}s)"
    except OSError as exc:
        return "error", 126, f"nu pot executa task-ul: {exc}"
    except Exception as exc:
        return "error", 127, f"eroare task: {exc}"
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def handle_processing_request(conn: socket.socket, peer: tuple) -> None:
    with conn:
        try:
            header, payload = receive_packet(conn)
            if header.get("type") == "health_check":
                send_packet(
                    conn,
                    "health_ok",
                    {"status": "ok", "client_name": CLIENT_NAME},
                )
                return

            if header.get("type") != "process_task":
                send_packet(conn, "process_result", {"status": "error", "exit_code": 127})
                return

            print(
                f"[{CLIENT_NAME}] task primit de la server: "
                f"{header.get('task_name')} args={header.get('args', [])}",
                flush=True,
            )
            status, exit_code, message = execute_task(header, payload)
            send_packet(
                conn,
                "process_result",
                {
                    "status": status,
                    "task_id": header.get("task_id"),
                    "exit_code": exit_code,
                    "message": message,
                    "client_name": CLIENT_NAME,
                },
            )
        except Exception as exc:
            try:
                send_packet(
                    conn,
                    "process_result",
                    {"status": "error", "exit_code": 127, "message": str(exc)},
                )
            except Exception:
                pass
            print(f"[{CLIENT_NAME}] eroare procesare de la {peer}: {exc}", flush=True)


def register(port: int) -> dict:
    header, _ = request_response(
        SERVER_HOST,
        SERVER_PORT,
        "register",
        {"name": CLIENT_NAME, "host": ADVERTISE_HOST, "port": port},
        timeout=REQUEST_TIMEOUT,
    )
    if header.get("type") == "error":
        raise ProtocolError(header.get("message", "eroare register"))
    print(f"[{CLIENT_NAME}] inregistrat la server ca {ADVERTISE_HOST}:{port}", flush=True)
    return header.get("client", {})


def deregister(client_info: dict | None, port: int) -> None:
    body = {"host": ADVERTISE_HOST, "port": port}
    if client_info and client_info.get("client_id"):
        body["client_id"] = client_info["client_id"]

    try:
        request_response(
            SERVER_HOST,
            SERVER_PORT,
            "deregister",
            body,
            timeout=10,
        )
        print(f"[{CLIENT_NAME}] deregistrat", flush=True)
    except Exception as exc:
        print(f"[{CLIENT_NAME}] deregistrare esuata: {exc}", flush=True)


def submit_task(task_file: str, args: list[str]) -> int:
    path = Path(task_file)
    if not path.is_file():
        print(f"Task-ul nu exista: {path}", flush=True)
        return 2

    payload = path.read_bytes()
    header, _ = request_response(
        SERVER_HOST,
        SERVER_PORT,
        "submit_task",
        {
            "task_name": path.name,
            "args": args,
            "requester": CLIENT_NAME,
        },
        payload,
        timeout=REQUEST_TIMEOUT,
    )

    if header.get("type") == "error":
        print(f"EROARE SERVER: {header.get('message')}", flush=True)
        return 1

    worker = header.get("worker", {})
    print("=" * 60, flush=True)
    print("REZULTAT TASK", flush=True)
    print(f"task: {header.get('task_name')}", flush=True)
    print(f"worker: {worker.get('name')} ({worker.get('host')}:{worker.get('port')})", flush=True)
    print(f"status worker: {header.get('status')}", flush=True)
    print(f"exit code: {header.get('exit_code')}", flush=True)
    if header.get("failed_workers"):
        print(f"clienti eliminati inainte de reusita: {header.get('failed_workers')}", flush=True)
    print("=" * 60, flush=True)
    return 0


def list_clients() -> int:
    header, _ = request_response(
        SERVER_HOST,
        SERVER_PORT,
        "list_clients",
        timeout=REQUEST_TIMEOUT,
    )
    if header.get("type") == "error":
        print(f"EROARE SERVER: {header.get('message')}", flush=True)
        return 1

    clients = header.get("clients", [])
    print(f"Clienti activi: {len(clients)}", flush=True)
    for client in clients:
        print(
            f"- {client['name']} {client['host']}:{client['port']} "
            f"id={client['client_id']}",
            flush=True,
        )
    return 0


def worker_main(interactive: bool = False) -> int:
    processor = Processor()
    client_info = None
    port = processor.start()

    try:
        client_info = register(port)
        if interactive:
            interactive_loop()
        else:
            print(f"[{CLIENT_NAME}] worker activ. Ctrl+C pentru oprire.", flush=True)
            while True:
                time.sleep(1)
    except KeyboardInterrupt:
        print(f"\n[{CLIENT_NAME}] oprire client", flush=True)
    finally:
        deregister(client_info, port)
        processor.stop()

    return 0


def interactive_loop() -> None:
    print("Comenzi: submit <fisier> [arg...], clients, exit", flush=True)
    while True:
        line = input(f"{CLIENT_NAME}> ").strip()
        if not line:
            continue
        if line.lower() in {"exit", "quit"}:
            return
        if line.lower() == "clients":
            list_clients()
            continue
        if line.startswith("submit "):
            parts = line.split()
            submit_task(parts[1], parts[2:])
            continue
        print("Comanda necunoscuta. Foloseste: submit <fisier> [arg...], clients, exit", flush=True)


def print_usage() -> None:
    print("Utilizare:")
    print("  python client.py worker")
    print("  python client.py interactive")
    print("  python client.py submit <fisier_task> [arg1 arg2 ...]")
    print("  python client.py clients")


def main() -> int:
    if len(sys.argv) == 1:
        return worker_main(interactive=True)

    command = sys.argv[1].lower()
    if command == "worker":
        return worker_main(interactive=False)
    if command == "interactive":
        return worker_main(interactive=True)
    if command == "submit":
        if len(sys.argv) < 3:
            print_usage()
            return 2
        return submit_task(sys.argv[2], sys.argv[3:])
    if command == "clients":
        return list_clients()

    print_usage()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
