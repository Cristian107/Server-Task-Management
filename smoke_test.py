import os
import socket
import subprocess
import sys
import time
from pathlib import Path


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def start_process(args: list[str], env: dict, cwd: Path) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, *args],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def run_client(args: list[str], env: dict, cwd: Path) -> tuple[int, str]:
    result = subprocess.run(
        [sys.executable, "client.py", *args],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=15,
    )
    return result.returncode, result.stdout


def main() -> int:
    cwd = Path(__file__).resolve().parent
    runtime = cwd / "runtime"
    runtime.mkdir(exist_ok=True)

    server_port = free_port()
    client1_port = free_port()
    client2_port = free_port()

    base_env = os.environ.copy()
    base_env.update(
        {
            "SERVER_HOST": "127.0.0.1",
            "SERVER_PORT": str(server_port),
            "REQUEST_TIMEOUT": "12",
            "WORKER_CONNECT_TIMEOUT": "3",
            "WORKER_RESPONSE_TIMEOUT": "12",
            "TASK_TIMEOUT": "12",
            "TASK_WORK_DIR": str(runtime),
            "PYTHONUNBUFFERED": "1",
        }
    )

    procs: list[subprocess.Popen] = []
    try:
        procs.append(start_process(["server.py"], base_env, cwd))
        time.sleep(0.8)

        env1 = base_env.copy()
        env1.update(
            {
                "CLIENT_NAME": "local-client1",
                "PROCESS_HOST": "127.0.0.1",
                "PROCESS_PORT": str(client1_port),
                "ADVERTISE_HOST": "127.0.0.1",
            }
        )
        env2 = base_env.copy()
        env2.update(
            {
                "CLIENT_NAME": "local-client2",
                "PROCESS_HOST": "127.0.0.1",
                "PROCESS_PORT": str(client2_port),
                "ADVERTISE_HOST": "127.0.0.1",
            }
        )

        procs.append(start_process(["client.py", "worker"], env1, cwd))
        procs.append(start_process(["client.py", "worker"], env2, cwd))
        time.sleep(1.2)

        checks = [
            ("clients", *run_client(["clients"], base_env, cwd)),
            ("task-1", *run_client(["submit", "tasks/exit_with_code.py", "0"], base_env, cwd)),
            ("task-2", *run_client(["submit", "tasks/exit_with_code.py", "7"], base_env, cwd)),
        ]

        for label, code, output in checks:
            print(f"--- {label} rc={code} ---")
            print(output.strip())
            if code != 0:
                return code

        combined = "\n".join(output for _, _, output in checks)
        if "local-client1" not in combined or "local-client2" not in combined:
            print("Round-robin-ul nu a atins ambii clienti.")
            return 1

        procs[-1].terminate()
        procs[-1].wait(timeout=5)
        time.sleep(0.5)
        code, output = run_client(["clients"], base_env, cwd)
        print(f"--- clients-after-stop rc={code} ---")
        print(output.strip())
        if code != 0:
            return code
        if "Clienti activi: 1" not in output or "local-client2" in output:
            print("Health-check-ul nu a eliminat clientul oprit.")
            return 1

        print("Smoke test OK: round-robin plus eliminare client oprit la listare.")
        return 0
    finally:
        for proc in reversed(procs):
            proc.terminate()
        for proc in reversed(procs):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
