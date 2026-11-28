import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import time
import uuid


ROOT = Path(__file__).resolve().parents[1]


def _compose_prefix(project: str, compose_files: list[str]) -> list[str]:
    command = ["docker-compose", "-p", project]
    for compose_file in compose_files:
        path = Path(compose_file)
        if not path.is_absolute():
            path = ROOT / path
        command.extend(["-f", str(path)])
    return command


def _container_id(compose: list[str], service: str) -> str:
    result = subprocess.run(
        [*compose, "ps", "-q", service],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    container_ids = result.stdout.split()
    if len(container_ids) != 1:
        raise RuntimeError(
            f"expected one running container for {service}, found {len(container_ids)}"
        )
    return container_ids[0]


def _completed_records(path: Path) -> int:
    try:
        with path.open(encoding="utf-8") as results:
            return sum(1 for _ in results)
    except FileNotFoundError:
        return 0


def _wait_for_load_progress(
    process: subprocess.Popen[bytes],
    output_path: Path,
    target_records: int,
    timeout_s: float,
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"load runner exited before the kill point with {process.returncode}"
            )
        records = _completed_records(output_path)
        if records >= target_records:
            print(f"load_progress_records={records}")
            return
        time.sleep(0.1)
    raise TimeoutError(
        f"load runner did not record {target_records} responses within {timeout_s}s"
    )


def run(args: argparse.Namespace) -> int:
    compose = _compose_prefix(args.project, args.compose_file)
    service = args.service
    container_id = _container_id(compose, service)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    output_path = ROOT / "harness" / (
        f"load-results-chaos-{timestamp}-{uuid.uuid4().hex[:8]}.jsonl"
    )
    container_output_path = f"/workspace/harness/{output_path.name}"
    runner_command = [
        *compose,
        "--profile",
        "tests",
        "run",
        "--rm",
        "-v",
        f"{ROOT}:/workspace",
        "tests",
        "python",
        "harness/load_runner.py",
        "--requests",
        str(args.requests),
        "--concurrency",
        str(args.concurrency),
        "--max-connections",
        str(args.max_connections),
        "--replay-count",
        str(args.replay_count),
        "--output",
        container_output_path,
    ]
    runner_environment = os.environ.copy()
    runner_environment.pop("CHECKOUT_TEST_FAULT_POINT", None)
    process: subprocess.Popen[bytes] | None = None
    killed = False
    checker_status = 1
    load_status = 1

    try:
        print(f"chaos_target={service} container={container_id}")
        process = subprocess.Popen(
            runner_command,
            cwd=ROOT,
            env=runner_environment,
        )
        _wait_for_load_progress(
            process,
            output_path,
            args.kill_after_records,
            args.startup_timeout_s,
        )
        subprocess.run(
            ["docker", "kill", "-s", "SIGKILL", container_id],
            cwd=ROOT,
            check=True,
        )
        killed = True
        print("replica_killed=SIGKILL")
        load_status = process.wait()
        print(f"load_runner_exit={load_status}")

        print(f"waiting_for_drain_seconds={args.drain_seconds}")
        time.sleep(args.drain_seconds)
        checker = subprocess.run(
            [
                *compose,
                "--profile",
                "harness",
                "run",
                "--rm",
                "invariant-checker",
                "--drained",
            ],
            cwd=ROOT,
            env=runner_environment,
            check=False,
        )
        checker_status = checker.returncode
        print(f"drained_checker_exit={checker_status}")
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            process.wait(timeout=15)
        if killed:
            subprocess.run(
                [*compose, "up", "-d", service],
                cwd=ROOT,
                env=runner_environment,
                check=False,
            )

    print(f"results_file={output_path}")
    return int(load_status != 0 or checker_status != 0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Kill one replica during a load and verify drained invariants"
    )
    parser.add_argument("--project", required=True)
    parser.add_argument(
        "--compose-file",
        action="append",
        default=None,
        help="Compose file; repeat to add overrides",
    )
    parser.add_argument("--service", choices=("app-1", "app-2"), default="app-1")
    parser.add_argument("--requests", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=5000)
    parser.add_argument("--max-connections", type=int, default=5000)
    parser.add_argument("--replay-count", type=int, default=500)
    parser.add_argument("--kill-after-records", type=int, default=100)
    parser.add_argument("--startup-timeout-s", type=float, default=120)
    parser.add_argument("--drain-seconds", type=int, default=360)
    args = parser.parse_args()
    if not args.compose_file:
        args.compose_file = ["docker-compose.yml"]
    if min(
        args.requests,
        args.concurrency,
        args.max_connections,
        args.replay_count,
        args.kill_after_records,
        args.drain_seconds,
    ) < 1:
        parser.error("load sizes, kill threshold, and drain time must be positive")
    if args.startup_timeout_s <= 0:
        parser.error("startup timeout must be positive")
    return args


def main() -> int:
    return run(parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
