"""Windows entry point. Exit before starting Docker when the US market is closed."""
import argparse
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
import os
import subprocess
import sys
import uuid
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent
RUN = ROOT / "runtime"
NY = ZoneInfo("America/New_York")
UTC = timezone.utc
COMPOSE = ["docker", "compose", "-f", "compose.yaml", "-f", "compose.airflow.yaml"]


@lru_cache(maxsize=3)
def calendar(year, category):
    import holidays
    return holidays.financial_holidays("NYSE", years=[year], categories=category)


def market_slot(now):
    if now.tzinfo is None:
        raise ValueError("Timezone required")
    local = now.astimezone(NY)
    if local.weekday() >= 5 or not 30 <= local.minute < 45 or not 9 <= local.hour <= 15:
        return None
    day = local.date()
    if day in calendar(day.year, "public"):
        return None
    if local.hour >= 13 and day in calendar(day.year, "half_day"):
        return None
    return local.replace(minute=30, second=0, microsecond=0).astimezone(UTC)


def now():
    return datetime.now(UTC)


def note(message):
    line = f"{now().isoformat(timespec='seconds')} {message}"
    log = RUN / "hourly.log"
    if log.exists() and log.stat().st_size > 300_000:
        log.replace(RUN / "hourly.previous.log")
    with log.open("a", encoding="utf8") as out:
        print(line, file=out)
    if sys.stdout:
        print(line, flush=True)


def command(args, log, timeout=140, data=None, capture=False):
    result = subprocess.run(args, cwd=ROOT, stdout=subprocess.PIPE if capture else log,
                            input=data, stdin=None if data else subprocess.DEVNULL, stderr=log,
                            check=True, timeout=timeout,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return result.stdout.decode().splitlines() if capture else None


def launch(slot, check, log):
    from stock_key import get_key
    key = "pipe-check" if check else get_key()
    if not key:
        raise RuntimeError("Missing credential. Run stock_key.py setup.")
    mode = "check" if check else "hourly"
    note(f"START {mode}")
    try:
        command(["docker", "info", "--format", "{{.ServerVersion}}"], log, 25)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        command(["docker", "desktop", "start", "--timeout", "120"], log, 150)
    existing = command(COMPOSE + ["ps", "--services", "--status", "running"], log, capture=True)
    started = [s for s in ("kafka", "minio") if s not in existing]
    try:
        command(COMPOSE + ["up", "-d", "--wait", "--wait-timeout", "120", "kafka", "minio"], log, 155)
        if not check and market_slot(now()) != slot:
            raise RuntimeError("Capture slot expired during startup")
        deadline = int((slot + timedelta(minutes=15)).timestamp()) if slot else 0
        run_id = uuid.uuid4().hex
        command(COMPOSE + ["run", "--rm", "--no-deps", "-T", "-e", f"LAB_MODE={mode}",
                           "-e", f"LAB_UNTIL={deadline}", "-e", f"LAB_RUN_ID={run_id}", "airflow"],
                log, 1080, data=(key + "\n").encode("ascii"))
        if (RUN / "airflow.done").read_text().strip() != run_id:
            raise RuntimeError("Airflow did not finish this export")
        python = Path(sys.executable).with_name("python.exe")
        command([str(python), "-B", "verify.py"], log, 150)
        if not check:
            (RUN / "last_slot.txt").write_text(slot.isoformat(), encoding="ascii")
    finally:
        if started:
            command(COMPOSE + ["stop", *started], log, 90)
    note(f"SUCCESS {mode} - Airflow export verified, run={run_id}")
    if (ROOT / ".local/powerbi.enabled").exists():
        publish_powerbi(run_id, log)
    else:
        note("SKIP Power BI - run powerbi/setup_localdb.ps1 to enable")


def publish_powerbi(run_id, log):
    """Publish only the verified export, after releasing Docker resources."""
    shell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    args = [str(shell), "-NoLogo", "-NoProfile", "-NonInteractive", "-File",
            str(ROOT / "powerbi/publish.ps1"), "-RunId", run_id]
    try:
        command(args, log, 100)
    except (OSError, subprocess.SubprocessError):
        raise RuntimeError("Power BI publication failed after verified Airflow export") from None
    note(f"SUCCESS Power BI LocalDB run={run_id}")


def main(check=False):
    RUN.mkdir(exist_ok=True)
    try:
        slot = market_slot(now())
        if not check:
            if not slot:
                note("SKIP outside market window")
                return 0
            last = RUN / "last_slot.txt"
            if last.exists() and last.read_text().strip() == slot.isoformat():
                note("SKIP slot already completed")
                return 0
        import msvcrt
        with (RUN / "hourly.lock").open("a+b") as lock:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            with (RUN / "hourly-details.log").open("wb") as log:
                launch(slot, check, log)
        return 0
    except Exception as exc:
        reason = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
        note(f"FAILED {reason} - see runtime/hourly-details.log")
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="Exercise the DAG on saved data, no API or new messages")
    sys.exit(main(parser.parse_args().check))
