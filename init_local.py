"""Create a local Docker secret once. Its value is never printed."""
from pathlib import Path
import secrets

if __name__ == "__main__":
    folder = Path(__file__).resolve().parent / ".local"
    folder.mkdir(exist_ok=True)
    path = folder / "minio_password"
    if not path.exists():
        with path.open("x", encoding="ascii") as f:
            f.write(secrets.token_urlsafe(32))
    if not path.is_file() or path.stat().st_size < 16:
        raise SystemExit("Check the local MinIO secret.")
    print("Local secret ready.")
