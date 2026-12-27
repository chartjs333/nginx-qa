"""Create a fresh Server Edition Compose environment without printing secrets."""
import argparse
from pathlib import Path
import secrets
import os


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=Path(".env.server"))
    args = p.parse_args()
    fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as file:
        for name in ("NGINX_QA_DB_ADMIN_PASSWORD", "NGINX_QA_DB_PASSWORD",
                     "NGINX_QA_REDIS_PASSWORD", "NGINX_QA_GRAFANA_PASSWORD",
                     "NGINX_QA_SUPERVISOR_TOKEN"):
            file.write(f"{name}={secrets.token_hex(24)}\n")
        file.write("NGINX_QA_REPLICAS=2\nNGINX_QA_WORKERS=1\n")
    print(f"Created {args.output}; keep it private and back it up securely.")


if __name__ == "__main__":
    main()
