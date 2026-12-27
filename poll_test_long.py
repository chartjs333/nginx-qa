"""Poll a registered agent queue without destructive delivery."""
from tools.agent_delivery import poll_from_env

if __name__ == "__main__":
    raise SystemExit(poll_from_env(interval=300, attempts=None))
