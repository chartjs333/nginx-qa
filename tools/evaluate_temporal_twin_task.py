"""Calculate an immutable physiology challenge from a native agent task.

Run in an explicitly assigned Git worktree. This helper has no role tokens,
network access or review authority. It does not certify the use of an AI model.
The real worker and both independent reviewers must inspect the equations.
"""
import argparse
from pathlib import Path
from nginx_qa.temporal_twin import canonical, decode, require, digest
from nginx_qa.temporal_twin_organs import organ_graph
from nginx_qa.temporal_twin_native import TASK, RESULT, PHYSIOLOGY_RESULT
from nginx_qa.temporal_twin_physiology import evaluate, challenge


def calculate(task):
    spec = task["physiology_challenge"]
    stage = task.get("development", {}).get("stage")
    require(spec["stage"] == stage, "PHYSIOLOGY_STAGE_MISMATCH")
    state = organ_graph(task["graph"], "2000-01-01T00:00:00.000000Z")
    report = evaluate(state, stage, spec["profile"], version=spec["model"])
    require(challenge(report) == spec, "PHYSIOLOGY_CHALLENGE_MISMATCH", 409)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--verify-only", action="store_true", help="independently verify committed result files")
    args = parser.parse_args()
    root = args.workspace.resolve(strict=True)
    task = root / TASK
    require(task.is_file() and not task.is_symlink() and task.stat().st_size <= 64*1024, "INVALID_PHYSIOLOGY_TASK")
    data = decode(task.read_bytes(), 64*1024)
    report = calculate(data)
    pairs = ((RESULT, data), (PHYSIOLOGY_RESULT, report))
    for name, expected in pairs:
        path = root / name
        require(not path.is_symlink(), "UNSAFE_RESULT_PATH")
        if args.verify_only:
            require(path.is_file() and path.stat().st_size <= 64*1024 and
                    canonical(decode(path.read_bytes(),64*1024)) == canonical(expected), "PHYSIOLOGY_RESULT_MISMATCH", 409)
        else:
            # Exclusive writes: a worker must consciously remove a rejected
            # artifact before recalculation. Never overwrite someone else's work.
            require(not path.exists(), "RESULT_ALREADY_EXISTS", 409)
    if not args.verify_only:
        for name, expected in pairs:
            with (root / name).open("x", encoding="utf-8") as f:
                f.write(canonical(expected,64*1024))
    print("Physiology reference calculation verified:", digest(report))


if __name__ == "__main__":
    main()
