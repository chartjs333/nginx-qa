"""Render the public model catalog for the educational life course.

No credentials, Pods, or network actions. An administrator must approve the
image and provision one scoped token per node using the existing operator.
"""
import argparse
import json

from nginx_qa.temporal_twin_development import STAGES, topology
from nginx_qa.temporal_twin_operator import catalog


def render(image):
    nodes = set().union(*(topology(i)[0] for i in range(len(STAGES))))
    modules = {node: {"image": image, "health_port": 8080,
                      "command": ["python", "-m", "nginx_qa.temporal_twin_worker"]}
               for node in sorted(nodes)}
    catalog(modules)
    return modules


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="trusted server image; pin digest in production")
    args = parser.parse_args()
    print(json.dumps(render(args.image), indent=2))


if __name__ == "__main__":
    main()
