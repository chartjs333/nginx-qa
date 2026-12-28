#!/usr/bin/env bash
# Ephemeral GitHub-hosted Linux qualification. Never chooses host devices.
set -euo pipefail
root="$(mktemp -d)"
cleanup() {
    sudo umount "$root/a" 2>/dev/null || true
    sudo umount "$root/b" 2>/dev/null || true
    if mountpoint -q "$root/a" || mountpoint -q "$root/b"; then
        echo "Temporary quota mount still active, refusing deletion" >&2
        return 1
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT
for slot in a b; do
    mkdir "$root/$slot"
    fallocate -l 512M "$root/$slot.img"
    mkfs.xfs -q -f "$root/$slot.img"
    sudo mount -o loop,uquota,nodev,nosuid "$root/$slot.img" "$root/$slot"
    sudo bash tools/configure_managed_xfs_quota.sh --confirm-empty "$root/$slot" --limit-mib 16 1000
done
echo "Both dedicated persistent filesystems enforced a hard multi-file quota"
