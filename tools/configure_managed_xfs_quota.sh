#!/usr/bin/env bash
# Configure and prove default user hard quotas on a NEW dedicated XFS mount.
# Never creates/formats a filesystem, migrates data, or changes an existing
# worker volume. Run as root on the Docker HOST before deploying the overlay.
set -euo pipefail
export LC_ALL=C
if [[ $# != 5 || "$1" != --confirm-empty || "$3" != --limit-mib ]]; then
    echo 'Usage: configure_managed_xfs_quota.sh --confirm-empty MOUNT --limit-mib MIB INODES' >&2
    exit 2
fi
mount_dir="$2"; limit="$4"; inodes="$5"
[[ $EUID == 0 && $mount_dir == /* && $mount_dir != / && ! -L "$mount_dir" ]]
[[ $limit =~ ^[0-9]+$ && $inodes =~ ^[0-9]+$ && $limit -ge 16 && $limit -le 1048576 && $inodes -ge 1000 && $inodes -le 1000000 ]]
[[ "$(realpath -e "$mount_dir")" == "$mount_dir" ]]
[[ "$(findmnt --mountpoint "$mount_dir" -n -o FSTYPE)" == xfs ]]
# Do not reconfigure an occupied filesystem or a shared host volume.
[[ -z "$(find "$mount_dir" -mindepth 1 -maxdepth 1 -print -quit)" ]]
state="$(xfs_quota -x -c 'state -u' "$mount_dir")"
grep -Eq 'Accounting:[[:space:]]+ON' <<<"$state"
grep -Eq 'Enforcement:[[:space:]]+ON' <<<"$state"
xfs_quota -x -c "limit -u bhard=${limit}m ihard=$inodes -d" "$mount_dir"
# Verify using a previously unseen unprivileged UID and two allocations
# individually below the limit, collectively above it. EDQUOT only, not ENOSPC.
probe="$(mktemp -d "$mount_dir/.quota-probe.XXXXXX")"
trap 'rm -rf -- "$probe"' EXIT
chown 59999:59999 "$probe"
chmod 0700 "$probe"
(cd "$probe" && setpriv --reuid=59999 --regid=59999 --clear-groups python3 - . "$limit") <<'PY'
import errno,os,sys
from pathlib import Path
root=Path(sys.argv[1]); size=int(sys.argv[2])*1024**2*3//5
def allocate(name):
    with (root/name).open("xb") as f:
        os.posix_fallocate(f.fileno(),0,size)
        os.fsync(f.fileno())
allocate("one")
try:
    allocate("two")
except OSError as e:
    if e.errno!=errno.EDQUOT:
        raise
else:
    raise SystemExit("Kernel quota not enforced: second allocation succeeded")
print("Verified kernel EDQUOT across multiple files")
PY
# Verify the default inode quota separately after removing the block probe.
rm -rf -- "$probe"
mkdir "$probe"
chown 59998:59998 "$probe"
chmod 0700 "$probe"
(cd "$probe" && setpriv --reuid=59998 --regid=59998 --clear-groups python3 - . "$inodes") <<'PYINODE'
import errno,os,sys
from pathlib import Path
root=Path(sys.argv[1]); limit=int(sys.argv[2])
for i in range(limit+1):
    try:
        fd=os.open(root/str(i),os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        os.close(fd)
    except OSError as e:
        if e.errno!=errno.EDQUOT or i<limit-2:
            raise
        print("Verified kernel inode EDQUOT")
        break
else:
    raise SystemExit("Kernel inode quota not enforced")
PYINODE
rm -rf -- "$probe"
trap - EXIT
install -d -m 0711 -o root -g root "$mount_dir/work"
install -d -m 0750 -o root -g 10001 "$mount_dir/results"
echo "Qualified XFS quota: $mount_dir; per UID ${limit} MiB / $inodes inodes"
