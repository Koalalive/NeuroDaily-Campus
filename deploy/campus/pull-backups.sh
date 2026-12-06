#!/bin/bash
set -euo pipefail
umask 077

remote=${1:?Supply the SSH destination}
directory=${2:?Supply a local archive directory}
case "$remote" in -*) exit 2;; esac
mkdir -p "$directory"
ssh_options=(-o BatchMode=yes -o StrictHostKeyChecking=yes -o ConnectTimeout=10)
archive_dir=/var/backups/neurodaily-campus
names=$(ssh "${ssh_options[@]}" "$remote" "ls -1 '$archive_dir' | sort -r")
for name in $names; do
    [[ "$name" =~ ^campus-[0-9]{8}T[0-9]{6}Z\.cms$ ]] || continue
    [[ -f "$directory/$name" ]] && continue
    partial=$(mktemp "$directory/.backup.XXXXXX")
    trap 'rm -f "$partial"' EXIT
    scp -q "${ssh_options[@]}" "$remote:$archive_dir/$name" "$partial"
    remote_hash=$(ssh "${ssh_options[@]}" "$remote" "sha256sum '$archive_dir/$name'")
    local_hash=$(shasum -a 256 "$partial")
    [[ "${remote_hash%% *}" == "${local_hash%% *}" ]]
    mv -f "$partial" "$directory/$name"
    trap - EXIT
done
while IFS= read -r old; do
    [[ "$old" =~ ^campus-[0-9]{8}T[0-9]{6}Z\.cms$ ]] && rm -f "$directory/$old"
done < <(ls -1 "$directory" | sort -r | awk '/^campus-[0-9]+T[0-9]+Z\.cms$/ && ++count > 30')
