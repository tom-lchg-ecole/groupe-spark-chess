#!/usr/bin/env bash
set -euo pipefail

archive=lichess_db_standard_rated_2026-11.pgn.zst
url="https://database.lichess.org/standard/$archive"
expected_bytes=30885485643
expected_sha256=6e38c29d29932374257debcf3cf8aab1c19d4aa4f5cccb798a370b9771530774
local_archive="/downloads/$archive"
partial_archive="$local_archive.part"
hdfs_archive="/chess/raw/$archive"

if hdfs dfs -test -e "$hdfs_archive"; then
    actual_bytes=$(hdfs dfs -stat '%b' "$hdfs_archive")
    if [[ "$actual_bytes" != "$expected_bytes" ]]; then
        printf 'Taille inattendue dans HDFS pour %s (%s octets). Import arrêté.\n' \
            "$hdfs_archive" "$actual_bytes" >&2
        exit 1
    fi
    printf 'Archive déjà présente dans HDFS sous %s\n' "$hdfs_archive"
    exit 0
fi

if [[ ! -f "$local_archive" ]]; then
    if [[ ! -f "$partial_archive" ]] || [[ $(stat -c '%s' "$partial_archive") != "$expected_bytes" ]]; then
        curl --fail --location --show-error --continue-at - --output "$partial_archive" "$url"
    fi
    archive_to_check="$partial_archive"
else
    archive_to_check="$local_archive"
fi

if ! printf '%s  %s\n' "$expected_sha256" "$archive_to_check" | sha256sum -c -; then
    printf 'Archive invalide. Supprimer %s puis relancer le service.\n' "$archive_to_check" >&2
    exit 1
fi
if [[ "$archive_to_check" == "$partial_archive" ]]; then
    mv -- "$partial_archive" "$local_archive"
fi

# Hadoop publie le fichier final après le transfert via son fichier temporaire.
hdfs dfs -rm -f "$hdfs_archive._COPYING_"
hdfs dfs -put "$local_archive" "$hdfs_archive"
[[ $(hdfs dfs -stat '%b' "$hdfs_archive") == "$expected_bytes" ]]
printf 'Archive importée dans HDFS sous %s\n' "$hdfs_archive"
