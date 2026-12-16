#!/usr/bin/env bash
set -euo pipefail

# Version fixe du dataset pour retrouver les mêmes 62 fichiers à chaque lancement.
repo=https://huggingface.co/datasets/Lichess/standard-chess-games
revision=de4e636eddf568a9394cc01fb0b9e1da04a6babf
partition=year=2025/month=09
dest="/chess/raw/$partition"
cd /downloads

hdfs dfs -mkdir -p "$dest"
# Une seule liste évite de démarrer une JVM Hadoop par fichier déjà importé.
listing=$(hdfs dfs -ls "$dest")
declare -A sizes=()
while read -r bytes path; do
    sizes["${path##*/}"]=$bytes
done < <(awk '$1 ~ /^-/ {print $5, $NF}' <<< "$listing")

for ((i=0; i<62; i++)); do
    printf -v file 'train-%05d-of-00062.parquet' "$i"
    part="$file.part"
    printf '[%d/62] %s\n' "$((i+1))" "$file"

    # Le pointeur Git LFS contient la taille et le SHA-256 du fichier original.
    pointer=$(curl -fsSL --retry 3 "$repo/raw/$revision/data/$partition/$file")
    bytes=$(awk '$1 == "size" {print $2}' <<< "$pointer")
    sha=$(sed -n 's/^oid sha256://p' <<< "$pointer")
    if ! [[ $bytes =~ ^[1-9][0-9]*$ && $sha =~ ^[0-9a-f]{64}$ ]]; then
        echo "Métadonnées LFS invalides pour $file" >&2
        exit 1
    fi

    if [[ -n ${sizes[$file]:-} ]]; then
        if [[ ${sizes[$file]} != "$bytes" ]]; then
            echo "Taille incorrecte dans HDFS pour $file, fichier conservé." >&2
            exit 1
        fi
        echo "Déjà importé."
        continue
    fi

    if [[ ! -f $part || $(stat -c %s "$part") != "$bytes" ]]; then
        curl -fsSL --retry 3 --continue-at - --output "$part" \
            "$repo/resolve/$revision/data/$partition/$file?download=true"
    fi
    if ! printf '%s  %s\n' "$sha" "$part" | sha256sum -c -; then
        echo "Fichier corrompu, relancer lichess-init pour le télécharger à nouveau." >&2
        rm -- "$part"
        exit 1
    fi

    # Hadoop renomme son fichier temporaire uniquement à la fin de la copie.
    if [[ -n ${sizes[$file._COPYING_]:-} ]]; then
        hdfs dfs -rm -f "$dest/$file._COPYING_"
    fi
    hdfs dfs -put "$part" "$dest/$file"
    [[ $(hdfs dfs -stat '%b' "$dest/$file") == "$bytes" ]]
    rm -- "$part"
done

echo "Import terminé : 62 fichiers Parquet dans $dest"
