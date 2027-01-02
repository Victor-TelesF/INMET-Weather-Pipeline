#!/usr/bin/env bash
# Entrada do contêiner: roda o pipeline com o usuário dono da pasta data/ do
# computador, para os arquivos gerados não ficarem do root.

set -euo pipefail

owner=$(stat -c '%u:%g' data)

# O Docker cria como root as pastas que faltam no computador. Alguns sistemas de
# arquivos não aceitam a troca de dono, e neles ela não é necessária.
mkdir -p data/raw/inmet data/processed
for folder in data/raw data/raw/inmet data/processed logs reports; do
    if [[ $(stat -c '%u' "$folder") == 0 ]]; then
        chown "$owner" "$folder" 2>/dev/null || true
    fi
done

exec setpriv --reuid="${owner%:*}" --regid="${owner#*:}" --clear-groups \
    ./run_pipeline.sh "$@"
