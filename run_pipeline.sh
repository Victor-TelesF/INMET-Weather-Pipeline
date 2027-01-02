#!/usr/bin/env bash
# Executa o pipeline inteiro, do download à carga no PostgreSQL, e mostra o
# tempo de cada etapa. Para na primeira falha. No fim, mesmo com falha, gera o
# painel de monitoramento em reports/pipeline.html.
#
# Uso: ./run_pipeline.sh [ano ...]
# Sem anos, baixa os que faltam e processa e carrega todos.
#
# A imagem do Docker usa este mesmo script com PIPELINE_IN_CONTAINER=1: lá, o
# Compose já subiu o banco e passou as variáveis do .env.

set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

years=("$@")
in_container=${PIPELINE_IN_CONTAINER:-}
python=(uv run --locked --env-file .env python)
if [[ -n $in_container ]]; then
    python=(python)
fi
# As etapas gravam este código no log, para o painel juntá-las no mesmo pipeline.
export PIPELINE_RUN_ID
PIPELINE_RUN_ID="$(date +%Y%m%d-%H%M%S)-$$"
summary=()
current_step=""
step_start=0

format_time() {
    printf '%02d:%02d:%02d' $(($1 / 3600)) $(($1 % 3600 / 60)) $(($1 % 60))
}

run_step() {
    current_step=$1
    step_start=$SECONDS
    shift
    printf '\n=== %s ===\n' "$current_step"
    "$@"
    summary+=("$(format_time $((SECONDS - step_start)))  $current_step")
    current_step=""
}

# Roda também em caso de falha ou Ctrl+C, para mostrar onde parou.
show_summary() {
    printf '\n=== Tempo por etapa (h:min:s) ===\n'
    if ((${#summary[@]})); then
        printf '%s\n' "${summary[@]}"
    fi
    if [[ -n $current_step ]]; then
        echo "$(format_time $((SECONDS - step_start)))  $current_step (não terminou)"
    fi
    echo "$(format_time "$SECONDS")  Total"
}

run_module() {
    "${python[@]}" -m "inmet_weather_pipeline.$1" "${@:2}"
}

# Um erro no painel só gera um aviso: não muda o resultado do pipeline.
finish() {
    show_summary
    printf '\n=== Painel ===\n'
    if ! run_module dashboard; then
        echo "O painel não foi gerado." >&2
    elif [[ -n $in_container ]]; then
        echo "No seu computador, ele está em reports/pipeline.html, na pasta do projeto."
    fi
}

if [[ -z $in_container && ! -f .env ]]; then
    echo "Falta o .env: copie o .env.example e troque a senha." >&2
    exit 1
fi

trap finish EXIT

# O banco vem primeiro: um erro nele aparece logo, e não depois do processamento.
if [[ -z $in_container ]]; then
    run_step "Banco" docker compose up -d --wait
fi
run_step "Migrações" run_module migrate
run_step "Download" run_module download "${years[@]}"
run_step "Processamento" run_module process "${years[@]}"
run_step "Carga" run_module load "${years[@]}"
