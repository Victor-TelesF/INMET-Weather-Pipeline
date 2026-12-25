# inmet_weather_pipeline

[![Python 3.14](https://img.shields.io/badge/Python-3.14-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![uv](https://img.shields.io/badge/uv-Astral-6E56CF?style=flat-square&logo=astral&logoColor=white)](https://docs.astral.sh/uv/)
[![Polars](https://img.shields.io/badge/Polars-2.2+-CD792C?style=flat-square&logo=polars&logoColor=white)](https://pola.rs/)
[![pytest](https://img.shields.io/badge/Tests-pytest-0A9EDC?style=flat-square&logo=pytest&logoColor=white)](#testes)

Pipeline de engenharia de dados meteorológicos para as estações automáticas do **INMET**. Processa séries históricas anuais em lote com leitura sob demanda, padronização de esquemas entre perfis históricos, rastreabilidade por arquivo e persistência em Parquet, preparando a carga idempotente no **PostgreSQL**.

## Estado do pipeline

```mermaid
flowchart LR
    portal["Portal INMET<br/>ZIPs anuais"] --> dl["Download<br/>InmetDownloader"]
    dl --> raw["CSVs INMET<br/>data/raw/inmet/"]
    raw --> ext["Extract<br/>InmetExtractor"]
    ext --> trf["Transform: tipos<br/>InmetTransformer"]
    trf --> qa["Transform: qualidade<br/>(planejada)"]
    qa --> pq["ParquetWriter<br/>data/processed/"]
    pq --> load["Load<br/>psycopg 3 + COPY"]
    load --> pg["PostgreSQL"]

    classDef done fill:#065f46,stroke:#10b981,color:#ecfdf5;
    classDef plan fill:#0f172a,stroke:#38bdf8,stroke-dasharray:5 4,color:#e2e8f0;
    class dl,ext,trf,pq done;
    class qa,load,pg plan;
```

| Etapa | Estado | Responsabilidade |
| --- | --- | --- |
| **0. Download** | Implementada | Obtenção dos ZIPs anuais do portal (`InmetDownloader`), um ano por vez, com retomada após interrupção e extração dos CSVs em `data/raw/inmet/<ano>/`. |
| **1. Extract** | Implementada | Descoberta anual de CSVs (`find_csv_paths`), validação estrutural e de código WMO, leitura sob demanda (`InmetExtractor`) e resumo de execução no log. |
| **2a. Transform — Tipos e esquema** | Implementada | Padronização dos perfis históricos (2000–2015 e 2020+), tipagem Polars (`OUTPUT_SCHEMA`), `observed_at` em UTC, metadados tipados (`StationMetadata`), linhagem (`file_id`) e resumo de execução no log. |
| **2b. Transform — Qualidade** | Planejada | Limites físicos por variável, ajuste de escala da radiação, quarentena e vínculo com linha de origem. |
| **2c. Transform — Parquet** | Implementada | Gravação atômica (`ParquetWriter`) de observações por arquivo e metadados consolidados por ano em `data/processed/`, com resumo de execução no log. |
| **3. Modelagem SQL** | Arquitetura definida | Esquemas `core` (`stations`, `source_files`, `observations`) e `analytics` (views), restrições e migrações versionadas. |
| **4. Load** | Planejada | Carga transacional e idempotente de `data/processed/` para o PostgreSQL via `psycopg 3` (`COPY`). |
| **5. Integração e Observabilidade** | Parcial | Tempo, CPU, RAM e desfecho de cada execução já vão para o log. Faltam coleta automática, CLI local unificada, Docker Compose para o PostgreSQL, CI e métricas de vazão e qualidade. |

## Início rápido

Requer **Python 3.14** e **[uv](https://docs.astral.sh/uv/)**.

1. Instale as dependências na raiz do repositório:

   ```bash
   uv sync --locked
   ```

2. Baixe os CSVs do [portal de dados históricos do INMET](https://portal.inmet.gov.br/dadoshistoricos/) para `data/raw/inmet/<ano>/`:

   ```bash
   uv run --locked python -m inmet_weather_pipeline.download 2005 2024
   ```

3. Processe os anos baixados (Extract → Transform → Parquet), sem acessar a rede:

   ```bash
   uv run --locked python -m inmet_weather_pipeline.process 2005 2024
   ```

Sem informar anos, `download` busca de 2000 até o ano atual (cerca de 1,8 GB de ZIPs e 7,5 GB de CSVs) e `process` processa todas as pastas de ano existentes.

- **Interrupção:** se o download parar no meio, rode o mesmo comando; ele continua de onde parou. O que está incompleto fica em `data/raw/inmet/.download/`, e a pasta do ano só aparece quando está completa.
- **Anos já baixados** não são baixados nem alterados. O INMET atualiza o ano corrente ao longo do ano; para renová-lo, apague `data/raw/inmet/<ano>/` e `data/processed/observations/<ano>/`, baixe e processe de novo. Sem apagar a segunda, Parquets antigos podem sobrar, porque o nome deles inclui a data final do CSV.
- **Reprocessar** um ano substitui os Parquets dos mesmos arquivos.
- **Logs:** cada comando grava no próprio arquivo, `logs/download.log` ou `logs/process.log`. Não rode o mesmo comando duas vezes ao mesmo tempo.

As mesmas etapas podem ser usadas em código:

```python
from inmet_weather_pipeline.download.downloader import InmetDownloader
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution
from inmet_weather_pipeline.process import process_year

configure_logging()  # grava em logs/inmet_weather_pipeline.log; use name= para mudar

with log_execution("meu_script"):  # registra início, fim e erros
    for year in InmetDownloader([2005, 2024]).iter_years():
        process_year(year)
```

> [!NOTE]
> `DataPaths` utiliza caminhos relativos ao diretório de trabalho. Execute sempre a partir da raiz do repositório para preservar caminhos relativos de origem (`source_path`).

## Arquitetura e contratos

O pipeline opera **sob demanda**: cada CSV é lido, validado, transformado e persistido um por vez, mantendo o consumo de memória constante ao longo do lote. As etapas não importam umas às outras: compartilham só `contracts/`, `config.py` e `exceptions.py`, e quem as encadeia é `process.py`.

| Camada | Entrada | Saída | Política de falhas |
| --- | --- | --- | --- |
| `InmetDownloader` | ZIPs anuais do portal do INMET | CSVs em `data/raw/inmet/<ano>/` e `Iterator[int]` com os anos disponíveis | Falhas de rede e ZIP inválido têm até 5 tentativas; ano não publicado (404) tem só uma. Em ambos, o ano é pulado com `warning` e o lote segue. Erros de disco interrompem o lote. |
| `InmetExtractor` | CSVs Latin-1 (`;`) em `data/raw/inmet/<ano>/` | `Iterator[InmetFileRecord]` (texto bruto) | Erros recuperáveis (nome, data, estrutura, WMO divergente) geram `warning` e o lote segue; pasta ausente/vazia falha explicitamente. |
| `InmetTransformer` | `Iterator[InmetFileRecord]` | `Iterator[TransformedFile]` (`pl.DataFrame` + `StationMetadata`) | Esquema fora da spec (`InvalidInmetSchemaError`) pula o arquivo com `warning`; valores inválidos viram `null` com `warning`; `-9999` e `""` viram `null` sem log. |
| `ParquetWriter` | `Iterator[TransformedFile]` | Parquets em `data/processed/` | Escrita atômica (`.parquet.tmp` → `.parquet`); falhas de I/O interrompem o lote com `error` no log sem deixar arquivos parciais. |

### Resumos de execução

Ao fim de um lote completo, cada etapa registra um resumo `INFO`, e `process_year` registra o do ano:

```text
Execução iniciada | comando=process | anos=1
Extração concluída | ano=2010 | arquivos=446 | aceitos=446 | rejeitados=0 | duplicatas=0 | linhas=3844440 | tempo=4.0s | cpu=4.0s
Transformação concluída | arquivos=446 | tempo=17.6s | cpu=31.2s
Gravação concluída | arquivos=446 | linhas=3844440 | tempo=1.6s | cpu=5.7s
Ano processado | ano=2010 | arquivos=446 | tempo=23.7s | cpu=41.5s | uso_cpu=175% | pico_ram=156MB
Execução concluída | comando=process | anos=1 | tempo=23.7s | cpu=41.5s | pico_ram=156MB
```

| Campo | Significado |
| --- | --- |
| `tempo` | Nas etapas, só o trabalho da própria etapa, sem a espera pelas outras. No ano e na execução, o tempo total. |
| `cpu` | Tempo de processador somado de todas as threads; pode passar do `tempo`. |
| `uso_cpu` | `cpu / tempo`. 100% equivale a um núcleo. |
| `pico_ram` | Maior uso de RAM desde o início do processo, só no Linux (inclui WSL). |

A execução que não termina fica identificada: Ctrl+C gera `WARNING` (`Execução interrompida pelo usuário`) e um erro gera `ERROR` (`Execução falhou`, com o traceback). Se o processo for morto, só a linha de início aparece. Em nenhum desses casos sai o resumo do ano em andamento.

Para comparar os anos:

```bash
grep -h "Ano processado" logs/*.log* | sed 's/.*Ano processado | //' | column -t -s '|'
```

### Contratos de saída (`contracts/schema.py`)

- **`observations/<ano>/<nome_do_csv>.parquet`** (`OUTPUT_SCHEMA`): 20 colunas — `station_code` (`String`), `file_id` (`String`), `observed_at` (`Datetime` UTC) e 17 medições meteorológicas (`Float32`, com umidades e `wind_dir` em `Int16` via arredondamento `half_to_even`). A chave natural da observação é `(station_code, observed_at)`.
- **`station_metadata/<ano>.parquet`** (`STATION_METADATA_SCHEMA`): uma linha por CSV processado (sem deduplicação entre anos), contendo `station_code`, `region`, `uf`, `name`, `latitude`, `longitude`, `altitude`, `founded_on`, `file_id` e `source_path`.

## Testes

A suíte utiliza exclusivamente dados sintéticos e diretórios temporários (`tmp_path`), sem depender de CSVs reais, internet, Docker ou banco de dados:

```bash
uv run --locked pytest -q
```

- `tests/download/`: iteração por ano, retomada, ZIP corrompido, falhas de rede e de disco, contra um servidor HTTP local que simula o portal.
- `tests/extract/`: descoberta anual, leitura sob demanda, perfis históricos (2000, 2010, 2024), validações estruturais, monitoramento (`INFO`) e duplicatas de estação/ano.
- `tests/transform/`: tipagem e padronização nos perfis históricos (`InmetTransformer`), metadados da estação, regras de nulos/conversão, escrita atômica e falhas de gravação (`ParquetWriter`) e resumos de execução.
- `tests/test_process.py`: processamento de um ano, do CSV ao Parquet, resumo do ano e linha de comando.
- `tests/test_monitoring.py` e `tests/test_logging_config.py`: início, fim, erro e Ctrl+C de uma execução, CPU e pico de RAM, e arquivo de log de cada comando.

## Escopo e decisões em aberto

- **Escopo operacional:** execução local via `uv`, com Docker Compose previsto apenas para o PostgreSQL. Análises exploratórias, modelos de ML e dashboards ficam em projetos consumidores externos.
- **Em aberto:** critérios de qualidade e escala de radiação por ano (etapa 2b), pasta/esquema de quarentena, estratégia de conflitos na carga (`ON CONFLICT` vs. `DELETE` + `INSERT` por arquivo) e definição de dia (UTC vs. horário local) nas agregações analíticas.

## Estrutura do projeto

```text
inmet_weather_pipeline/
├── data/
│   ├── raw/inmet/<ano>/          # CSVs originais do INMET (imutáveis)
│   └── processed/                # Parquets gerados (observations/ e station_metadata/)
├── logs/                         # Logs rotativos, um arquivo por comando
├── src/inmet_weather_pipeline/
│   ├── config.py                 # Caminhos padrão (DataPaths)
│   ├── exceptions.py             # Exceções de domínio
│   ├── logging_config.py         # Configuração de logging rotativo
│   ├── monitoring.py             # Início, fim, CPU e RAM de cada execução
│   ├── process.py                # Comando que encadeia Extract, Transform e Parquet
│   ├── contracts/                # Col/SOURCE_LABELS, dataclasses e schemas Polars
│   ├── download/                 # Download dos ZIPs anuais (downloader.py) e seu comando
│   ├── extract/                  # Descoberta (discovery.py) e leitura (extractor.py)
│   └── transform/                # Tipagem (transformer.py) e saída Parquet (parquet_writer.py)
├── tests/                        # Suíte pytest espelhando src/
├── pyproject.toml
└── uv.lock
```

## Fonte dos dados

Ao redistribuir dados derivados deste pipeline, atribua a fonte ao **INMET** ([séries históricas anuais](https://portal.inmet.gov.br/dadoshistoricos/) · [catálogo de estações automáticas](https://portal.inmet.gov.br/paginas/catalogoaut/)) preservando estação, período e arquivo de origem.
