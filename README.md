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
    trf --> qa["Transform: qualidade<br/>QualityChecker"]
    qa --> pq["ParquetWriter<br/>data/processed/"]
    pq --> load["Load<br/>psycopg 3 + COPY"]
    load --> pg["PostgreSQL"]

    classDef done fill:#065f46,stroke:#10b981,color:#ecfdf5;
    classDef plan fill:#0f172a,stroke:#38bdf8,stroke-dasharray:5 4,color:#e2e8f0;
    class dl,ext,trf,qa,pq done;
    class load,pg plan;
```

| Etapa | Estado | Responsabilidade |
| --- | --- | --- |
| **0. Download** | Implementada | Obtenção dos ZIPs anuais do portal (`InmetDownloader`), um ano por vez, com retomada após interrupção e extração dos CSVs em `data/raw/inmet/<ano>/`. |
| **1. Extract** | Implementada | Descoberta anual de CSVs (`find_csv_paths`), validação estrutural e de código WMO, leitura sob demanda (`InmetExtractor`) e resumo de execução no log. |
| **2a. Transform — Tipos e esquema** | Implementada | Padronização dos perfis históricos (2000–2015 e 2020+), tipagem Polars (`OUTPUT_SCHEMA`), `observed_at` em UTC, metadados tipados (`StationMetadata`), linhagem (`file_id`) e resumo de execução no log. |
| **2b. Transform — Qualidade** | Implementada | Anula os valores fisicamente impossíveis e a radiação fora de escala e registra os suspeitos (`QualityChecker`), com o valor original e a regra de cada um. |
| **2c. Transform — Parquet** | Implementada | Gravação atômica (`ParquetWriter`) de observações por arquivo e, por ano, de metadados, quarentena e suspeitos em `data/processed/`, com resumo de execução no log. |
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

3. Processe os anos baixados (Extract → Transform → qualidade → Parquet), sem acessar a rede:

   ```bash
   uv run --locked python -m inmet_weather_pipeline.process 2005 2024
   ```

Sem informar anos, `download` busca de 2000 até o ano atual (cerca de 1,8 GB de ZIPs e 7,5 GB de CSVs) e `process` processa todas as pastas de ano existentes.

- **Interrupção:** se o download parar no meio, rode o mesmo comando; ele continua de onde parou. O que está incompleto fica em `data/raw/inmet/.download/`, e a pasta do ano só aparece quando está completa.
- **Anos já baixados** não são baixados nem alterados. O INMET atualiza o ano corrente ao longo do ano; para renová-lo, apague `data/raw/inmet/<ano>/` e `data/processed/observations/<ano>/`, baixe e processe de novo. Sem apagar a segunda, Parquets antigos podem sobrar, porque o nome deles inclui a data final do CSV.
- **Reprocessar** um ano substitui os Parquets dos mesmos arquivos.
- **Processos:** o `process` usa até 8 processos, cada um com um arquivo por vez. Use `--workers N` para mudar; com `--workers 1`, tudo roda num processo só:

  ```bash
  uv run --locked python -m inmet_weather_pipeline.process --workers 4 2005 2024
  ```

- **Limites de temperatura:** o `process` lê `reference/temperature_limits.csv`, versionado no repositório, e para com erro se ele não existir. Para gerar a tabela de novo, a partir de todos os anos já processados:

  ```bash
  uv run --locked python -m inmet_weather_pipeline.build_temperature_limits
  ```

- **Logs:** cada comando grava no próprio arquivo, como `logs/download.log`, `logs/process.log` e `logs/temperature_limits.log`. Não rode o mesmo comando duas vezes ao mesmo tempo.

As mesmas etapas podem ser usadas em código:

```python
from inmet_weather_pipeline.download.downloader import InmetDownloader
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution
from inmet_weather_pipeline.process import process_year

if __name__ == "__main__":  # obrigatório: cada processo importa este script
    configure_logging()  # grava em logs/inmet_weather_pipeline.log; use name= para mudar

    with log_execution("meu_script"):  # registra início, fim e erros
        for year in InmetDownloader([2005, 2024]).iter_years():
            process_year(year)  # workers=N muda a quantidade de processos
```

> [!NOTE]
> `DataPaths` utiliza caminhos relativos ao diretório de trabalho. Execute sempre a partir da raiz do repositório para preservar caminhos relativos de origem (`source_path`).

## Arquitetura e contratos

O pipeline opera **sob demanda**: cada CSV é lido, validado, transformado e persistido um por vez em cada processo, e o consumo de memória não cresce com as observações do lote. Cada ano é dividido em grupos de 10 arquivos, distribuídos entre os processos; o principal junta os resultados e grava as tabelas do ano. As etapas não importam umas às outras: compartilham só `contracts/`, `config.py` e `exceptions.py`, e quem as encadeia é `process.py`.

| Camada | Entrada | Saída | Política de falhas |
| --- | --- | --- | --- |
| `InmetDownloader` | ZIPs anuais do portal do INMET | CSVs em `data/raw/inmet/<ano>/` e `Iterator[int]` com os anos disponíveis | Falhas de rede e ZIP inválido têm até 5 tentativas; ano não publicado (404) tem só uma. Em ambos, o ano é pulado com `warning` e o lote segue. Erros de disco interrompem o lote. |
| `InmetExtractor` | CSVs Latin-1 (`;`) em `data/raw/inmet/<ano>/` | `Iterator[InmetFileRecord]` (texto bruto) | Erros recuperáveis (nome, data, estrutura, WMO divergente) geram `warning` e o lote segue; pasta ausente/vazia falha explicitamente. |
| `InmetTransformer` | `Iterator[InmetFileRecord]` | `Iterator[TransformedFile]` (`pl.DataFrame` + `StationMetadata`) | Esquema fora da spec (`InvalidInmetSchemaError`) pula o arquivo com `warning`; valores inválidos viram `null` com `warning`; `-9999` e `""` viram `null` sem log. |
| `QualityChecker` | `Iterator[TransformedFile]` | `Iterator[CheckedFile]` (observações limpas, quarentena e suspeitos) | Nenhuma linha é removida: valor impossível vira `null` e vai para a quarentena; valor suspeito fica e é registrado à parte. |
| `ParquetWriter` | `Iterator[CheckedFile]` | Parquets em `data/processed/` | Escrita atômica (`.parquet.tmp` → `.parquet`); falhas de I/O interrompem o lote com `error` no log sem deixar arquivos parciais. |

### Resumos de execução

Ao fim de um lote completo, cada etapa registra um resumo `INFO`, e `process_year` registra o do ano:

```text
Execução iniciada | comando=process | anos=1
Extração concluída | ano=2010 | arquivos=446 | aceitos=446 | rejeitados=0 | duplicatas=0 | linhas=3844440 | tempo=5.9s | cpu=5.9s
Transformação concluída | arquivos=446 | tempo=18.9s | cpu=19.0s
Qualidade concluída | arquivos=446 | anulados=14088 | suspeitos=92 | gust_below_wind=20 | gust_isolated_peak=5 | min_above_max=4 | radiation_scale=14088 | temp_outlier=63 | tempo=11.4s | cpu=11.6s
Gravação concluída | arquivos=446 | linhas=3844440 | tempo=2.1s | cpu=2.2s
Ano processado | ano=2010 | arquivos=446 | tempo=5.6s | cpu=42.3s | uso_cpu=756% | pico_ram=110MB
Execução concluída | comando=process | anos=1 | tempo=5.6s | cpu=42.3s | pico_ram=110MB
```

| Campo | Significado |
| --- | --- |
| `tempo` | Nas etapas, só o trabalho da própria etapa, somado entre os processos; por isso pode passar do tempo do ano. No ano e na execução, o tempo real. |
| `cpu` | Tempo de processador somado de todas as threads e processos; pode passar do `tempo`. No Windows, o do ano e o da execução não incluem os processos filhos. |
| `uso_cpu` | `cpu / tempo`. 100% equivale a um núcleo. |
| `anulados`, `suspeitos` | Registros da quarentena e dos suspeitos, seguidos da contagem por regra. |
| `pico_ram` | Maior uso de RAM do processo principal desde o início dele, sem os processos filhos. Só no Linux (inclui WSL). |

A execução que não termina fica identificada: Ctrl+C gera `WARNING` (`Execução interrompida pelo usuário`) e um erro gera `ERROR` (`Execução falhou`, com o traceback). Se o processo principal for morto, só a linha de início aparece; se for um dos filhos, a execução falha com `BrokenProcessPool`. Em nenhum desses casos sai o resumo do ano em andamento.

Para comparar os anos:

```bash
grep -h "Ano processado" logs/*.log* | sed 's/.*Ano processado | //' | column -t -s '|'
```

### Contratos de saída (`contracts/schema.py`)

- **`observations/<ano>/<nome_do_csv>.parquet`** (`OUTPUT_SCHEMA`): 20 colunas — `station_code` (`String`), `file_id` (`String`), `observed_at` (`Datetime` UTC) e 17 medições meteorológicas (`Float32`, com umidades e `wind_dir` em `Int16` via arredondamento `half_to_even`). A chave natural da observação é `(station_code, observed_at)`.
- **`station_metadata/<ano>.parquet`** (`STATION_METADATA_SCHEMA`): uma linha por CSV processado (sem deduplicação entre anos), contendo `station_code`, `region`, `uf`, `name`, `latitude`, `longitude`, `altitude`, `founded_on`, `file_id` e `source_path`.
- **`quarantine/<ano>.parquet`** e **`suspects/<ano>.parquet`** (`QUALITY_RECORD_SCHEMA`): uma linha por valor e regra, com `file_id`, `observed_at`, `variable`, `value` (original) e `rule`. São gravados mesmo sem nenhum registro.

### Regras da qualidade

| `rule` | Destino | Condição |
| --- | --- | --- |
| `out_of_range` | Quarentena | Valor fora da faixa física da variável, como umidade fora de 0 a 100% ou vento acima de 75 m/s |
| `gust_isolated_peak` | Suspeitos | Rajada de 25 m/s ou mais, sem chuva por perto e com rajadas vizinhas abaixo de 10 m/s |
| `gust_extreme` | Suspeitos | Rajada acima de 50 m/s |
| `min_above_max` | Suspeitos | Mínima maior que a máxima na mesma hora |
| `gust_below_wind` | Suspeitos | Rajada menor que o vento médio na mesma hora |
| `temp_outlier` | Suspeitos | Temperatura mais de 7 °C além do extremo típico da estação no mês |
| `radiation_scale` | Quarentena | Radiação em período fora de escala, detectado pela posição do sol |

A radiação é comparada com o máximo teórico para a posição do sol, por estação e mês. De 2002 a 2011, 28 estações têm períodos fora de escala, em muitos casos cerca de 12 vezes acima do normal; a radiação do período inteiro é anulada, e os originais ficam na quarentena. Como a regra vê um arquivo por vez, alguns dias isolados ou na virada do ano podem escapar.

## Testes

A suíte utiliza exclusivamente dados sintéticos e diretórios temporários (`tmp_path`), sem depender de CSVs reais, internet, Docker ou banco de dados:

```bash
uv run --locked pytest -q
```

- `tests/download/`: iteração por ano, retomada, ZIP corrompido, falhas de rede e de disco, contra um servidor HTTP local que simula o portal.
- `tests/extract/`: descoberta anual, leitura sob demanda, perfis históricos (2000, 2010, 2024), validações estruturais, monitoramento (`INFO`) e duplicatas de estação/ano.
- `tests/transform/`: tipagem e padronização nos perfis históricos (`InmetTransformer`), metadados da estação, regras de nulos/conversão, regras da qualidade (`QualityChecker`), radiação fora de escala, tabela de limites de temperatura, escrita atômica e falhas de gravação (`ParquetWriter`) e resumos de execução.
- `tests/test_process.py`: processamento de um ano, do CSV ao Parquet, resumo do ano e linha de comando.
- `tests/test_monitoring.py` e `tests/test_logging_config.py`: início, fim, erro e Ctrl+C de uma execução, CPU e pico de RAM, e arquivo de log de cada comando.

## Escopo e decisões em aberto

- **Escopo operacional:** execução local via `uv`, com Docker Compose previsto apenas para o PostgreSQL. Análises exploratórias, modelos de ML e dashboards ficam em projetos consumidores externos.
- **Em aberto:** tratamento da radiação alta à noite e do sensor zerado, estratégia de conflitos na carga (`ON CONFLICT` vs. `DELETE` + `INSERT` por arquivo) e definição de dia (UTC vs. horário local) nas agregações analíticas.

## Estrutura do projeto

```text
inmet_weather_pipeline/
├── data/
│   ├── raw/inmet/<ano>/          # CSVs originais do INMET (imutáveis)
│   └── processed/                # Parquets: observations/, station_metadata/, quarantine/ e suspects/
├── logs/                         # Logs rotativos, um arquivo por comando
├── reference/                    # Limites de temperatura por estação e mês (versionado)
├── src/inmet_weather_pipeline/
│   ├── config.py                 # Caminhos padrão (DataPaths)
│   ├── exceptions.py             # Exceções de domínio
│   ├── logging_config.py         # Configuração de logging rotativo
│   ├── monitoring.py             # Início, fim, CPU e RAM de cada execução
│   ├── process.py                # Comando que encadeia Extract, Transform, qualidade e Parquet
│   ├── build_temperature_limits.py  # Comando que gera a tabela de reference/
│   ├── contracts/                # Colunas e chaves, registros, schemas Polars e nomes das regras
│   ├── download/                 # Download dos ZIPs anuais (downloader.py) e seu comando
│   ├── extract/                  # Descoberta (discovery.py) e leitura (extractor.py)
│   └── transform/                # Tipagem (transformer.py) e saída Parquet (parquet_writer.py)
│       └── quality/              # Verificação (checker.py), regras (rules.py), radiação e limites
├── tests/                        # Suíte pytest espelhando src/
├── pyproject.toml
└── uv.lock
```

## Fonte dos dados

Ao redistribuir dados derivados deste pipeline, atribua a fonte ao **INMET** ([séries históricas anuais](https://portal.inmet.gov.br/dadoshistoricos/) · [catálogo de estações automáticas](https://portal.inmet.gov.br/paginas/catalogoaut/)) preservando estação, período e arquivo de origem.
