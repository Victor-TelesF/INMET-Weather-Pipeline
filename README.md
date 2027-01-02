# inmet_weather_pipeline

[![Python 3.14](https://img.shields.io/badge/Python-3.14-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![uv](https://img.shields.io/badge/uv-Astral-6E56CF?style=flat-square&logo=astral&logoColor=white)](https://docs.astral.sh/uv/)
[![Polars](https://img.shields.io/badge/Polars-2.2+-CD792C?style=flat-square&logo=polars&logoColor=white)](https://pola.rs/)
[![PostgreSQL 18](https://img.shields.io/badge/PostgreSQL-18-4169E1?style=flat-square&logo=postgresql&logoColor=white)](#banco-de-dados-local)
[![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](#com-docker)
[![pytest](https://img.shields.io/badge/Tests-pytest-0A9EDC?style=flat-square&logo=pytest&logoColor=white)](#testes)

Pipeline de engenharia de dados meteorológicos para as estações automáticas do **INMET**. Processa séries históricas anuais em lote com leitura sob demanda, padronização de esquemas entre perfis históricos, rastreabilidade por arquivo, persistência em Parquet e carga idempotente no **PostgreSQL**.

| Período | Observações horárias | Estações | Arquivos CSV | Execução completa |
| :---: | :---: | :---: | :---: | :---: |
| 2000 a nov/2026 | 90 milhões | 704 | 10.683 | 7 min, sem o download |

## Documentação

| Documento | Conteúdo |
| --- | --- |
| [Visão geral](docs/overview.md) | O caminho do dado, a organização do banco, as decisões principais e consultas de exemplo |
| [Dicionário de dados](docs/data-dictionary.md) | Cada tabela e coluna, com tipo, unidade, faixa válida e rótulo original |
| [Painel de monitoramento](docs/dashboard.md) | Imagens do painel da execução e como ler cada parte |
| [Limitações](docs/limitations.md) | O que saber antes de usar os dados e o que ficou fora desta versão |

## Estado do pipeline

Todas as etapas desta versão estão completas. O que ficou fora do escopo está em [Limitações](docs/limitations.md#fora-do-escopo-desta-versão).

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
    class dl,ext,trf,qa,pq,load,pg done;
```

| Etapa | Estado | Responsabilidade |
| --- | --- | --- |
| **0. Download** | Implementada | Obtenção dos ZIPs anuais do portal (`InmetDownloader`), um ano por vez, com retomada após interrupção e extração dos CSVs em `data/raw/inmet/<ano>/`. |
| **1. Extract** | Implementada | Descoberta anual de CSVs (`find_csv_paths`), validação estrutural e de código WMO, leitura sob demanda (`InmetExtractor`) e resumo de execução no log. |
| **2a. Transform — Tipos e esquema** | Implementada | Padronização dos perfis históricos (2000–2015 e 2020+), tipagem Polars (`OUTPUT_SCHEMA`), `observed_at` em UTC, metadados tipados (`StationMetadata`), linhagem (`file_id`) e resumo de execução no log. |
| **2b. Transform — Qualidade** | Implementada | Anula os valores fisicamente impossíveis e a radiação fora de escala e registra os suspeitos (`QualityChecker`), com o valor original e a regra de cada um. |
| **2c. Transform — Parquet** | Implementada | Gravação atômica (`ParquetWriter`) de observações por arquivo e, por ano, de metadados, quarentena e suspeitos em `data/processed/`, com resumo de execução no log. |
| **3. Modelagem SQL** | Implementada | Tabelas do esquema `core` (`stations`, `source_files`, `observations`, `quarantine`, `suspects`) com restrições, criadas por migrações versionadas (`migrate.py`). |
| **4. Load** | Implementada | Carga transacional e idempotente de `data/processed/` para as tabelas `core` (`PostgresLoader`), via `psycopg 3` e `COPY`, com uma transação por arquivo e resumo de execução no log. |
| **5. Integração e Observabilidade** | Implementada | Um comando roda o pipeline inteiro, em contêiner (`docker compose run`) ou com Python (`run_pipeline.sh`), com o PostgreSQL local no Docker Compose. Tempo, CPU, RAM e desfecho de cada execução vão para o log, e um painel em HTML mostra tudo no navegador (`dashboard/`). |

## Início rápido

Há duas formas de rodar: [com Docker](#com-docker), que faz tudo com um comando, ou [com Python](#com-python), para desenvolver ou rodar cada etapa separada.

### Com Docker

Requer só **[Docker](https://docs.docker.com/get-started/get-docker/)** com Compose. Não precisa de Python instalado.

1. Baixe o projeto e crie o `.env`. Troque a senha nele antes de continuar:

   ```bash
   git clone https://github.com/Victor-TelesF/INMET-Weather-Pipeline.git
   cd INMET-Weather-Pipeline
   cp .env.example .env
   ```

2. Rode o pipeline, do download à carga, para os anos que quiser:

   ```bash
   docker compose run --rm pipeline 2024
   ```

3. Consulte o banco (usuário e banco do `.env.example`):

   ```bash
   docker compose exec postgres psql -U inmet -d inmet_weather -c "SELECT count(*) FROM core.observations"
   ```

- **Sem informar anos**, roda tudo desde 2000. Reserve cerca de 25 GB em disco, entre CSVs, Parquets e banco.
- **Primeira execução:** constrói a imagem, o que exige internet. Depois, a imagem só é refeita quando o código muda.
- **Arquivos:** `data/`, `logs/` e `reports/` ficam na pasta do projeto, fora do contêiner. O [painel](#painel-de-monitoramento) fica em `reports/pipeline.html`.
- **Banco:** continua no ar depois da execução, em `127.0.0.1` e na porta do `.env`. Se a 5432 já estiver em uso, mude `POSTGRES_PORT`. `docker compose stop` para o banco sem apagar os dados.
- **Repetir** o comando não baixa de novo nem duplica linhas. Para renovar o ano corrente, apague antes `data/raw/inmet/<ano>/` e `data/processed/observations/<ano>/`.
- **Horário** dos logs e do painel: o de São Paulo. Para mudar, defina `TZ` no `.env`, como `TZ=America/Manaus`.
- **Sistemas:** testado em Linux (WSL 2, x86-64). Em macOS e Windows, com o Docker Desktop, ainda não foi testado.

### Com Python

Requer **Python 3.14** e **[uv](https://docs.astral.sh/uv/)**. O banco, necessário só para a carga, requer também **Docker** com Compose.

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
- **Anos já baixados** não são baixados nem alterados. O INMET atualiza o ano corrente ao longo do ano; para renová-lo, apague `data/raw/inmet/<ano>/` e `data/processed/observations/<ano>/`, baixe e processe de novo. Sem apagar a segunda, Parquets antigos podem sobrar, porque o nome deles inclui a data final do CSV, e a carga recusa o ano.
- **Reprocessar** um ano substitui os Parquets dos mesmos arquivos.
- **Processos:** o `process` usa um processo por núcleo lógico da máquina, até 8, cada um com um arquivo por vez. Use `--workers N` para mudar; com `--workers 1`, tudo roda num processo só:

  ```bash
  uv run --locked python -m inmet_weather_pipeline.process --workers 4 2005 2024
  ```

- **Limites de temperatura:** o `process` lê `reference/temperature_limits.csv`, versionado no repositório, e para com erro se ele não existir. Para gerar a tabela de novo, a partir de todos os anos já processados:

  ```bash
  uv run --locked python -m inmet_weather_pipeline.build_temperature_limits
  ```

- **Logs:** cada comando grava no próprio arquivo, como `logs/download.log`, `logs/process.log`, `logs/temperature_limits.log`, `logs/migrate.log` e `logs/load.log`. Não rode o mesmo comando duas vezes ao mesmo tempo.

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

### Banco de dados local

Baixar e processar não exige banco. Para criar o PostgreSQL e as tabelas `core` e carregar os Parquets:

1. Copie o modelo de configuração e troque a senha no `.env`, que não vai para o git:

   ```bash
   cp .env.example .env
   ```

2. Suba o PostgreSQL 18 e espere ele ficar pronto:

   ```bash
   docker compose up -d --wait
   ```

3. Aplique as migrações:

   ```bash
   uv run --locked --env-file .env python -m inmet_weather_pipeline.migrate
   ```

4. Carregue os anos já processados:

   ```bash
   uv run --locked --env-file .env python -m inmet_weather_pipeline.load 2005 2024
   ```

- **Carga:** sem informar anos, `load` carrega todos os que têm Parquet de observações. Um ano recente, com cerca de 5 milhões de linhas, leva cerca de 16 segundos; os 27 anos levaram 4min 46s e ocupam 13,3 GB em disco. Carregar de novo não duplica linhas.
- **Conexões:** a carga usa uma conexão por núcleo lógico, até 8, cada uma com um arquivo por vez. Use `--workers N` para mudar. Com uma conexão só, os 27 anos levavam 24min 36s.
- **Migrações:** os arquivos de `src/inmet_weather_pipeline/migrations/` rodam em ordem de nome, cada um na própria transação, e ficam registrados em `schema_migrations`. Rodar de novo aplica só os que faltam.
- **Configuração:** o projeto não lê o `.env` sozinho; por isso o `--env-file`. `POSTGRES_USER`, `POSTGRES_PASSWORD` e `POSTGRES_DB` são obrigatórias; `POSTGRES_HOST` e `POSTGRES_PORT` têm como padrão `127.0.0.1` e `5432`.
- **Usuário, senha e banco** só valem na primeira subida, com o volume vazio. Mudar o `.env` depois não altera o banco já criado.
- **Dados:** `docker compose down` mantém os dados; `docker compose down -v` os apaga. A porta só aceita conexões da própria máquina.

### Pipeline completo

Para rodar tudo sem contêiner, com o `.env` criado, um script segue a ordem: banco, migrações, download, processamento e carga.

```bash
./run_pipeline.sh 2005 2024
```

- **Sem informar anos**, baixa os que faltam e processa e carrega todos, inclusive os já processados. Com os 27 anos já baixados, leva cerca de 7 minutos: 2min 06s de processamento e 4min 46s de carga, com 8 processos e 8 conexões (Ryzen 7 5700X, WSL 2, em 02/01/2027). Sem paralelismo, eram 41 minutos.
- **Do zero**, com o banco vazio e sem nenhum arquivo, levou cerca de 15 minutos: o download tomou 8min 02s e depende da conexão e do INMET.
- **Tempo:** ao fim, mostra a duração de cada etapa e o total. A primeira falha interrompe a execução, e o resumo indica a etapa que não terminou.
- **Painel:** depois do resumo, gera o [painel de monitoramento](#painel-de-monitoramento), mesmo se alguma etapa falhar.
- **Banco:** continua no ar depois da execução. Para parar sem perder os dados, use `docker compose stop`.

### Painel de monitoramento

O pipeline completo, em contêiner ou com o `run_pipeline.sh`, já gera o painel no fim. Com Python, também dá para gerá-lo a qualquer momento: o comando só lê os logs, sem usar o banco nem a internet.

```bash
uv run --locked python -m inmet_weather_pipeline.dashboard
```

Abra `reports/pipeline.html` no navegador:

[![Painel com o resumo do processamento e o tempo de cada etapa por ano](docs/images/dashboard-processing.png)](docs/dashboard.md)

A página mostra:

- **Pipeline completo:** tempo total, CPU, núcleos em uso e pico de RAM da última execução do `run_pipeline.sh` ou do contêiner, com o valor de cada etapa. Não inclui o PostgreSQL.
- **Processamento:** anos prontos, linhas por segundo, rejeitados, avisos, tempo por ano e etapa e valores anulados e suspeitos.
- **Carga:** anos e linhas carregados e tempo de cada ano.
- **Últimas execuções** de todos os comandos, com a situação, a duração e o erro, se houver.

O comando pode rodar com o pipeline em andamento. A página é um retrato do momento: para atualizar, gere de novo e recarregue no navegador. Ela fica fora do git. As outras partes, com explicação, estão em [Painel de monitoramento](docs/dashboard.md).

## Arquitetura e contratos

O pipeline opera **sob demanda**: cada CSV é lido, validado, transformado e persistido um por vez em cada processo, e o consumo de memória não cresce com as observações do lote. Cada ano é dividido em grupos de 10 arquivos, distribuídos entre os processos; o principal junta os resultados e grava as tabelas do ano. As etapas não importam umas às outras: compartilham só `contracts/`, `config.py` e `exceptions.py`, e quem as encadeia, do CSV ao Parquet, é `process.py`. A carga é um comando à parte, que depende só dos Parquets.

| Camada | Entrada | Saída | Política de falhas |
| --- | --- | --- | --- |
| `InmetDownloader` | ZIPs anuais do portal do INMET | CSVs em `data/raw/inmet/<ano>/` e `Iterator[int]` com os anos disponíveis | Falhas de rede e ZIP inválido têm até 5 tentativas; ano não publicado (404) tem só uma. Em ambos, o ano é pulado com `warning` e o lote segue. Erros de disco interrompem o lote. |
| `InmetExtractor` | CSVs Latin-1 (`;`) em `data/raw/inmet/<ano>/` | `Iterator[InmetFileRecord]` (texto bruto) | Erros recuperáveis (nome, data, estrutura, WMO divergente) geram `warning` e o lote segue; pasta ausente/vazia falha explicitamente. |
| `InmetTransformer` | `Iterator[InmetFileRecord]` | `Iterator[TransformedFile]` (`pl.DataFrame` + `StationMetadata`) | Esquema fora da spec (`InvalidInmetSchemaError`) pula o arquivo com `warning`; valores inválidos viram `null` com `warning`; `-9999` e `""` viram `null` sem log. |
| `QualityChecker` | `Iterator[TransformedFile]` | `Iterator[CheckedFile]` (observações limpas, quarentena e suspeitos) | Nenhuma linha é removida: valor impossível vira `null` e vai para a quarentena; valor suspeito fica e é registrado à parte. |
| `ParquetWriter` | `Iterator[CheckedFile]` | Parquets em `data/processed/` | Escrita atômica (`.parquet.tmp` → `.parquet`); falhas de I/O interrompem o lote com `error` no log sem deixar arquivos parciais. |
| `PostgresLoader` | Parquets de um ano em `data/processed/` | Linhas nas cinco tabelas `core` | Uma falha desfaz só o arquivo com erro, com o caminho dele em `error` no log, e nenhum outro começa; os já carregados continuam no banco, e os em andamento terminam. O ano é recusado antes de gravar se não tiver observações, se faltar o Parquet de metadados, quarentena ou suspeitos ou se um `file_id` se repetir. |

### Resumos de execução

Ao fim de um lote completo, cada etapa registra um resumo `INFO`, e `process_year` registra o do ano:

```text
Execução iniciada | comando=process | anos=1
Extração concluída | ano=2010 | arquivos=446 | aceitos=446 | rejeitados=0 | duplicatas=0 | linhas=3844440 | tempo=6.1s | cpu=6.1s
Transformação concluída | arquivos=446 | tempo=19.5s | cpu=19.4s
Qualidade concluída | arquivos=446 | anulados=14088 | suspeitos=92 | gust_below_wind=20 | gust_isolated_peak=5 | min_above_max=4 | radiation_scale=14088 | temp_outlier=63 | tempo=11.5s | cpu=11.7s
Gravação concluída | arquivos=446 | linhas=3844440 | tempo=2.2s | cpu=2.2s
Ano processado | ano=2010 | arquivos=446 | tempo=5.7s | cpu=43.2s | uso_cpu=760% | pico_ram=634MB
Execução concluída | comando=process | anos=1 | tempo=5.7s | cpu=43.2s | pico_ram=634MB
```

| Campo | Significado |
| --- | --- |
| `tempo` | Nas etapas, só o trabalho da própria etapa, somado entre os processos; por isso pode passar do tempo do ano. No ano e na execução, o tempo real. |
| `cpu` | Tempo de processador somado de todas as threads e processos; pode passar do `tempo`. No Windows, o do ano e o da execução não incluem os processos filhos. |
| `uso_cpu` | `cpu / tempo`. 100% equivale a um núcleo. |
| `anulados`, `suspeitos` | Registros da quarentena e dos suspeitos, seguidos da contagem por regra. |
| `pico_ram` | Maior uso de RAM desde o início da execução, somando o processo principal e os filhos, lido duas vezes por segundo. Não inclui o PostgreSQL. Só no Linux (inclui WSL). Até 02/01/2027, os logs traziam só o processo principal. |

A carga registra um resumo por ano, com o tempo total:

```text
Carga concluída | ano=2024 | arquivos=565 | linhas=4962960 | tempo=16.4s
```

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
| `temp_outlier` | Suspeitos | Temperatura mais de 7 °C além do extremo típico da estação no mês. Exige 3 anos de histórico: 113 das 704 estações ainda não têm limite e não são avaliadas |
| `radiation_scale` | Quarentena | Radiação em período fora de escala, detectado pela posição do sol |

A radiação é comparada com o máximo teórico para a posição do sol, por estação e mês. De 2002 a 2011, 28 estações têm períodos fora de escala, em muitos casos cerca de 12 vezes acima do normal; a radiação do período inteiro é anulada, e os originais ficam na quarentena. Depois de 2011, a regra só marcou 4 dias da estação A308, em janeiro de 2022. Sem latitude ou longitude da estação, ela não roda. Como a regra vê um arquivo por vez, alguns dias isolados ou na virada do ano podem escapar.

### Regras da carga

- **Repetível:** recarregar um arquivo substitui todas as linhas dele (`DELETE` + `COPY`), sem duplicar. `stations` e `source_files` usam `ON CONFLICT DO UPDATE`, e uma estação só é atualizada pelo ano mais recente.
- **Transação por arquivo:** observações, quarentena e suspeitos de um arquivo entram ou voltam atrás juntos. Os metadados do ano entram antes, em uma transação própria.
- **Um Parquet por `file_id`:** dois Parquets da mesma estação e ano fazem a carga recusar o ano antes de gravar, mostrando os dois caminhos. Apague o que não vale e carregue de novo.
- **Falhas:** depois da primeira, nenhum outro arquivo começa; os já carregados continuam no banco, e os que estavam em andamento nas outras conexões terminam.
- **Independente:** `process` não chama a carga, e a carga não aplica migrações.

## Testes

A suíte utiliza exclusivamente dados sintéticos e diretórios temporários (`tmp_path`), sem depender de CSVs reais ou internet. Só os testes da carga usam Docker:

```bash
uv run --locked pytest -q
```

- `tests/download/`: iteração por ano, retomada, ZIP corrompido, falhas de rede e de disco, contra um servidor HTTP local que simula o portal.
- `tests/extract/`: descoberta anual, leitura sob demanda, perfis históricos (2000, 2010, 2024), validações estruturais, monitoramento (`INFO`) e duplicatas de estação/ano.
- `tests/transform/`: tipagem e padronização nos perfis históricos (`InmetTransformer`), metadados da estação, regras de nulos/conversão, regras da qualidade (`QualityChecker`), radiação fora de escala, tabela de limites de temperatura, escrita atômica e falhas de gravação (`ParquetWriter`) e resumos de execução.
- `tests/load/`: conteúdo das cinco tabelas, recarga sem duplicar, ano mais recente da estação, `ROLLBACK` por arquivo, recusa de `file_id` repetido, várias conexões, log e linha de comando.
- `tests/dashboard/`: leitura dos logs (execuções, anos, desfechos e arquivos rotacionados), números e texto da página e comando.
- `tests/test_process.py`: processamento de um ano, do CSV ao Parquet, resumo do ano e linha de comando.
- `tests/test_monitoring.py` e `tests/test_logging_config.py`: início, fim, erro e Ctrl+C de uma execução, CPU e pico de RAM, e arquivo de log de cada comando.
- `tests/test_run_pipeline.py`: ordem das etapas do `run_pipeline.sh`, código da execução e parada na primeira falha, com um `python` falso.

Os testes da carga sobem um PostgreSQL 18 descartável, com porta aleatória e dados em memória, e o apagam ao fim. A primeira execução baixa a imagem `postgres:18`, se ela ainda não existir na máquina. Eles não usam o `.env` nem o banco do `compose.yaml`. Sem Docker, os que precisam do banco são pulados e aparecem como `skipped`.

Ainda sem testes próprios: `migrate.py` e `PostgresConfig`, usados só de forma indireta pelos testes da carga.

## Escopo

- **Escopo operacional:** execução local, em contêiner ou via `uv`, com o PostgreSQL no Docker Compose. Análises exploratórias, modelos de ML e painéis sobre os dados meteorológicos ficam em projetos consumidores externos; o painel daqui mostra só a execução do pipeline.
- **Fora desta versão:** views de análise, execução agendada e CI. A lista completa e os problemas conhecidos dos dados estão em [Limitações](docs/limitations.md).

## Estrutura do projeto

```text
inmet_weather_pipeline/
├── data/
│   ├── raw/inmet/<ano>/          # CSVs originais do INMET (imutáveis)
│   └── processed/                # Parquets: observations/, station_metadata/, quarantine/ e suspects/
├── logs/                         # Logs rotativos, um arquivo por comando
├── reports/                      # Painel gerado dos logs (fora do git)
├── docs/                         # Visão geral, dicionário de dados, painel e limitações
├── reference/                    # Limites de temperatura por estação e mês (versionado)
├── src/inmet_weather_pipeline/
│   ├── config.py                 # Caminhos padrão (DataPaths) e conexão com o banco (PostgresConfig)
│   ├── exceptions.py             # Exceções de domínio
│   ├── logging_config.py         # Configuração de logging rotativo
│   ├── monitoring.py             # Início, fim, CPU e RAM de cada execução
│   ├── process.py                # Comando que encadeia Extract, Transform, qualidade e Parquet
│   ├── build_temperature_limits.py  # Comando que gera a tabela de reference/
│   ├── migrate.py                # Comando que aplica as migrações no PostgreSQL
│   ├── migrations/               # Migrações SQL, em ordem de nome
│   ├── contracts/                # Colunas e chaves, registros, schemas Polars e nomes das regras
│   ├── dashboard/                # Painel: leitura dos logs (log_reader.py), página (page.py) e visual (template.html)
│   ├── download/                 # Download dos ZIPs anuais (downloader.py) e seu comando
│   ├── extract/                  # Descoberta (discovery.py) e leitura (extractor.py)
│   ├── load/                     # Carga no PostgreSQL (loader.py), upserts em sql/ e seu comando
│   └── transform/                # Tipagem (transformer.py) e saída Parquet (parquet_writer.py)
│       └── quality/              # Verificação (checker.py), regras (rules.py), radiação e limites
├── tests/                        # Suíte pytest espelhando src/
├── main.py                       # Baixa os anos que faltam e processa todos
├── run_pipeline.sh               # Roda tudo em ordem, do banco à carga, com o tempo de cada etapa e o painel
├── compose.yaml                  # PostgreSQL local e pipeline em contêiner
├── Dockerfile                    # Imagem do pipeline
├── docker/entrypoint.sh          # Entrada do contêiner: ajusta o dono das pastas e chama run_pipeline.sh
├── .env.example                  # Modelo das variáveis do banco
├── pyproject.toml
└── uv.lock
```

## Fonte dos dados

Ao redistribuir dados derivados deste pipeline, atribua a fonte ao **INMET** ([séries históricas anuais](https://portal.inmet.gov.br/dadoshistoricos/) · [catálogo de estações automáticas](https://portal.inmet.gov.br/paginas/catalogoaut/)) preservando estação, período e arquivo de origem.
