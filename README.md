# 🌦️ inmet_weather_pipeline

[![Python 3.14](https://img.shields.io/badge/Python-3.14-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![uv](https://img.shields.io/badge/uv-Astral-blueviolet?style=for-the-badge&logo=astral&logoColor=white)](https://docs.astral.sh/uv/)
[![pytest](https://img.shields.io/badge/Tests-pytest-orange?style=for-the-badge&logo=pytest&logoColor=white)](#testes)

Pipeline de engenharia de dados meteorológicos para as estações automáticas do **INMET**. O objetivo é processar as séries históricas anuais em lote, preservar os CSVs originais e publicar no **PostgreSQL** observações com qualidade, linhagem e auditoria, para consumo por projetos externos de pesquisa, visualização e modelagem.

## Pipeline

```mermaid
flowchart LR
    raw["📂 CSVs INMET"] --> ext["🐍 Extract v1<br/>(Implementado)"]
    ext --> trf["⚡ Transform<br/>Polars → Parquet"]
    trf --> load["🐍 Load<br/>psycopg 3 + COPY → staging"]
    load --> pg["🐘 PostgreSQL"]

    classDef done fill:#065f46,stroke:#10b981,color:#ecfdf5;
    classDef plan fill:#0f172a,stroke:#38bdf8,stroke-dasharray:5 4,color:#e2e8f0;
    class ext done;
    class trf,load,pg plan;
```

| Etapa | Estado | Escopo |
| --- | --- | --- |
| 1. Extract | Implementada (v1) | Descoberta por ano, validação de nome e estrutura, leitura em lote com a biblioteca padrão. |
| 2. Transform | Planejada | Esquema, tipos, unidades e timestamps, regras de qualidade, quarentena e saída em Parquet (Polars). |
| 3. Database Design | Planejada | Modelagem SQL, restrições e migrações versionadas. |
| 4. Load | Planejada | Parquet → staging via psycopg 3 (`COPY`) e publicação transacional e idempotente. |
| 5. Pipeline Integration | Planejada | Coleta automática dos CSVs, execução ponta a ponta por comando local, configuração centralizada, PostgreSQL em Docker Compose e CI para os testes. |
| 6. Performance & Observability | Planejada | Tempo, CPU, RAM, I/O, vazão e métricas de qualidade por execução. |

## Início rápido

Requer **Python 3.14** e **uv**. Na raiz do repositório:

```bash
uv sync --locked
```

1. Baixe o pacote anual (por exemplo, **ANO 2024 (AUTOMÁTICA)**) no [portal de dados históricos do INMET](https://portal.inmet.gov.br/dadoshistoricos/).
2. Extraia os CSVs diretamente em `data/raw/inmet/<ano>/`, preservando os nomes originais.
3. Abra o interpretador com `uv run --locked python`:

```python
from inmet_weather_pipeline.etl.extract import InmetExtractor

extrator = InmetExtractor(year=2024)

for registro in extrator.iter_file_records():
    print(registro.file_id, registro.path.name, len(registro.rows))
```

Os arquivos rejeitados geram um aviso no log. Para gravá-los em `logs/inmet_weather_pipeline.log`, chame `configure_logging()` de `inmet_weather_pipeline.logging_config` antes da leitura.

## Extract v1

O construtor de `InmetExtractor` descobre os CSVs da pasta anual (`DataPaths.csv_paths`, ordenados por caminho). `iter_file_records()` abre um arquivo por vez, conforme o consumo, e entrega um `InmetFileRecord` por CSV aceito. Para incluir CSVs adicionados depois, crie uma nova instância.

| Campo de `InmetFileRecord` | Tipo | Conteúdo |
| --- | --- | --- |
| `file_id` | `str` | Código da estação e ano final do nome, como `A620_2024`. |
| `path` | `Path` | CSV de origem. |
| `metadata` | `list[list[str]]` | Os 8 registros de metadados, na ordem do arquivo. |
| `header` | `list[str]` | Os 20 campos do cabeçalho das observações. |
| `rows` | `list[list[str]]` | Observações na ordem do arquivo, todas como texto. |

### Formato aceito

- Nome original, como `INMET_SE_RJ_A620_CAMPOS DOS GOYTACAZES - SAO TOME_01-01-2024_A_31-12-2024.CSV`. O código da estação (uma letra e três dígitos) e o ano da data final formam o `file_id`. O nome da estação pode ter espaços, acentos e `_`.
- Latin-1, delimitador `;`, `csv.reader` com `strict=True`.
- Linhas 1 a 8: metadados. Linha 9: cabeçalho com 20 campos, começando por `Data`/`Hora UTC` ou `DATA (YYYY-MM-DD)`/`HORA (UTC)`. O 20º campo pode ser um rótulo vazio (`;` final).
- Pelo menos uma observação, todas com a mesma largura do cabeçalho.
- Os valores não são interpretados: vazio chega como `""`, zero como `"0"`, decimal como `"23,6"`, e sentinelas como `NA`, `NULL`, `N/A` e `-9999` mantêm a grafia original. A interpretação é papel da Transform.

### Falhas

| Situação | Comportamento |
| --- | --- |
| Pasta anual ausente ou que é um arquivo | O construtor lança `FileNotFoundError` ou `NotADirectoryError`. |
| Pasta sem CSVs | `csv_paths` devolve lista vazia. O primeiro avanço do iterador lança `NoInmetFilesFoundError`. |
| Nome inválido, data inválida ou invertida, ano final diferente do solicitado | Aviso no log e segue para o próximo arquivo. |
| CSV vazio, sem metadados completos, sem cabeçalho ou sem observações | Aviso com `EmptyInmetFileError` e segue. |
| Sintaxe CSV inválida, cabeçalho desconhecido ou com largura incorreta, observação com largura diferente | Aviso com `InvalidInmetCsvStructureError` e segue. |
| `FileNotFoundError`, `IsADirectoryError` ou `PermissionError` ao abrir | Aviso e segue. |
| Todos os CSVs rejeitados | O iterador se esgota sem registros. |
| Mesma estação e ano em dois arquivos | Dois registros com o mesmo `file_id`. O `path` os distingue. |
| Qualquer outro erro de leitura | Propaga. |

Cada aviso informa arquivo, tipo da exceção e motivo.

## Tipos das colunas (Transform)

Levantamento feito em leitura sobre os 2.153 CSVs de `data/raw/inmet` dos anos 2000, 2005, 2010, 2015, 2020 e 2024. Os tipos das observações, o tratamento de falhas e a validação do cabeçalho são **decisões confirmadas, ainda não implementadas**. Os metadados continuam como proposta. A tipagem vale para as colunas já padronizadas com os rótulos de `Col`: os perfis de 2000–2015 trazem rótulos diferentes para data, hora e radiação, que são renomeados antes. Até a implementação, todas as colunas chegam como `String`.

### Regras comuns às medições

- **Decimal:** vírgula, às vezes sem zero à esquerda (`996,3`, `,5`). Trocar `,` por `.` antes do `cast`.
- **Nulo:** `-9999` em 2000–2015 e campo vazio em 2020 e 2024. Ambos viram nulo. `-9999` fica fora da faixa física de todas as colunas. `NA`, `NULL` e `N/A` não apareceram nos dados reais.
- **Zero:** `0` é medição válida, não ausência.
- **Ordem:** sentinelas e vazio → nulo, vírgula → ponto, `cast`.
- **Largura:** todas as linhas têm 20 campos. O último é vazio e é descartado (`column_19`).
- **Falha de conversão:** valor preenchido, diferente de `-9999`, que não converte vira nulo e gera um `warning` por arquivo e coluna, com `file_id`, contagem e até 5 exemplos. O arquivo não é rejeitado. `-9999` e vazio não geram log.

### Cabeçalho

Depois de padronizado, o conjunto de colunas precisa ser exatamente o de `Col`. Com coluna faltando ou sobrando, o arquivo é ignorado com aviso (`InvalidInmetSchemaError`) e o lote segue, como na Extract.

### Observações

| Coluna (`Col`) | Tipo | Faixa observada | Observação |
| --- | --- | --- | --- |
| `date` e `time_utc` | `Datetime` UTC, numa única coluna `observed_at` | — | Data `2000-05-09` até 2015 e `2024/01/01` depois. Hora `00:00` até 2015 e `0000 UTC` depois. Exige parsing próprio por formato. O horário já está em UTC: só se marca o fuso, sem converter. |
| `precip` | Float32 | 0 – 96,8 | 1 casa decimal. |
| `pressure`, `pressure_max`, `pressure_min` | Float32 | 720 – 1049,9 | 1 casa decimal. |
| `radiation` | Float32 | 0 – 50 130 | Veja a decisão em aberto sobre escala. |
| `temp`, `temp_max`, `temp_min` | Float32 | -51,6 – 45,0 | Mínimos muito baixos para o Brasil, a conferir na etapa de qualidade. |
| `dew_point`, `dew_point_max`, `dew_point_min` | Float32 | -59,1 – 44,9 | Mesma observação. |
| `humidity`, `humidity_max`, `humidity_min` | Int16 | 3 – 100 | Quase sempre inteiro. Só 2 valores em todo o lote têm decimal; eles são arredondados com `half_to_even` (`84,5` → 84, `85,5` → 86) antes do `cast`. |
| `wind_dir` | Int16 | 1 – 360 | Mesma regra de arredondamento. 360 é norte e não aparece 0. |
| `wind_speed`, `wind_gust` | Float32 | 0 – 29,1 e 0 – 99,7 | 1 casa decimal. |

As colunas de saída levam os nomes dos membros de `Col` (`precip`, `temp`, ...), com `observed_at` no lugar de `date` e `time_utc`.

### Metadados do cabeçalho (proposta)

| Campo | Tipo proposto | Observação |
| --- | --- | --- |
| Região, UF | `Categorical` | Valores repetidos. |
| Estação | `String` | Com acentos e espaços. |
| Código WMO | `String` | Texto (`A101`), não número. |
| Latitude, longitude | Float64 | 8 casas decimais, vírgula. Float32 perderia precisão. |
| Altitude | Float64 | Mistura inteiro (`85`) e decimal (`61,25`). |
| Data de fundação | `Date` | `2000-05-09` em 2000–2015 e `24/11/04` (ano de 2 dígitos) em 2020 e 2024. |

## Testes

```bash
uv run --locked pytest -q
```

A suíte cobre a Extract v1 e a descoberta de arquivos. Usa só CSVs sintéticos em diretórios temporários (fixtures em `tests/conftest.py`) e dispensa banco, Docker e dados reais. Os testes de integração com o PostgreSQL entram com a etapa 4.

| Arquivo | Foco |
| --- | --- |
| `test_data_paths.py` | Seleção do ano, extensões, ordem, pasta vazia, ausente ou inválida. |
| `test_extract_inmet.py` | Campos do registro, ordem, acentos, vazios, zeros, sentinelas e leitura sob demanda. |
| `test_extract_inmet_errors.py` | Erros de estrutura, avisos, continuidade do lote e duplicatas de estação/ano. |
| `test_extract_inmet_contract.py` | Nomes e datas, causa do erro de sintaxe, falhas de abertura e erro inesperado. |
| `test_historical_profiles.py` | Perfis sintéticos de 2000, 2010 e 2024. |

## Decisões em aberto

- **Formatos de origem:** aceitar ou não 19 campos no cabeçalho, e como validar metadados, rótulos repetidos e o campo final sem nome. Os testes atuais exigem 20 campos.
- **Transform e Parquet:** esquema das saídas, sentinelas e limites por variável, critérios de quarentena, vínculo com a linha de origem, particionamento e retenção.
- **Tipos na Transform:** escala da radiação, que vai a 50 130 nos anos antigos e a 8 208,9 em 2020 e 2024 (a verificar por ano). Tipagem dos metadados, incluindo a regra de século para o ano de 2 dígitos da data de fundação. Se rótulo repetido no cabeçalho também conta como cabeçalho fora da spec.
- **Banco e carga:** chave de uma observação, regra para conflitos, unidade de transação e estratégia de reprocessamento.
- **Operação:** como coletar e armazenar métricas das execuções.

O pipeline roda **localmente**: só o PostgreSQL usa Docker (Compose), e o restante executa na máquina com `uv`. Ficam **fora do escopo** a execução em nuvem, a containerização do pipeline, a análise exploratória, a pesquisa climática, dashboards e modelos de aprendizado de máquina. Esses projetos poderão consumir os dados publicados.

## Estrutura

```text
inmet_weather_pipeline/
├── data/raw/inmet/<ano>/       # CSVs originais do INMET (imutáveis)
├── data/processed/             # Destino previsto dos Parquets gravados no fim da Transform
├── logs/                       # inmet_weather_pipeline.log, criado por configure_logging
├── notebooks/                  # Notebooks históricos (grupo `notebooks` do uv)
├── outputs/                    # Figuras e tabelas auxiliares
├── src/inmet_weather_pipeline/
│   ├── etl/
│   │   ├── extract.py          # InmetExtractor
│   │   └── transform.py        # InmetTransformer (rascunho) e InmetTransformerV2 (esqueleto)
│   ├── exceptions.py           # Exceções de domínio
│   ├── logging_config.py       # configure_logging
│   ├── models.py               # InmetFileRecord, TransformedFile
│   └── utils/
│       ├── column_names.py     # Col
│       └── data_paths.py       # DataPaths
├── tests/                      # Suíte pytest
├── pyproject.toml              # Dependências e configuração
└── uv.lock                     # Versões travadas das dependências
```

Os notebooks são anteriores à API atual e podem não executar. O `01-inventory` e o `03-transform-exploration` ainda usam pandas e DuckDB, que saíram das dependências. Para abri-los: `uv run --locked --group notebooks jupyter lab`.

## Fonte dos dados

Ao redistribuir dados derivados deste pipeline, atribua a fonte ao **INMET** ([históricos anuais](https://portal.inmet.gov.br/dadoshistoricos/) · [catálogo de estações](https://portal.inmet.gov.br/paginas/catalogoaut/)) e preserve estação, período e arquivo de origem.
