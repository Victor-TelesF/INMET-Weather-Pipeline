# 🌦️ inmet_weather_pipeline

[![Python 3.14](https://img.shields.io/badge/Python-3.14-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![uv](https://img.shields.io/badge/uv-Astral-blueviolet?style=for-the-badge&logo=astral&logoColor=white)](https://docs.astral.sh/uv/)
[![pytest](https://img.shields.io/badge/Tests-pytest-orange?style=for-the-badge&logo=pytest&logoColor=white)](#testes)

Pipeline de engenharia de dados meteorológicos para as estações automáticas do **INMET**. O objetivo é processar as séries históricas anuais em lote, preservar os CSVs originais e publicar no **PostgreSQL** observações com qualidade, linhagem e auditoria, para consumo por projetos externos de pesquisa, visualização e modelagem.

## Pipeline

```mermaid
flowchart LR
    raw["📂 CSVs INMET"] --> ext["🐍 Extract v1<br/>(Implementado)"]
    ext --> trf["⚡ Transform: tipos<br/>(Implementado)"]
    trf --> qa["⚡ Qualidade<br/>+ Parquet"]
    qa --> load["🐍 Load<br/>psycopg 3 + COPY → staging"]
    load --> pg["🐘 PostgreSQL"]

    classDef done fill:#065f46,stroke:#10b981,color:#ecfdf5;
    classDef plan fill:#0f172a,stroke:#38bdf8,stroke-dasharray:5 4,color:#e2e8f0;
    class ext,trf done;
    class qa,load,pg plan;
```

| Etapa | Estado | Escopo |
| --- | --- | --- |
| 1. Extract | Implementada (v1) | Descoberta por ano, validação de nome, estrutura e código da estação, leitura em lote com a biblioteca padrão e resumo da execução no log. |
| 2a. Transform: tipos e esquema | Implementada | Validação do cabeçalho, nomes canônicos, tipos, `observed_at` em UTC, `station_code` e metadados da estação tipados (Polars). |
| 2b. Transform: qualidade | Planejada | Limites físicos, escala da radiação, quarentena e vínculo com a linha de origem. |
| 2c. Transform: Parquet | Planejada | Gravação em `data/processed/` por um componente próprio (`ParquetWriter`), depois da qualidade. |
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
from inmet_weather_pipeline.extract.extractor import InmetExtractor
from inmet_weather_pipeline.transform.transformer import InmetTransformer
from inmet_weather_pipeline.logging_config import configure_logging

configure_logging()  # avisos e resumo em logs/inmet_weather_pipeline.log

registros = InmetExtractor(year=2024).iter_file_records()

for arquivo in InmetTransformer(registros).iter_transformed_files():
    print(arquivo.file_id, arquivo.metadata.name, arquivo.data.height)
```

As duas etapas funcionam sob demanda: um arquivo é lido e transformado por vez, conforme o consumo. Arquivos rejeitados geram um aviso no log; ao fim de uma iteração completa, o Extract registra um resumo da execução.

## Extract v1

O construtor de `InmetExtractor` descobre os CSVs da pasta anual (`find_csv_paths`, em `extract/discovery.py`, ordenados por caminho). `iter_file_records()` abre um arquivo por vez, conforme o consumo, e entrega um `InmetFileRecord` por CSV aceito. Para incluir CSVs adicionados depois, crie uma nova instância.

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
- Linhas 1 a 8: metadados. O código da estação do nome precisa ser igual ao `CODIGO (WMO)` da linha 4; UF e nome da estação não são comparados.
- Linha 9: cabeçalho com 20 campos, começando por `Data`/`Hora UTC` ou `DATA (YYYY-MM-DD)`/`HORA (UTC)`. O 20º campo pode ser um rótulo vazio (`;` final).
- Pelo menos uma observação, todas com a mesma largura do cabeçalho.
- Os valores não são interpretados: vazio chega como `""`, zero como `"0"`, decimal como `"23,6"`, e sentinelas como `NA`, `NULL`, `N/A` e `-9999` mantêm a grafia original. A interpretação é papel da Transform.

### Falhas

| Situação | Comportamento |
| --- | --- |
| Pasta anual ausente ou que é um arquivo | O construtor lança `FileNotFoundError` ou `NotADirectoryError`. |
| Pasta sem CSVs | `find_csv_paths` devolve lista vazia. O primeiro avanço do iterador lança `NoInmetFilesFoundError`. |
| Nome inválido, data inválida ou invertida, ano final diferente do solicitado | Aviso no log e segue para o próximo arquivo. |
| CSV vazio, sem metadados completos, sem cabeçalho ou sem observações | Aviso com `EmptyInmetFileError` e segue. |
| Sintaxe CSV inválida, cabeçalho desconhecido ou com largura incorreta, observação com largura diferente | Aviso com `InvalidInmetCsvStructureError` e segue. |
| Código da estação do nome diferente do `CODIGO (WMO)` | Aviso com `InmetStationCodeMismatchError` e segue. |
| `FileNotFoundError`, `IsADirectoryError` ou `PermissionError` ao abrir | Aviso e segue. |
| Todos os CSVs rejeitados | O iterador se esgota sem registros. |
| Mesma estação e ano em dois arquivos aceitos | Dois registros com o mesmo `file_id`, que o `path` distingue, e um aviso com os dois nomes. |
| Qualquer outro erro de leitura | Propaga. |

Cada aviso de arquivo ignorado informa arquivo, tipo da exceção e motivo.

### Resumo da execução

Ao fim de uma iteração **completa** de `iter_file_records()`, o Extract registra um único registro INFO:

```text
Extração concluída | ano=2024 | arquivos=565 | aceitos=565 | rejeitados=0 | duplicatas=0 | linhas=4962960
```

Quando há rejeições, o resumo acrescenta a contagem por tipo de exceção (`InvalidInmetFilenameError=1`...). Um arquivo rejeitado não conta como duplicata. Consumo parcial do iterador não emite resumo, e os contadores reiniciam a cada chamada.

## Transform: tipos e esquema

`InmetTransformer` recebe o iterador de `InmetFileRecord` e `iter_transformed_files()` entrega um `TransformedFile` por arquivo aceito, na ordem recebida. Nada é processado antes do primeiro `next()`. A classe trabalha só em memória; a gravação em Parquet fica para a etapa 2c.

| Campo de `TransformedFile` | Tipo | Conteúdo |
| --- | --- | --- |
| `file_id` | `str` | Copiado do `InmetFileRecord`. |
| `path` | `Path` | CSV de origem. |
| `metadata` | `StationMetadata` | Metadados tipados da estação. |
| `data` | `pl.DataFrame` | Observações no esquema `OUTPUT_SCHEMA` (`contracts/schema.py`). |

### Observações

As colunas de saída levam os nomes dos membros de `Col` (`precip`, `temp`, ...), com `observed_at` no lugar de `date` e `time_utc`, e `station_code` como primeira coluna. `station_code` e `observed_at` formam a chave natural da observação. As faixas abaixo vêm de um levantamento sobre os 2.153 CSVs dos anos 2000, 2005, 2010, 2015, 2020 e 2024.

| Coluna | Tipo | Faixa observada | Observação |
| --- | --- | --- | --- |
| `station_code` | `String` | — | Código da estação do `file_id` (`A001` em `A001_2024`), igual em todas as linhas. |
| `observed_at` | `Datetime` UTC | — | Data `2000-05-09` até 2015 e `2024/01/01` depois; hora `00:00` até 2015 e `0000 UTC` depois. O horário já está em UTC: só se marca o fuso, sem converter. |
| `precip` | Float32 | 0 – 96,8 | 1 casa decimal. |
| `pressure`, `pressure_max`, `pressure_min` | Float32 | 720 – 1049,9 | 1 casa decimal. |
| `radiation` | Float32 | 0 – 50 130 | Escala por ano em aberto (etapa 2b). |
| `temp`, `temp_max`, `temp_min` | Float32 | -51,6 – 45,0 | Mínimos muito baixos para o Brasil, a conferir na etapa de qualidade. |
| `dew_point`, `dew_point_max`, `dew_point_min` | Float32 | -59,1 – 44,9 | Mesma observação. |
| `humidity`, `humidity_max`, `humidity_min` | Int16 | 3 – 100 | Quase sempre inteiro; os raros decimais são arredondados com `half_to_even` (`84,5` → 84, `85,5` → 86). |
| `wind_dir` | Int16 | 1 – 360 | Mesma regra de arredondamento. 360 é norte e não aparece 0. |
| `wind_speed`, `wind_gust` | Float32 | 0 – 29,1 e 0 – 99,7 | 1 casa decimal. |

Regras comuns às medições, nesta ordem:

1. `-9999` (2000–2015) e campo vazio (2020 e 2024) viram nulo. São dado ausente e não geram log.
2. A vírgula decimal vira ponto (`,5` → 0.5, `996,3` → 996.3).
3. Conversão para o tipo final. `0` é medição válida.

Valor preenchido que não converte (texto, data inexistente, Int16 fora da faixa) vira nulo e gera um `warning` por arquivo e coluna, com arquivo, `file_id`, contagem e até 5 exemplos. O arquivo não é rejeitado.

### Metadados da estação

`StationMetadata` tem um registro por arquivo (código + ano), sem deduplicação: das 598 estações dos dados locais, 480 mudam coordenadas ou altitude entre os anos e 20 mudam de nome. As 8 linhas são lidas pela posição, porque os rótulos variam entre os perfis.

| Campo | Tipo | Origem |
| --- | --- | --- |
| `station_code` | `str` | Código do `file_id`, o mesmo de `data`. |
| `region`, `uf`, `name` | `str` | Linhas 1, 2 e 3. |
| `latitude`, `longitude`, `altitude` | `float \| None` | Linhas 5, 6 e 7, com vírgula decimal. |
| `founded_on` | `date \| None` | Linha 8: `2000-05-07` até 2015 e `07/05/00` (dd/mm/aa) em 2020 e 2024. |

Campo numérico ou de data que não converte fica `None` e gera um `warning`, sem rejeitar o arquivo. Se o `CODIGO (WMO)` divergir do código do `file_id`, a Transform também avisa; no pipeline completo esse caso já foi rejeitado pelo Extract.

### Falhas

| Situação | Comportamento |
| --- | --- |
| Coluna esperada ausente ou coluna excedente, depois da padronização | Arquivo ignorado com aviso (`InvalidInmetSchemaError`) e o lote segue. |
| Último rótulo do cabeçalho preenchido, rótulo repetido ou dois rótulos para a mesma coluna | Idem. |
| Valor de medição ou metadado que não converte | Nulo (ou `None`) com aviso; o arquivo segue. |
| Lote vazio ou todo rejeitado | O iterador se esgota sem registros. |
| Qualquer outro erro | Propaga. |

## Testes

```bash
uv run --locked pytest -q
```

A suíte cobre a Extract v1, o monitoramento do Extract, a Transform e a descoberta de arquivos. Usa só dados sintéticos: CSVs em diretórios temporários para o Extract e registros em memória para a Transform (fixtures em `tests/conftest.py`). Dispensa banco, Docker e dados reais. Os testes de integração com o PostgreSQL entram com a etapa 4.

| Arquivo | Foco |
| --- | --- |
| `extract/test_extract_discovery.py` | Seleção do ano, extensões, ordem, pasta vazia, ausente ou inválida. |
| `extract/test_extract_reading.py` | Campos do registro, ordem, acentos, vazios, zeros, sentinelas e leitura sob demanda. |
| `extract/test_extract_errors.py` | Erros de estrutura, avisos, continuidade do lote e duplicatas de estação/ano. |
| `extract/test_extract_contract.py` | Nomes e datas, causa do erro de sintaxe, falhas de abertura e erro inesperado. |
| `extract/test_extract_monitoring.py` | Resumo da execução, duplicatas e conferência do código da estação. |
| `extract/test_extract_profiles.py` | Perfis sintéticos de 2000, 2010 e 2024. |
| `transform/test_transform_types.py` | Esquema de saída nos dois perfis, nulos, decimais, arredondamento, falhas de conversão, cabeçalhos fora da spec, metadados e leitura sob demanda. |

## Decisões em aberto

- **Formatos de origem:** aceitar ou não 19 campos no cabeçalho. Os testes atuais exigem 20 campos. Rótulo repetido no cabeçalho foi implementado como cabeçalho fora da spec e aguarda confirmação.
- **Transform:** escala da radiação, que vai a 50 130 nos anos antigos e a 8 208,9 em 2020 e 2024 (a verificar por ano); se a Transform mantém a conferência do código WMO, que o Extract já faz.
- **Qualidade e Parquet:** limites por variável, critérios de quarentena, vínculo com a linha de origem, nomes dos arquivos (com duplicatas de estação e ano), escrita atômica, particionamento e retenção.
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
│   ├── config.py               # DataPaths: caminhos de dados e de logs
│   ├── exceptions.py           # Exceções de domínio
│   ├── logging_config.py       # configure_logging
│   ├── contracts/              # Contratos entre as etapas
│   │   ├── columns.py          # Col e SOURCE_LABELS
│   │   ├── records.py          # InmetFileRecord, StationMetadata, TransformedFile
│   │   └── schema.py           # OUTPUT_SCHEMA
│   ├── extract/
│   │   ├── discovery.py        # find_csv_paths
│   │   └── extractor.py        # InmetExtractor
│   └── transform/
│       ├── transformer.py      # InmetTransformer
│       └── parquet_writer.py   # ParquetWriter (esboço, sem implementação)
├── tests/                      # Suíte pytest, espelhando o src
│   ├── conftest.py             # Fixtures de CSVs sintéticos
│   ├── extract/
│   └── transform/
├── pyproject.toml              # Dependências e configuração
└── uv.lock                     # Versões travadas das dependências
```

Os notebooks são anteriores à API atual e podem não executar. O `01-inventory` e o `03-transform-exploration` ainda usam pandas e DuckDB, que saíram das dependências. Para abri-los: `uv run --locked --group notebooks jupyter lab`.

## Fonte dos dados

Ao redistribuir dados derivados deste pipeline, atribua a fonte ao **INMET** ([históricos anuais](https://portal.inmet.gov.br/dadoshistoricos/) · [catálogo de estações](https://portal.inmet.gov.br/paginas/catalogoaut/)) e preserve estação, período e arquivo de origem.
