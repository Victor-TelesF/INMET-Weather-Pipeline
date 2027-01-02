# Dicionário de dados

[← README](../README.md) · [Visão geral](overview.md) · [Limitações](limitations.md)

As tabelas ficam no schema `core` do PostgreSQL. Os Parquets de `data/processed/` têm os
mesmos nomes de coluna.

| Tabela | Uma linha por | Parquet de origem |
| --- | --- | --- |
| [`stations`](#stations) | Estação | `station_metadata/<ano>.parquet` |
| [`source_files`](#source_files) | CSV do INMET (estação e ano) | `station_metadata/<ano>.parquet` |
| [`observations`](#observations) | Estação e hora | `observations/<ano>/<nome do CSV>.parquet` |
| [`quarantine`](#quarantine-e-suspects) | Valor anulado e regra | `quarantine/<ano>.parquet` |
| [`suspects`](#quarantine-e-suspects) | Valor suspeito e regra | `suspects/<ano>.parquet` |

**Como ler um nulo em `observations`:** ou o INMET não mediu (`-9999` ou vazio no CSV), ou o
texto não era um número, ou a qualidade anulou o valor. Só no último caso há uma linha em
`quarantine`. Zero é sempre uma medição.

## stations

Cadastro da estação, com os valores do **ano mais recente** carregado.

| Coluna | Tipo | Nulo? | Significado |
| --- | --- | --- | --- |
| `station_code` | `text` | Não | **Chave.** Código do INMET: uma letra e três números, como `A001` |
| `name` | `text` | Não | Nome da estação |
| `uf` | `text` | Não | Sigla da unidade federativa |
| `region` | `text` | Não | Região: `N`, `NE`, `CO`, `SE` ou `S` |
| `latitude` | `double precision` | Sim | Graus decimais; negativa ao sul do Equador |
| `longitude` | `double precision` | Sim | Graus decimais; negativa a oeste de Greenwich |
| `altitude` | `double precision` | Sim | Metros |
| `founded_on` | `date` | Sim | Data de fundação da estação |

## source_files

Um registro por CSV, com o cadastro **como veio naquele ano**. Use as coordenadas daqui ao
analisar medições antigas.

| Coluna | Tipo | Nulo? | Significado |
| --- | --- | --- | --- |
| `file_id` | `text` | Não | **Chave.** Estação e ano, como `A001_2024` |
| `station_code` | `text` | Não | Estação; aponta para `stations` |
| `year` | `smallint` | Não | Ano do arquivo |
| `source_path` | `text` | Não | Caminho do CSV original, relativo à raiz do projeto |
| `name` | `text` | Não | Nome da estação naquele ano |
| `latitude` | `double precision` | Sim | Graus decimais, naquele ano |
| `longitude` | `double precision` | Sim | Graus decimais, naquele ano |
| `altitude` | `double precision` | Sim | Metros, naquele ano |

## observations

Medições horárias. A chave é `station_code` + `observed_at`.

| Coluna | Tipo | Nulo? | Significado |
| --- | --- | --- | --- |
| `station_code` | `text` | Não | **Chave.** Estação; aponta para `stations` |
| `observed_at` | `timestamptz` | Não | **Chave.** Data e hora da observação, em **UTC** |
| `file_id` | `text` | Não | Arquivo de origem; aponta para `source_files` |

### Medições

Todas aceitam nulo. `_max` e `_min` são os extremos **da hora anterior** à observação, e não
do dia. A faixa válida inclui os extremos; fora dela o valor é anulado.

| Coluna | Tipo | Unidade | Faixa válida | Significado |
| --- | --- | --- | --- | --- |
| `temp` | `real` | °C | −90 a 60 | Temperatura do ar (bulbo seco) |
| `temp_max` | `real` | °C | −90 a 60 | Máxima na hora anterior |
| `temp_min` | `real` | °C | −90 a 60 | Mínima na hora anterior |
| `dew_point` | `real` | °C | −90 a 60 | Temperatura do ponto de orvalho |
| `dew_point_max` | `real` | °C | −90 a 60 | Máxima na hora anterior |
| `dew_point_min` | `real` | °C | −90 a 60 | Mínima na hora anterior |
| `humidity` | `smallint` | % | 0 a 100 | Umidade relativa do ar |
| `humidity_max` | `smallint` | % | 0 a 100 | Máxima na hora anterior |
| `humidity_min` | `smallint` | % | 0 a 100 | Mínima na hora anterior |
| `precip` | `real` | mm | 0 ou mais | Precipitação total da hora |
| `pressure` | `real` | hPa (mB) | 300 a 1100 | Pressão **ao nível da estação**, e não do mar |
| `pressure_max` | `real` | hPa (mB) | 300 a 1100 | Máxima na hora anterior |
| `pressure_min` | `real` | hPa (mB) | 300 a 1100 | Mínima na hora anterior |
| `radiation` | `real` | kJ/m² | 0 ou mais | Radiação global acumulada na hora |
| `wind_dir` | `smallint` | graus | 0 a 360 | Direção do vento |
| `wind_speed` | `real` | m/s | 0 a 75 | Velocidade média do vento |
| `wind_gust` | `real` | m/s | 0 a 75 | Rajada máxima |

Umidade e direção do vento são arredondadas para inteiro; no empate, vai para o par mais
próximo (84,5 vira 84, e 85,5 vira 86).

### Nome de cada coluna no CSV do INMET

Quando há dois rótulos, eles mudam conforme o ano do arquivo.

| Coluna | Rótulo original |
| --- | --- |
| `observed_at` | `Data` e `Hora UTC`, ou `DATA (YYYY-MM-DD)` e `HORA (UTC)` |
| `temp` | `TEMPERATURA DO AR - BULBO SECO, HORARIA (°C)` |
| `temp_max` | `TEMPERATURA MÁXIMA NA HORA ANT. (AUT) (°C)` |
| `temp_min` | `TEMPERATURA MÍNIMA NA HORA ANT. (AUT) (°C)` |
| `dew_point` | `TEMPERATURA DO PONTO DE ORVALHO (°C)` |
| `dew_point_max` | `TEMPERATURA ORVALHO MAX. NA HORA ANT. (AUT) (°C)` |
| `dew_point_min` | `TEMPERATURA ORVALHO MIN. NA HORA ANT. (AUT) (°C)` |
| `humidity` | `UMIDADE RELATIVA DO AR, HORARIA (%)` |
| `humidity_max` | `UMIDADE REL. MAX. NA HORA ANT. (AUT) (%)` |
| `humidity_min` | `UMIDADE REL. MIN. NA HORA ANT. (AUT) (%)` |
| `precip` | `PRECIPITAÇÃO TOTAL, HORÁRIO (mm)` |
| `pressure` | `PRESSAO ATMOSFERICA AO NIVEL DA ESTACAO, HORARIA (mB)` |
| `pressure_max` | `PRESSÃO ATMOSFERICA MAX.NA HORA ANT. (AUT) (mB)` |
| `pressure_min` | `PRESSÃO ATMOSFERICA MIN. NA HORA ANT. (AUT) (mB)` |
| `radiation` | `RADIACAO GLOBAL (Kj/m²)` ou `RADIACAO GLOBAL (KJ/m²)` |
| `wind_dir` | `VENTO, DIREÇÃO HORARIA (gr) (° (gr))` |
| `wind_speed` | `VENTO, VELOCIDADE HORARIA (m/s)` |
| `wind_gust` | `VENTO, RAJADA MAXIMA (m/s)` |

## quarantine e suspects

As duas tabelas têm as mesmas colunas. A diferença está no que aconteceu com o valor:

- **`quarantine`:** era impossível ou estava em um período de radiação fora de escala. Ficou
  **nulo** em `observations`, e o original está só aqui.
- **`suspects`:** é estranho, mas possível. **Continua** em `observations`.

| Coluna | Tipo | Nulo? | Significado |
| --- | --- | --- | --- |
| `file_id` | `text` | Não | **Chave.** Arquivo de origem; aponta para `source_files` |
| `observed_at` | `timestamptz` | Não | **Chave.** Data e hora da observação, em UTC |
| `variable` | `text` | Não | **Chave.** Coluna de `observations`, como `wind_gust` |
| `value` | `real` | Não | Valor original |
| `rule` | `text` | Não | **Chave.** Regra que pegou o valor |

### Regras

| `rule` | Tabela | Condição | Linhas |
| --- | --- | --- | --- |
| `out_of_range` | `quarantine` | Fora da faixa válida da medição | 31 |
| `radiation_scale` | `quarantine` | Radiação em período fora de escala, detectado pela posição do sol | 355.759 |
| `gust_isolated_peak` | `suspects` | Rajada de 25 m/s ou mais, sem chuva de 1 h antes a 1 h depois e com rajadas vizinhas abaixo de 10 m/s | 186 |
| `gust_extreme` | `suspects` | Rajada acima de 50 m/s | 25 |
| `min_above_max` | `suspects` | Mínima maior que a máxima na mesma hora | 580 |
| `gust_below_wind` | `suspects` | Rajada menor que o vento médio na mesma hora | 518 |
| `temp_outlier` | `suspects` | Temperatura mais de 7 °C além do extremo típico da estação no mês | 3.475 |

Contagens de dezembro de 2026, nos 27 anos. `min_above_max` e `gust_below_wind` comparam dois
valores e gravam **duas linhas por caso**. Um valor que cai em duas regras também gera duas
linhas.

## Parquet: o que muda

- `station_metadata` reúne as colunas de `stations` e de `source_files`, uma linha por CSV, sem
  `year`, que sai do `file_id`.
- Tipos equivalentes: `text` é `String`, `timestamptz` é `Datetime` em UTC, `real` é `Float32`,
  `double precision` é `Float64`, `smallint` é `Int16` e `date` é `Date`.

## Tabela de referência

`reference/temperature_limits.csv` guarda o extremo típico de temperatura de cada estação e
mês, usado pela regra `temp_outlier`.

| Coluna | Significado |
| --- | --- |
| `station_code` | Estação |
| `month` | Mês, de 1 a 12, em UTC |
| `years` | Quantos anos de histórico entraram no cálculo; no mínimo 3 |
| `low` | Mediana, entre os anos, da menor temperatura do mês (°C) |
| `high` | Mediana, entre os anos, da maior temperatura do mês (°C) |

A margem de 7 °C não está incluída. Ao aplicar a regra, vale o limite mais folgado entre o mês,
o anterior e o seguinte.
