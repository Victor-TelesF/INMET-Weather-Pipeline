# Visão geral do projeto

[← README](../README.md) · [Dicionário de dados](data-dictionary.md) · [Limitações](limitations.md)

O INMET publica, por ano, um CSV com as medições horárias de cada estação automática. O
pipeline transforma esses arquivos em um banco PostgreSQL consultável, com tipos certos,
erros conhecidos tratados e cada medição ligada ao arquivo de onde veio.

| O que há nos dados | Quantidade |
| --- | --- |
| Período | 2000 a 2026 (2026 até 30/11) |
| Estações | 704 |
| Arquivos anuais | 10.683 |
| Observações horárias | 90,0 milhões |
| Medições por observação | 17 |
| Valores anulados, com o original guardado | 355.790 |
| Registros de valores suspeitos | 4.784 |

Contagens de dezembro de 2026. Elas mudam quando o INMET publica novos meses.

## O caminho do dado

```mermaid
flowchart TD
    portal["Portal do INMET<br/>um ZIP por ano"] --> dl["Download"]
    dl --> raw[("data/raw/inmet/&lt;ano&gt;/<br/>CSVs originais")]
    raw --> ext["Extract<br/>nome, estrutura e código da estação"]
    ext --> types["Transform: tipos<br/>texto vira número e data em UTC"]
    types --> qa["Transform: qualidade<br/>anula o impossível, registra o suspeito"]
    qa --> writer["ParquetWriter"]
    writer --> pq[("data/processed/<br/>Parquet")]
    pq --> load["Load<br/>uma transação por arquivo"]
    load --> pg[("PostgreSQL<br/>schema core")]

    classDef step fill:#065f46,stroke:#10b981,color:#ecfdf5;
    classDef data fill:#1e3a8a,stroke:#60a5fa,color:#eff6ff;
    class dl,ext,types,qa,writer,load step;
    class raw,pq,pg data;
```

| Etapa | Pergunta que responde | Quando algo dá errado |
| --- | --- | --- |
| **Download** | Tenho os arquivos do ano? | Tenta até 5 vezes; depois pula o ano, com aviso |
| **Extract** | O arquivo é legível e é o certo? | Pula o arquivo, com aviso |
| **Tipos** | O texto é um número ou uma data? | O valor vira nulo, com aviso; cabeçalho desconhecido pula o arquivo |
| **Qualidade** | O número é possível? | O valor vira nulo, e o original vai para a quarentena |
| **Parquet** | Foi gravado por inteiro? | Interrompe o lote, sem deixar arquivo pela metade |
| **Load** | Está no banco, sem duplicar? | Desfaz o arquivo atual e para; os anteriores ficam |

Os CSVs são lidos um por vez, então a memória não cresce com a quantidade de arquivos.

## Um valor, do CSV ao banco

Exemplo ilustrativo com três medições da mesma hora:

| No CSV | Depois dos tipos | Depois da qualidade | No banco |
| --- | --- | --- | --- |
| Temperatura `24,1` | `24.1` | `24.1` | `observations.temp` = 24,1 |
| Chuva `-9999` | nulo (ausente) | nulo | `observations.precip` nulo, sem outro registro |
| Umidade `130` | `130` | nulo (impossível) | `observations.humidity` nulo e uma linha em `quarantine` com 130 |

A linha nunca é removida: só o valor ruim é anulado, e as outras medições da hora ficam.

## Como o banco se organiza

```mermaid
erDiagram
    stations ||--o{ source_files : "tem arquivos"
    stations ||--o{ observations : "tem medições"
    source_files ||--o{ observations : "origina"
    source_files ||--o{ quarantine : "tem anulados"
    source_files ||--o{ suspects : "tem suspeitos"
    stations {
        text station_code PK
        text name "ano mais recente"
    }
    source_files {
        text file_id PK
        text station_code FK
        smallint year
    }
    observations {
        text station_code PK, FK
        timestamptz observed_at PK
        text file_id FK
    }
    quarantine {
        text file_id PK, FK
        timestamptz observed_at PK
        text variable PK
        text rule PK
    }
    suspects {
        text file_id PK, FK
        timestamptz observed_at PK
        text variable PK
        text rule PK
    }
```

O diagrama mostra só as chaves. Todas as colunas estão no
[dicionário de dados](data-dictionary.md).

## Decisões principais

| Decisão | Por quê |
| --- | --- |
| Parquet entre a Transform e o banco | A carga pode ser repetida sem processar os CSVs de novo |
| Valor impossível vira nulo, e a linha continua | Rejeitar a linha perderia as medições boas da mesma hora |
| Valor suspeito fica e é registrado à parte | Raro não é impossível; quem analisa decide se usa |
| Coordenadas em `stations` e em `source_files` | A posição cadastrada muda entre os anos em centenas de estações |
| `DELETE` + `COPY` por arquivo na carga | Recarregar não duplica e remove linhas que sumiram da origem |
| Horários em UTC | É como o INMET publica; evita erro de fuso e de horário de verão |

## Consultas de exemplo

Médias mensais de uma estação. Conte sempre as horas válidas, porque um mês pode estar
incompleto:

```sql
SELECT date_trunc('month', observed_at, 'UTC') AS month,
       round(avg(temp)::numeric, 1) AS temp_mean,
       count(temp) AS valid_hours
FROM core.observations
WHERE station_code = 'A001'
GROUP BY month
ORDER BY month;
```

Medições com o nome e a posição cadastrados **naquele ano**:

```sql
SELECT o.observed_at, o.temp, f.name, f.latitude, f.longitude
FROM core.observations AS o
JOIN core.source_files AS f USING (file_id)
WHERE o.station_code = 'A001'
ORDER BY o.observed_at
LIMIT 24;
```

Valores anulados de uma estação, com o original e a regra:

```sql
SELECT q.observed_at, q.variable, q.value, q.rule
FROM core.quarantine AS q
JOIN core.source_files AS f USING (file_id)
WHERE f.station_code = 'A001'
ORDER BY q.observed_at;
```

Temperaturas sem os valores suspeitos:

```sql
SELECT o.station_code, o.observed_at, o.temp
FROM core.observations AS o
WHERE o.station_code = 'A001'
  AND o.temp IS NOT NULL
  AND NOT EXISTS (
      SELECT 1
      FROM core.suspects AS s
      WHERE s.file_id = o.file_id
        AND s.observed_at = o.observed_at
        AND s.variable = 'temp'
  );
```

Para executar o pipeline, veja o [README](../README.md#início-rápido). Para ver como foi a execução (tempo,
volume e qualidade por ano), gere o [painel de monitoramento](../README.md#painel-de-monitoramento).
