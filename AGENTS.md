# inmet_weather_pipeline — orientações ao agente

## Objetivo e limites

O inmet_weather_pipeline é um projeto de engenharia de dados meteorológicos do INMET.
Ajude o autor a entender e revisar cada camada após sua implementação. Preserve
a autoria: diagnostique, explique e proponha o próximo passo; só implemente uma
solução quando houver pedido explícito para isso.

- Responda em português, com explicações práticas e relatórios concisos.
- Uma solicitação de revisão autoriza leitura e execução dos testes existentes,
  mas não autoriza criar/editar testes nem modificar código de produção.
- Só crie ou corrija testes após autorização explícita para essa etapa e escopo.
  Um pedido como “crie os testes destes casos” já é autorização; não peça de novo.
- Autorização para testes não autoriza mudanças em produção. Se um teste revelar
  um bug, mantenha a evidência e reporte-o, mesmo que a suíte termine com falhas.
- Só corrija produção quando o autor pedir expressamente. Restrinja a alteração
  ao escopo autorizado; não faça refatorações, formatação ou melhorias paralelas.
- Em auditorias, não entregue patches ou soluções completas prontas para copiar
  sem pedido. Dê diagnóstico, exemplo de entrada/saída e pistas suficientes para
  o autor investigar. Aprofunde a explicação quando solicitado.
- Não crie commits, faça push ou publique relatórios sem pedido.

## Mapa do projeto

Confira a árvore real a cada tarefa (`git ls-files`, `ls`); este mapa descreve
papéis por diretório, não lista cada arquivo, e não afirma que etapas planejadas
já estejam implementadas.

| Caminho | Papel |
| --- | --- |
| `README.md` | Documentação do projeto: pipeline e estado das etapas, uso, contratos da Extract v1 e da Transform, resumo da suíte, decisões em aberto e estrutura. Pode estar desatualizado em relação ao código. |
| `PLANNING.md` e `planning/` | Documentos de trabalho do autor, não rastreados pelo git: `PLANNING.md` é a visão geral, `planning/` tem um arquivo por camada, com decisões confirmadas e pendentes, e `planning/next-steps/` traz os próximos passos em ordem. Mantenha-o em dia quando o autor decidir algo; pode divergir do código. |
| `src/inmet_weather_pipeline/download/` | Etapa Download, anterior e independente do Extract: baixa os ZIPs anuais do INMET e extrai os CSVs em `data/raw/inmet/<ano>/` (`InmetDownloader`, em `downloader.py`). O incompleto fica em `data/raw/inmet/.download/`. Comando: `python -m inmet_weather_pipeline.download [ano ...]`. |
| `src/inmet_weather_pipeline/extract/` | Etapa Extract: descoberta dos CSVs do ano (`find_csv_paths`, em `discovery.py`) e leitura e validação estrutural (`InmetExtractor`, em `extractor.py`). A raiz dos CSVs pode ser informada em `source`. |
| `src/inmet_weather_pipeline/transform/` | Etapa Transform: tipos e esquema (`InmetTransformer`, em `transformer.py`) e gravação em Parquet (`ParquetWriter`, em `parquet_writer.py`). |
| `src/inmet_weather_pipeline/transform/quality/` | Qualidade, entre a tipagem e a gravação, só em memória: verificação (`QualityChecker`, em `checker.py`), limites e margens (`rules.py`), detecção da radiação fora de escala (`radiation.py`) e leitura da tabela de temperatura (`temperature_limits.py`). |
| `src/inmet_weather_pipeline/build_temperature_limits.py` | Comando que gera `reference/temperature_limits.csv` a partir de todos os anos processados. Não faz parte do `process`. |
| `src/inmet_weather_pipeline/process.py` | Encadeia Extract, Transform, qualidade e `ParquetWriter` para os anos já baixados, sem rede. É o único módulo que importa mais de uma etapa. Divide cada ano em grupos de 10 arquivos entre processos. Comando: `python -m inmet_weather_pipeline.process [--workers N] [ano ...]`. |
| `src/inmet_weather_pipeline/migrate.py` | Aplica no PostgreSQL as migrações que faltam, cada uma na própria transação, e as registra em `schema_migrations`. Comando: `uv run --env-file .env python -m inmet_weather_pipeline.migrate`. |
| `src/inmet_weather_pipeline/migrations/` | Migrações SQL, aplicadas em ordem de nome. `001_create_core_tables.sql` cria as tabelas `core`. As views de `analytics` ainda não existem. |
| `src/inmet_weather_pipeline/load/` | Etapa Load: carrega no PostgreSQL os Parquets de um ano, com `DELETE` + `COPY` e uma transação por arquivo, em várias conexões, cada uma numa thread (`PostgresLoader`, em `loader.py`). Os upserts de `stations` e `source_files` ficam em `sql/`. Não chama o `migrate` nem é chamada pelo `process`. As regras e o motivo de cada uma estão em `planning/07-load.md`. Comando: `uv run --env-file .env python -m inmet_weather_pipeline.load [--workers N] [ano ...]`. |
| `src/inmet_weather_pipeline/contracts/` | Contratos de dados entre as etapas: colunas (`Col`, `SOURCE_LABELS` e as chaves `STATION_CODE`, `FILE_ID` e `OBSERVED_AT`, em `columns.py`), registros e formato do `file_id` (`InmetFileRecord`, `StationMetadata`, `TransformedFile`, `CheckedFile`, em `records.py`), esquemas gravados e nomes das regras da qualidade (`OUTPUT_SCHEMA`, `QUALITY_RECORD_SCHEMA`, `Rule`, em `schema.py`). Entra aqui o que duas etapas compartilham ou o que é gravado para outra ler. |
| `src/inmet_weather_pipeline/config.py` | Caminhos de dados e de logs (`DataPaths`), relativos à raiz do repositório, quantidade padrão de processos e de conexões (`default_workers`: uma por núcleo lógico, até 8) e conexão com o PostgreSQL (`PostgresConfig`), lida das variáveis de ambiente. |
| `src/inmet_weather_pipeline/exceptions.py` | Exceções de domínio; declarar uma classe não comprova seu uso. |
| `src/inmet_weather_pipeline/dashboard/` | Painel de monitoramento: lê `logs/` e grava `reports/pipeline.html`, sem banco nem rede. `log_reader.py` reconhece as mensagens pelo texto, `page.py` monta os gráficos e as tabelas e `template.html` tem só o visual. Ao mudar uma mensagem de log de uma etapa, confira as constantes de `log_reader.py`. Comando: `python -m inmet_weather_pipeline.dashboard`. |
| `src/inmet_weather_pipeline/logging_config.py` | Configuração de logging (`configure_logging`). |
| `tests/` | Suíte pytest. `conftest.py` tem as fixtures de CSVs sintéticos, diretórios temporários e o relógio falso (`clock`) dos testes de tempo; os testes da Transform montam `InmetFileRecord` em memória com as mesmas fixtures. As subpastas espelham o src: `tests/download/` cobre o download contra um servidor HTTP local, sem internet, `tests/extract/` cobre descoberta, leitura, erros, contratos, monitoramento e perfis históricos do Extract, `tests/transform/` cobre a Transform, a qualidade, a tabela de limites e o `ParquetWriter`, `tests/load/` cobre a Load e seu comando, e `tests/dashboard/` cobre o painel. `tests/test_process.py` cobre o `process.py` e `tests/test_config.py`, o `default_workers`. `tests/test_run_pipeline.py` executa uma cópia do `run_pipeline.sh` com um `python` falso, sem baixar nem gravar nada. `tests/load/conftest.py` sobe um PostgreSQL descartável no Docker, sem usar o `.env` nem o banco do projeto; sem Docker, os testes com banco são pulados. `migrate.py` e `PostgresConfig` ainda não têm testes próprios. Os nomes dos arquivos de teste são únicos entre as subpastas, porque não há `__init__.py` nelas; por isso, não importe nada de `conftest`. |
| `docs/` | Documentação para quem usa o projeto: `overview.md` (visão geral e consultas), `data-dictionary.md` (tabelas, colunas, unidades e regras), `dashboard.md` (como ler o painel, com capturas em `images/`) e `limitations.md` (limites dos dados e do pipeline). `extract-monitoramento.md` é uma nota local antiga, fora do git. |
| `main.py` | Script do autor que baixa os anos que faltam e processa todos. |
| `run_pipeline.sh` | Roda em ordem banco (`docker compose`), `migrate`, `download`, `process` e `load`, cada um como comando separado, e mostra o tempo de cada etapa. Para na primeira falha. Define `PIPELINE_RUN_ID`, que os comandos gravam no log para o painel juntar as etapas. No fim, mesmo com falha, gera o painel (`dashboard`). Com `PIPELINE_IN_CONTAINER=1`, definida na imagem, pula o passo do banco e usa o Python da imagem. Usa o `.env` e grava no banco do projeto: não execute sem pedido. Uso: `./run_pipeline.sh [ano ...]`. |
| `reference/` | Tabelas versionadas usadas pelo pipeline: `temperature_limits.csv`, exigida pelo `process`. Não regenere sem pedido. |
| `data/raw/` | Dados brutos imutáveis. Não use arquivos reais como requisito de testes unitários. |
| `data/processed/` | Destino dos dados processados; não regenere durante auditoria. |
| `Dockerfile`, `.dockerignore`, `docker/entrypoint.sh` | Imagem do pipeline completo. O `entrypoint.sh` ajusta o dono das pastas montadas e chama o `run_pipeline.sh` com o usuário dono de `data/`. O `.dockerignore` libera só o que entra na imagem: um arquivo novo que ela precise tem de ser incluído nele. Uso: `docker compose run --rm pipeline [ano ...]`, que grava no banco do projeto: não execute sem pedido. |
| `compose.yaml`, `.env.example` | PostgreSQL local em Docker, serviço `pipeline` (com `profile`, para `docker compose up` subir só o banco) e modelo das variáveis do banco. O `.env` tem a senha do autor e não vai para o git. |
| `pyproject.toml`, `uv.lock` | Versão de Python, dependências e configuração de pytest. |

Convenção de idioma: identificadores e nomes de arquivos em inglês; mensagens,
docstrings e textos em português. Os membros de `Col` são os nomes canônicos
das colunas, em inglês e snake_case (o valor é igual ao nome). Os rótulos
originais do INMET, com acentos e unidades e variando entre os perfis, ficam
em `SOURCE_LABELS` e só são usados na padronização da Transform.

Contratos e resumo da suíte ficam no `README.md`. A visão geral, o dicionário
de dados e as limitações ficam em `docs/`, e o plano detalhado de cada camada,
em `planning/`. Não há `tests/README.md`. Ao revisar, trate todos como mais
fontes a comparar com testes e código, e registre divergências em vez de
corrigi-las sem pedido.

O download, a Transform de tipos e esquema, a qualidade, a gravação em
Parquet e a Load já existem e seguem o mesmo fluxo de revisão. As tabelas
`core` e o executor de migrações também. As views de `analytics`,
o agendamento e a CI estão fora do escopo desta versão, não são bug. Não crie uma camada nova durante a revisão de outra.

## Etapa 1 — revisão da camada

1. Leia as instruções aplicáveis, confira `git status --short`, o diff local e os
   arquivos da camada. Preserve todas as alterações preexistentes, inclusive
   arquivos não rastreados. Não use reset, checkout ou limpeza para preparar a revisão.
2. Delimite a camada solicitada e inspecione seus consumidores e dependências
   relevantes. Evite ampliar a tarefa para uma reescrita do projeto.
3. Reconstrua o contrato: entradas válidas/inválidas, saída, tipos, esquema,
   exceções, momento da falha, efeitos colaterais e comportamento em lote.
4. Compare pedido/decisões explícitas do autor, documentação, testes e código.
   O comportamento atual não é automaticamente o comportamento correto; testes
   e documentação também podem estar desatualizados. Não escolha silenciosamente
   uma fonte quando houver conflito. Registre a decisão pendente e continue a
   análise dos pontos independentes dela.
5. Revise o fluxo normal, limites e erros. Busque perda silenciosa de dados,
   resultados incorretos, exceções ocultadas, uso excessivo de memória, falta de
   isolamento e problemas de responsabilidade entre camadas. Diferencie bug
   demonstrado, risco ainda não reproduzido e sugestão opcional de melhoria.
6. Execute os testes existentes pertinentes conforme a seção de execução.
   Reproduções adicionais devem usar dados sintéticos e local temporário, sem
   criar testes permanentes ou editar o repositório durante a auditoria.
7. Entregue achados priorizados, propostas de ajuste e uma matriz de cenários.
   Pare antes de implementar ajustes ou escrever testes sem autorização.

### Pontos de atenção na extração INMET

Use como checklist de investigação, não como decisões já aprovadas:

- Pasta ausente, caminho que é arquivo, pasta vazia e lote com todos os arquivos
  rejeitados são situações distintas. Verifique o resultado esperado de cada uma.
- Em geradores, separe erro no construtor, na chamada do método e no consumo com
  `next`/iteração. Diferencie descoberta de caminhos de leitura do conteúdo.
- Examine nomes de estações com espaços, acentos e `_`, nomes malformados,
  código da estação, datas inválidas/invertidas e divergência de ano.
- Para duplicatas de estação/ano, não invente qual arquivo deve prevalecer.
- Distinga leitura direta e lote: quais erros propagam, quais permitem continuar,
  e qual diagnóstico identifica o arquivo e o motivo da rejeição.
- Verifique metadados, cabeçalho, largura das linhas, delimitador, codificação,
  separador decimal, zeros, campos vazios e sentinelas textuais. Diferencie
  a validação estrutural da interpretação dos valores na transformação.
- Examine a exceção efetivamente lançada e sua causa; não suponha que exceções
  de domínio declaradas já sejam utilizadas pelos leitores.
- O resumo INFO da execução só sai ao fim de uma iteração completa; confira
  contagens de aceitos, rejeitados (por tipo), duplicatas e linhas, e o
  `tempo`, que não deve incluir a espera por quem consome o iterador.

### Pontos de atenção na Transform INMET

- Separe cabeçalho fora da spec (arquivo pulado com `InvalidInmetSchemaError`)
  de valor que não converte (nulo com `warning`, arquivo mantido). Confira
  que erros do Polars não escapam e derrubam o lote.
- Confira os dois perfis históricos: rótulos de data, hora e radiação, e os
  formatos de `observed_at` e da data de fundação.
- Diferencie dado ausente (`-9999`, vazio), que vira nulo sem log, de falha
  de conversão, que vira nulo com log. `0` é medição válida.
- Confira o esquema de saída contra `OUTPUT_SCHEMA`: nomes, tipos, ordem de
  `station_code` e `observed_at`, e número de linhas igual ao da entrada.
- O resumo INFO da Transform (`arquivos` e `tempo`) só sai ao fim de uma
  iteração completa; o tempo inclui arquivos pulados e exclui a espera pelas
  outras etapas.
- Metadados são lidos pela posição e não são deduplicados; não invente regra
  de prevalência entre anos da mesma estação.

### Pontos de atenção na qualidade INMET

- Valor impossível vira nulo e vai para a quarentena; valor suspeito fica nas
  observações e só é registrado. Nenhuma linha é removida.
- Confira que todo valor anulado tem registro com o original e a regra, e que um
  valor impossível não aparece também como suspeito.
- Valor que já chega nulo não é registrado, e `0` é medição válida.
- Os limites e o motivo de cada um estão em `planning/04-transform-quality.md`.
  Não mude um limite sem decisão do autor.
- `QualityChecker` vê um arquivo por vez; regras que olham horas vizinhas não
  enxergam a virada do ano.
- A radiação fora de escala é anulada por período, com a noite junto, e exige a
  latitude e a longitude da estação; sem elas, a regra não roda.

## Classificação das falhas

Classifique a causa separadamente da gravidade. Não chame toda falha de pytest
de bug em produção e não altere um teste apenas para deixá-lo verde.

| Causa | Critério e encaminhamento |
| --- | --- |
| Bug de implementação | Código viola contrato confirmado; mostre evidência e proponha ajuste, sem corrigir automaticamente. |
| Regressão | Comportamento antes atendido deixou de funcionar; demonstre com comparação equivalente e confira se houve mudança intencional de contrato. |
| Teste/fixture incorreto ou desatualizado | Expectativa ou preparação contradiz contrato confirmado; explique por quê e proponha correção para a etapa autorizada. |
| Contrato indefinido ou divergente | Existem expectativas incompatíveis ou decisão ausente; apresente alternativas e peça apenas a decisão necessária. |
| Ambiente/dependência | Falha de importação, versão, permissão ou serviço impede a verificação; registre a limitação sem atribuí-la automaticamente à lógica. |
| Lacuna de cobertura | Cenário relevante não é exercitado; proponha um caso com resultado esperado e vínculo com o contrato. |

Uma falha pode ter mais de uma causa; indique a principal e eventuais fatores
associados. Agrupe falhas por causa raiz sem esconder os cenários afetados.
Priorize por impacto: P1 = alto (ex.: perda silenciosa de dados ou camada
inutilizável); P2 = moderado (caso suportado produz resultado incorreto);
P3 = baixo. Reserve P0 para situações críticas que exijam ação imediata.
Sugestões de estilo não são bugs e não devem ofuscar os achados funcionais.

## Etapa 2 — testes unitários autorizados

1. Use a revisão e as decisões do autor para definir a matriz:
   `achado → contrato → entrada → resultado/exceção → teste`.
   Não transforme contrato pendente em uma expectativa arbitrária.
2. Altere somente os testes e fixtures necessários ao escopo aprovado. Mudanças
   em produção, dependências, lockfile, documentação ou configuração exigem
   escopo explícito; reporte a necessidade antes de fazê-las.
3. Teste comportamento observável, não detalhes internos ou a implementação
   copiada. Inclua caso válido, limites e falhas relevantes, sem duplicar testes
   ou perseguir uma porcentagem de cobertura sem valor prático.
4. Reutilize fixtures adequadas; use `tmp_path`, dados sintéticos pequenos e
   `monkeypatch`/mocks nas fronteiras externas. Não simule a própria lógica
   que se pretende validar. Preserve o parser real quando seu comportamento
   fizer parte do caso. Testes unitários não devem depender de rede ou dados reais.
5. Verifique conteúdo, esquema e valores quando relevantes; para exceções,
   confira tipo e momento da ocorrência. Para logs, use `caplog` e confira
   informações úteis sem acoplar desnecessariamente a pontuação da mensagem.
6. Para leitura sob demanda, consuma o gerador no ponto correto e verifique
   ausência de leitura antecipada. Para lotes, confira também o arquivo válido
   após o inválido quando a continuidade fizer parte do contrato confirmado.
7. Não reduza asserções, remova cenários, capture `Exception` genericamente nem
   adicione `skip`/`xfail` só para esconder falhas. Uma exceção precisa de motivo
   explícito e autorizado; relate separadamente testes ignorados e esperados falhar.
8. Execute os testes afetados e depois a suíte completa. Se um novo teste expuser
   um bug de produção, explique a falha remanescente e entregue o teste coerente
   com o contrato, sem modificar produção para fazê-lo passar.

## Execução e verificação

Execute na raiz. Consulte `pyproject.toml` e `uv.lock` antes de preparar ambiente;
na configuração verificada, Python é `>=3.14,<3.15` e pytest pertence ao grupo `dev`.
Prefira o ambiente existente e não atualize dependências para contornar falhas.

```bash
# Ambiente existente no Linux/WSL; evita bytecode e cache do pytest na auditoria.
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/download
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/extract
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/transform
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/load  # com banco: exige Docker
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/dashboard
.venv/bin/python -B -m pytest -q -p no:cacheprovider tests/test_process.py
.venv/bin/python -B -m pytest -q -p no:cacheprovider

# Alternativa com o ambiente já sincronizado pelo uv.
uv run --no-sync python -B -m pytest -q -p no:cacheprovider
```

Adapte a seleção de arquivos à camada; no Windows use o Python equivalente da
`.venv`. Se o ambiente precisar ser preparado, reporte a necessidade e use
`uv sync --locked` quando a preparação estiver autorizada e as permissões
permitirem. Não modifique `pyproject.toml` ou `uv.lock` como parte de uma auditoria.

- Informe comando, escopo, versão relevante, resultado e limites. Diferencie
  falha de coleta/importação, teste falhando e teste que não foi executado.
- Nunca reutilize números de uma revisão anterior como resultados atuais.
- Só afirme regressão comprovada por execução quando comparar a mesma suíte
  e ambiente contra as duas versões. Identifique os commits/estado local e
  diferenças de preparação; não substitua o código da árvore de trabalho.
- Se não puder executar, diga por quê e limite a conclusão à inspeção realizada.
- Confira o diff/status ao terminar: durante auditoria, nenhum arquivo de projeto
  deve ter sido alterado; durante testes, só os arquivos autorizados. Não reverta
  alterações do autor ou mudanças concorrentes para restaurar uma aparência limpa.

## Modelo de relatório

Entregue no chat; só salve um relatório no repositório se solicitado. Use IDs
estáveis para permitir pedidos como “explique R2” ou “crie os testes de R1 e R3”.

```text
Escopo: camada, arquivos e revisão/estado local analisado.
Contrato: decisões confirmadas e pontos pendentes.

Achados (por prioridade):
R1 | P2 | causa | arquivo:linha
Evidência: entrada/situação, esperado e observado; executado ou só inspecionado.
Impacto: consequência concreta.
Próximo passo: pista ou ajuste proposto, sem implementar a solução.

Cenários propostos: ID | entrada | resultado esperado | contrato confirmado/pendente.
Execução: comando; passaram/falharam/erros/ignorados; limitações relevantes.
Alterações: nenhuma, ou lista dos arquivos autorizados alterados.
Pendências: decisões e autorização ainda necessárias para o próximo passo.
```

Se não houver achados, diga “nenhum problema identificado no escopo verificado”,
sem prometer ausência de bugs. Não inclua seções vazias nem repita uma longa
explicação para várias falhas da mesma causa.
