# Limitações

[← README](../README.md) · [Visão geral](overview.md) · [Dicionário de dados](data-dictionary.md)

O que saber antes de usar os dados ou o pipeline. As contagens são de dezembro de 2026.

## Ao analisar os dados

| Situação | Efeito | O que fazer |
| --- | --- | --- |
| **Horas ausentes.** O pipeline não mede a completude das séries | Uma média ou soma pode cobrir só parte do mês | Conte as horas válidas em cada agregação |
| **2026 vai só até 30/11** | O ano não é comparável com os outros | Exclua dezembro ou o ano das comparações |
| **Horários em UTC** | O dia em UTC não é o dia local, e a chuva diária muda | Converta com `AT TIME ZONE` antes de agrupar por dia |
| **Coordenadas mudam entre os anos.** Em 152 estações, mais de 1 km; em 68, mais de 5 km | Pode ser mudança real ou erro de cadastro | Use as coordenadas de `source_files`, e não as de `stations` |
| **C891 fica na Antártida**, mas está cadastrada como SP, região SE | Leva até −51 °C às médias de São Paulo | Exclua a estação das análises por UF ou região |
| **Pressão ao nível da estação** | Estações em altitudes diferentes não são comparáveis | Reduza ao nível do mar antes de comparar |
| **Altitude nula em 52 arquivos** | O INMET publicou `F` ou `NULL` | Use a de outro ano da estação, se servir |

## Problemas conhecidos que continuam nos dados

O pipeline trata os erros que dá para provar. Estes ficaram em `observations`:

- **Radiação alta à noite:** cerca de 210 mil valores acima de 50 kJ/m², em 391 estações. Não
  são registrados em `suspects`.
- **Sensor de radiação zerado:** 83 arquivos têm 30 dias ou mais com radiação quase zero de dia.
- **Picos isolados de radiação de dia:** 724 valores acima de 6.000 kJ/m² entre 2002 e 2011, em
  33 estações.
- **Saltos de pressão:** 105.593 variações acima de 5 hPa em uma hora, 53% delas em três estações
  (A933, A216 e A635). Parecem defeito do sensor.
- **Erro pequeno e constante:** um sensor que marca 4 °C a mais o ano todo não é detectado.

## Limites das regras de qualidade

- **Cada arquivo é avaliado sozinho.** As regras que olham as horas vizinhas não enxergam a virada
  do ano.
- **Temperatura:** a regra exige 3 anos de histórico. 113 das 704 estações não têm limite e não
  são avaliadas.
- **Radiação fora de escala:**
  - Anula o período inteiro, inclusive noites e dias nublados, então alguns valores corretos também
    saem. Os originais ficam em `quarantine`.
  - A causa do erro, de cerca de 12 vezes, não foi confirmada pelo INMET. Por isso os valores não
    foram corrigidos, só anulados.
  - Escapam alguns dias isolados e na virada do ano. Na A308, 4 dias de janeiro de 2022 parecem ter
    sido anulados por engano.
  - Sem latitude ou longitude da estação, a regra não roda.
- **Teto de 75 m/s para o vento:** vem da faixa de um sensor da linha que o INMET descreve. Estações
  mais novas podem usar outro.
- **Suspeito não quer dizer errado.** A regra de temperatura também pode marcar frentes frias reais.

## Limites do pipeline

- **Renovar um ano é manual.** O download pula anos que já têm CSV. Para atualizar o ano corrente,
  apague `data/raw/inmet/<ano>/` e `data/processed/observations/<ano>/` antes de rodar.
- **Não há processamento incremental.** Sem informar anos, tudo é processado e carregado de novo.
- **Um arquivo por estação e ano.** Dois Parquets com o mesmo `file_id` fazem a carga recusar o ano.
- **A carga não remove arquivos que sumiram.** Se um CSV deixa de existir na origem, as linhas dele
  continuam no banco.
- **O painel depende dos logs.** Ele mostra o momento em que foi gerado, e o histórico vai só até onde os
  logs guardam: 20 MB por comando. Se o texto de uma mensagem mudar, o número dela pode sumir do painel.
- **Execução local.** O banco roda no Docker da própria máquina, sem backup automático.
- **Espaço em disco:** cerca de 7,5 GB de CSVs, 1,9 GB de Parquet e 13,3 GB no banco.

## Fora do escopo desta versão

Ficaram como evolução possível, e não como parte do que está pronto:

- views de análise, como resumo diário e medições já juntadas com a estação;
- coleta e execução agendadas;
- imagem publicada em um registro: hoje cada máquina constrói a sua;
- integração contínua (CI);
- métricas de execução gravadas no banco, painel ao vivo e alertas;
- testes próprios de `migrate.py` e `PostgresConfig`.

Modelos, painéis e análises ficam em outros projetos, que consomem estes dados.
