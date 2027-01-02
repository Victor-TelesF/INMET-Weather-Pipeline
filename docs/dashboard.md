# Painel de monitoramento

[← README](../README.md) · [Visão geral](overview.md) · [Dicionário de dados](data-dictionary.md) · [Limitações](limitations.md)

O painel mostra como foi a execução do pipeline: quanto demorou, quanto processou e o que a
qualidade encontrou. Ele é uma página HTML gerada dos logs:

```bash
uv run --locked python -m inmet_weather_pipeline.dashboard
```

O resultado fica em `reports/pipeline.html`. O pipeline completo, em contêiner ou com o `run_pipeline.sh`, também
gera a página no fim.

As imagens abaixo são da execução de 01/01/2027, com os 27 anos, em um Ryzen 7 5700X com WSL 2.

## Processamento

![Resumo do processamento e colunas com o tempo de cada etapa por ano](images/dashboard-processing.png)

- **Onde o tempo é gasto:** converter os tipos e verificar a qualidade tomam cerca de 85% do tempo.
- **O tempo acompanha o volume:** a rede de estações cresceu entre 2006 e 2008, e as colunas também.
- **Avisos:** os 52 são altitudes que o INMET publicou como `F` ou `NULL`. Os arquivos foram
  processados, só com a altitude nula.

## Qualidade

![Valores anulados e valores suspeitos por ano](images/dashboard-quality.png)

- **Anulados:** concentrados de 2003 a 2011, quando a radiação de 28 estações tem períodos fora de
  escala.
- **Suspeitos:** os picos de 2005 e 2007 são quase todos de temperatura muito além do típico da estação.

O significado de cada regra está no [dicionário de dados](data-dictionary.md#regras).

## Carga no PostgreSQL

![Resumo da carga e tempo de carga por ano](images/dashboard-load.png)

Um ano recente, com cerca de 5 milhões de linhas, leva perto de um minuto e meio.

## Últimas execuções

![Tabela das últimas execuções, com situação, duração, avisos e erro](images/dashboard-runs.png)

Reúne todos os comandos, inclusive os que falharam, com a mensagem do erro. A de 28/12, com
2min 18s, é de um teste com processamento em paralelo, que não faz parte desta versão.

| Situação | Significado |
| --- | --- |
| Em andamento | Começou, e o log recebeu alguma linha nos últimos 10 minutos |
| Concluída | Terminou sem erro |
| Falhou | Um erro interrompeu o comando |
| Interrompida | Ctrl+C |
| Sem desfecho | O log não tem o fim; o processo provavelmente foi morto |

Na página, passar o mouse sobre um ano mostra os valores dele, e "Ver os números de cada ano" abre a
tabela completa, com a contagem por regra.
