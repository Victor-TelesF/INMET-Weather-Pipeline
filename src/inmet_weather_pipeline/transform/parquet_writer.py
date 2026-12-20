"""Gravação das observações tipadas e dos metadados da estação em Parquet.

Fim da etapa Transform e fronteira com o Load: o ``ParquetWriter`` recebe os
``TransformedFile`` em memória e grava em ``data/processed/``, de onde o Load
lê. A etapa de qualidade ainda não existe; quando existir, ela fica entre o
``InmetTransformer`` e este writer, e a quarentena das linhas rejeitadas
entra aqui.

ESBOÇO: assinaturas e contratos, sem implementação. Os pontos marcados como
PENDENTE dependem das decisões listadas no PLANNING.md (seção 2.1).
"""

import logging
from collections.abc import Iterator
from pathlib import Path

import polars as pl

from inmet_weather_pipeline.config import DataPaths
from inmet_weather_pipeline.contracts.records import StationMetadata, TransformedFile


logger = logging.getLogger(__name__)


class ParquetWriter:
    """Grava em Parquet os arquivos entregues pela Transform.

    Consome os ``TransformedFile`` sob demanda, um por vez, e grava as
    observações de cada um num Parquet próprio. Os metadados da estação de
    todos os arquivos são acumulados e gravados juntos ao fim do lote, numa
    tabela separada com uma linha por arquivo, sem deduplicação.
    """

    def __init__(
        self,
        files: Iterator[TransformedFile],
        destination: Path = DataPaths.processed,
    ) -> None:
        """Guarda o iterador e o destino, sem consumir nem criar pastas.

        Args:
            files: Arquivos entregues por
                ``InmetTransformer.iter_transformed_files``.
            destination: Raiz das saídas, ``data/processed`` por padrão.
        """
        raise NotImplementedError

    def write_all(self) -> list[Path]:
        """Consome o lote inteiro e grava observações e metadados.

        Fluxo previsto, por arquivo: calcular o destino, acrescentar a
        linhagem, gravar de forma atômica e guardar os metadados. Ao fim do
        lote: gravar a tabela de metadados e registrar no log um resumo INFO
        (arquivos gravados, linhas, falhas).

        PENDENTE: o que fazer se a gravação de um arquivo falhar. Seguir com o
        lote (como a Transform faz com cabeçalho fora da spec) ou interromper.

        Returns:
            Caminhos dos Parquets de observações gravados, na ordem recebida.
        """
        raise NotImplementedError

    def _target_path(self, file: TransformedFile) -> Path:
        """Calcula o caminho do Parquet de observações de um arquivo.

        PENDENTE (decisão 1): nome e organização das pastas, por exemplo
        ``<destination>/inmet/year=2024/A001_2024.parquet``. O ``file_id`` já
        contém o ano. Pela decisão E5, dois CSVs aceitos da mesma estação e
        ano compartilham o ``file_id``; um nome baseado só nele faria o
        segundo sobrescrever o primeiro sem aviso.

        Args:
            file: Arquivo transformado.

        Returns:
            Caminho de destino; a pasta pode ainda não existir.
        """
        raise NotImplementedError

    def _with_lineage(self, file: TransformedFile) -> pl.DataFrame:
        """Acrescenta a linhagem às observações de um arquivo.

        PENDENTE (decisão 3): ``file_id`` e caminho do CSV de origem como
        colunas do Parquet ou como metadados do arquivo Parquet. O Load
        precisa deles para a regra de conflito. Se virarem colunas, o esquema
        gravado deixa de ser exatamente ``OUTPUT_SCHEMA``.

        Args:
            file: Arquivo transformado.

        Returns:
            Observações prontas para gravar, com o mesmo número de linhas de
            ``file.data``.
        """
        raise NotImplementedError

    def _write_atomic(self, df: pl.DataFrame, target: Path) -> None:
        """Grava um DataFrame em Parquet sem deixar arquivo incompleto.

        PENDENTE (decisão 2): gravar num arquivo temporário na mesma pasta e
        renomear para ``target`` só no fim, para o Load nunca ler um Parquet
        pela metade. Cria a pasta de destino se preciso.

        Args:
            df: Dados a gravar.
            target: Caminho final do Parquet.
        """
        raise NotImplementedError

    def _station_metadata_frame(
        self, entries: list[tuple[str, Path, StationMetadata]]
    ) -> pl.DataFrame:
        """Junta os ``StationMetadata`` do lote numa tabela.

        Uma linha por arquivo (código + ano), sem deduplicar: coordenadas,
        altitude e nome podem mudar entre os anos da mesma estação. Recebe só
        ``file_id``, caminho e metadados, e não o ``TransformedFile`` inteiro,
        para o lote não manter os DataFrames de observações na memória.

        PENDENTE (decisão 5): esquema da tabela (tipos, colunas de linhagem)
        e nome do arquivo.

        Args:
            entries: ``(file_id, path, metadata)`` de cada arquivo do lote, na
                ordem recebida.

        Returns:
            Tabela de metadados, uma linha por elemento de ``entries``.
        """
        raise NotImplementedError
