"""Locais de dados do projeto e descoberta dos CSVs do INMET por ano."""

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class DataPaths:
    """Locais de dados do projeto e descoberta dos CSVs do INMET.

    Os caminhos padrão são relativos ao diretório de trabalho, portanto a
    execução deve partir da raiz do repositório.

    Attributes:
        inmet: Raiz dos CSVs brutos, organizados em subpastas por ano.
        processed: Destino previsto para as saídas intermediárias.
    """

    inmet: Path = Path("data/raw/inmet")
    processed: Path = Path("data/processed")

    def csv_paths(self, year: int) -> list[Path]:
        """Lista os CSVs diretamente contidos na pasta de um ano.

        A busca não é recursiva e aceita qualquer variação de caixa na
        extensão ``.csv``. O conteúdo e o nome dos arquivos não são validados.

        Args:
            year: Ano da subpasta em ``inmet``.

        Returns:
            Caminhos dos arquivos, ordenados. A lista é vazia se a pasta
            existir sem CSVs.

        Raises:
            FileNotFoundError: Se a pasta do ano não existir.
            NotADirectoryError: Se o caminho do ano existir, mas não for uma
                pasta.
        """
        folder = self.inmet / str(year)

        if not folder.exists():
            raise FileNotFoundError(f"Caminho inválido ou inexistente: {folder}")
    
        elif not folder.is_dir():
            raise NotADirectoryError(
                f"Diretório inválido ou inexistente: {folder}"
                )
  
        return sorted(
            path
            for path in folder.iterdir()
            if path.is_file()
            and path.suffix.lower() == ".csv"
        )