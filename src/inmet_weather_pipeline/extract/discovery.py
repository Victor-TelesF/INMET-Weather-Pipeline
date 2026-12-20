"""Descoberta dos CSVs do INMET de um ano, sem abrir os arquivos."""

from pathlib import Path


def find_csv_paths(inmet_root: Path, year: int) -> list[Path]:
    """Lista os CSVs diretamente contidos na pasta de um ano.

    A busca não é recursiva e aceita qualquer variação de caixa na
    extensão ``.csv``. O conteúdo e o nome dos arquivos não são validados.

    Args:
        inmet_root: Raiz dos CSVs brutos, com uma subpasta por ano.
        year: Ano da subpasta em ``inmet_root``.

    Returns:
        Caminhos dos arquivos, ordenados. A lista é vazia se a pasta
        existir sem CSVs.

    Raises:
        FileNotFoundError: Se a pasta do ano não existir.
        NotADirectoryError: Se o caminho do ano existir, mas não for uma
            pasta.
    """
    folder = inmet_root / str(year)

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