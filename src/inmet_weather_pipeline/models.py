from dataclasses import dataclass
from pathlib import Path
from polars import DataFrame

@dataclass(slots=True)
class InmetFileRecord:
    """Conteúdo bruto de um CSV anual do INMET aceito pela extração.

    Todos os valores permanecem como texto, na ordem e com as repetições do
    arquivo original. A interpretação de tipos, unidades e valores ausentes é
    responsabilidade da etapa de transformação.

    Attributes:
        file_id: Código da estação e ano final extraídos do nome do arquivo,
            como ``"A620_2024"``. Dois arquivos da mesma estação e ano
            compartilham o mesmo valor; use ``path`` para distingui-los.
        path: Caminho do CSV de origem.
        metadata: Os oito registros de metadados (linhas 1 a 8), na ordem do
            arquivo.
        header: Os 20 campos do cabeçalho das observações (linha 9). O último
            pode ser um rótulo vazio.
        rows: Observações na ordem do arquivo, cada uma com um campo por
            elemento do cabeçalho.
    """

    file_id: str
    path: Path
    metadata: list[list[str]]
    header: list[str]
    rows: list[list[str]]
    

@dataclass(slots=True)
class TransformedFile:
    file_id: str
    path: Path
    metadata: list[list[str]]
    data: DataFrame