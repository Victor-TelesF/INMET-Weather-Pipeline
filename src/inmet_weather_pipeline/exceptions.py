class InmetError(Exception):
    """Base das exceções de domínio da extração do INMET."""


class InvalidInmetFilenameError(InmetError):
    """O nome do arquivo não segue o padrão oficial do INMET."""


class InvalidInmetSchemaError(InmetError):
    """Esquema do CSV inválido.

    Declarada, mas ainda não lançada pela extração atual.
    """


class InmetYearMismatchError(InmetError):
    """O ano final do nome do arquivo difere do ano solicitado."""


class DuplicateInmetStationYearError(InmetError):
    """Mais de um arquivo para a mesma estação e ano.

    Declarada, mas ainda não lançada: a extração atual mantém os dois
    registros com o mesmo ``file_id``.
    """


class EmptyInmetFileError(InmetError):
    """CSV sem metadados completos, sem cabeçalho ou sem observações."""


class InvalidInmetCsvStructureError(InmetError):
    """Sintaxe CSV inválida ou cabeçalho e observações com estrutura incorreta."""


class InvalidInmetDateError(InmetError):
    """Data inexistente no nome do arquivo."""


class InvalidInmetDateRangeError(InmetError):
    """A data inicial do nome do arquivo é posterior à final."""


class NoInmetFilesFoundError(InmetError):
    """A pasta do ano existe, mas não contém nenhum CSV."""
