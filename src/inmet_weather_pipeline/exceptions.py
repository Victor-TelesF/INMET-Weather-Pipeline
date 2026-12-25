"""Exceções de domínio do pipeline do INMET, usadas pela extração e pela transformação."""


class InmetError(Exception):
    """Base das exceções de domínio do pipeline do INMET."""


class InvalidInmetFilenameError(InmetError):
    """O nome do arquivo não segue o padrão oficial do INMET."""


class InvalidInmetSchemaError(InmetError):
    """Cabeçalho das observações fora da spec da Transform.

    Lançada pela Transform quando falta ou sobra coluna em relação a ``Col``,
    quando o último rótulo não é vazio, quando há rótulos repetidos ou quando
    dois rótulos apontam para a mesma coluna. O arquivo é pulado com aviso e o
    lote segue.
    """


class InmetYearMismatchError(InmetError):
    """O ano final do nome do arquivo difere do ano solicitado."""


class InmetStationCodeMismatchError(InmetError):
    """O código da estação no nome do arquivo difere do ``CODIGO (WMO)``.

    Lançada pela extração ao comparar o nome do arquivo com a quarta linha de
    metadados. O arquivo é rejeitado com aviso e o lote segue.
    """


class DuplicateInmetStationYearError(InmetError):
    """Mais de um arquivo para a mesma estação e ano.

    Declarada, mas não lançada: a duplicata não é erro. A extração mantém os
    dois registros com o mesmo ``file_id``, registra um aviso e conta a
    duplicata no resumo da execução.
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


class InmetDownloadError(InmetError):
    """Falha de rede ou ZIP inválido ao baixar um ano do INMET.

    O ano é pulado com aviso, depois de novas tentativas, e o lote segue.
    """


class InmetYearNotPublishedError(InmetDownloadError):
    """O portal do INMET não tem ZIP para o ano solicitado (HTTP 404)."""
