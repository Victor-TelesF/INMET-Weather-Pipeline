"""Aplicação das migrações SQL no PostgreSQL.

Execução direta, com as variáveis do ``.env``:
``uv run --env-file .env python -m inmet_weather_pipeline.migrate``.
"""

import logging
from dataclasses import asdict
from pathlib import Path

import psycopg

from inmet_weather_pipeline.config import PostgresConfig
from inmet_weather_pipeline.logging_config import configure_logging
from inmet_weather_pipeline.monitoring import log_execution


logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).parent/"migrations"

def migrate(conn: psycopg.Connection) -> None:
    """Aplica, em ordem de nome, as migrações que ainda não estão no banco.

    Cada arquivo roda na própria transação e fica registrado em
    ``schema_migrations``. Uma falha desfaz só o arquivo atual e interrompe a
    execução. Sem nenhum arquivo ``.sql``, só registra um aviso.

    Args:
        conn: Conexão aberta com ``autocommit=True``.

    Raises:
        psycopg.Error: Se o banco recusar uma migração.
    """
    conn.execute("""
        CREATE TABLE IF NOT EXISTS schema_migrations (
        version TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )
            """)
    aplicadas = {
        versao for (versao, ) in conn.execute(
            "SELECT version from schema_migrations"
            )
    }

    arquivos = sorted(MIGRATIONS_DIR.glob("*.sql"))
    if not arquivos:
        logger.warning("Nenhuma migração encontrada | pasta=%s", MIGRATIONS_DIR)

    novas = 0
    for arquivo in arquivos:
        if arquivo.stem in aplicadas:
            continue

        with conn.transaction():
            conn.execute(arquivo.read_bytes())
            conn.execute(
                "INSERT INTO schema_migrations (version) VALUES (%s)",
                (arquivo.stem,),
            )
        novas += 1
        logger.info("Migração aplicada | versao=%s", arquivo.stem)

    logger.info(
        "Migrações concluídas | encontradas=%d | novas=%d", len(arquivos), novas
    )


if __name__ == "__main__":
    configure_logging(name="migrate")
    with log_execution("migrate"):
        with psycopg.connect(**asdict(PostgresConfig()), autocommit=True) as conn:
            migrate(conn)
