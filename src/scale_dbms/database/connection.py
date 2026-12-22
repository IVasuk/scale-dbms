from playhouse.pool import PooledDatabase
from playhouse.postgres_ext import PostgresqlExtDatabase

from scale_dbms.database.config import DatabaseConnectionConfig
from scale_dbms.database.proxy import database_proxy


class PooledPostgresqlExtDatabase(PooledDatabase, PostgresqlExtDatabase):
    pass


def init_database(config: DatabaseConnectionConfig):
    """Ініціалізує глобальний Peewee proxy переданими параметрами підключення.

    Завантаження INI-файлів і отримання секретів виконує застосунок-клієнт.
    """
    if not isinstance(config, DatabaseConnectionConfig):
        raise TypeError("config має бути екземпляром DatabaseConnectionConfig")

    connection_options = {}
    if config.connect_timeout is not None:
        connection_options["connect_timeout"] = config.connect_timeout

    db = PooledPostgresqlExtDatabase(
        config.database,
        user=config.user,
        password=config.password,
        host=config.host,
        port=config.port,
        autoconnect=False,
        max_connections=36,
        stale_timeout=300,
        **connection_options,
    )
    database_proxy.initialize(db)
    return db
