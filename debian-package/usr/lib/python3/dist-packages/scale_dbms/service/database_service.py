from scale_dbms.models.references.sc_calculations import ScCalculations
from scale_dbms.models.references.sc_photos import ScPhotos
from scale_dbms.database.connection import init_database
from scale_dbms.database.config import DatabaseConnectionConfig
from scale_dbms.schema.schema_info import SchemaInfo

class DatabaseService:
    def __init__(self, connection_config: DatabaseConnectionConfig):
        self.database = init_database(connection_config)

    def connect(self):
        return self.database.connect()

    def close(self):
        return self.database.close()

    def alive(self):
        return not self.database.is_closed()

    def close_alive(self):
        if self.alive():
            return self.database.close()
        else:
            return True

    def execute_sql(self, sql_str):
        return self.database.execute_sql(sql_str)

    def init_tables(self):
        scaledb_type = SchemaInfo(self).get_scaledb_type()

        ScCalculations._meta.set_table_name(f"sc_calculations_{scaledb_type}")

        ScPhotos._meta.set_table_name(f"sc_photos_{scaledb_type}")

