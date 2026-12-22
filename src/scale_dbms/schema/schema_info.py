class SchemaInfo:
    def __init__(self, database):
        self.database = database

    def get_scaledb_id(self):
        scaledb_id = ''
        try:
            # Используем unnest, чтобы гарантированно получить чистую строку значения
            res = self.database.execute_sql(
                "SELECT unnest(enum_range(null::sc_scaledb_id));"
            ).fetchone()
            if res and res[0]:
                scaledb_id = str(res[0])
        except Exception as ex:
            print(ex)
        else:
            scaledb_id = scaledb_id.replace('"', '')
            if len(scaledb_id) > 0:
                scaledb_id = scaledb_id.replace('-', '_')
        return scaledb_id

    def get_scaledb_type(self):
        scaledb_type = ''
        try:
            # Используем unnest, чтобы гарантированно получить чистую строку значения
            res = self.database.execute_sql(
                "SELECT unnest(enum_range(null::sc_scaledb_type));"
            ).fetchone()
            if res and res[0]:
                scaledb_type = str(res[0])
        except Exception as ex:
            print(ex)
        else:
            scaledb_type = scaledb_type.replace('"', '')
        return scaledb_type

    def current_timestamp(self):
        time_stamp = None

        try:
            time_stamp = self.database.execute_sql(
                "SELECT current_timestamp;"
            ).fetchone()[0]
        except Exception as ex:
            print(ex)

        return time_stamp

    def get_sc_models(self):
        scale_models = ()

        try:
            res = self.database.execute_sql(
                "SELECT unnest(enum_range(null::sc_models));"
            ).fetchall()

            scale_models = [row[0] for row in res]
        except Exception as ex:
            print(ex)

        return scale_models

    def get_sc_indications(self):
        scale_indications = ()

        try:
            res = self.database.execute_sql(
                "SELECT unnest(enum_range(null::sc_indications));"
            ).fetchall()

            scale_indications = [row[0] for row in res]
        except Exception as ex:
            print(ex)

        return scale_indications

    def get_sc_camera_models(self):
        scale_camera_models = ()

        try:
            res = self.database.execute_sql(
                "SELECT unnest(enum_range(null::sc_camera_models));"
            ).fetchall()

            scale_camera_models = [row[0] for row in res]
        except Exception as ex:
            print(ex)

        return scale_camera_models

    def get_subscriptions(self):
        """
        Отримує з СУБД список всіх унікальних хостів підключених реєстраторів.
        Повертає чистий список рядків (IP-адрес/хостів).
        """
        # Екрануємо знаки % для Peewee (%%host=%%), щоб не викликати виняток плейсхолдерів
        sql = """
            SELECT DISTINCT host FROM (
                SELECT substring(subconninfo from 'host=([^ ]+)') AS host
                FROM pg_subscription 
                WHERE subconninfo LIKE '%%host=%%'
            ) sub WHERE host IS NOT NULL;
        """
        try:
            cursor = self.database.execute_sql(sql)
            # Витягуємо перший елемент кортежа row[0] з перевіркою на порожні рядки/None
            return [row[0] for row in cursor.fetchall() if row and len(row) > 0 and row[0]]
        except Exception as e:
            print(f"[Помилка SchemaInfo] Не вдалося отримати список підписок: {e}")
            return []
