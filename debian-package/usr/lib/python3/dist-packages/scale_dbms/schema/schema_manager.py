import hashlib
import ipaddress
import re
import sys
import time
import psycopg2.extensions as ext
from scale_dbms.schema.schema_info import SchemaInfo

SCALEDB_TYPES = ('server', 'registrator')

# Дозволені символи для імен об'єктів PostgreSQL (ідентифікатори)
IDENTIFIER_RE = re.compile(r'^[a-zA-Z_][a-zA-Z0-9_]*$')
# Дозволені символи для імен таблиць через кому (наприклад "sc_scales,sc_scale_indications")
TABLE_LIST_RE = re.compile(r'^[a-zA-Z_][a-zA-Z0-9_, ]*$')
# IP-адреса або hostname
HOST_RE = re.compile(r'^[a-zA-Z0-9._-]+$')
# Дозволені дії реплікації
ACTIONS_RE = re.compile(r'^[a-z,]+$')
PUBLISHER_CONNECT_TIMEOUT = 5


def deterministic_subscription_name(
    publication_name,
    publisher_host,
    publisher_port,
    publisher_dbname,
    subscriber_host,
    subscriber_port,
    subscriber_dbname,
):
    """Build a SCALE logical subscription/slot name deterministically."""
    try:
        canonical_publisher = ipaddress.ip_address(publisher_host).compressed
    except ValueError:
        canonical_publisher = publisher_host.rstrip(".").casefold()
    try:
        canonical_subscriber = ipaddress.ip_address(subscriber_host).compressed
    except ValueError:
        canonical_subscriber = subscriber_host.rstrip(".").casefold()

    identity = "\0".join(
        (
            canonical_publisher,
            str(int(publisher_port)),
            publisher_dbname,
            canonical_subscriber,
            str(int(subscriber_port)),
            subscriber_dbname,
            publication_name,
        )
    )
    suffix = hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]
    publication_prefix = re.sub(
        r"[^a-z0-9_]", "_", publication_name.casefold()
    )[:24]
    name = f"scale_{publication_prefix}_{suffix}"
    if len(name.encode("utf-8")) > 63:
        raise ValueError(f"Ім'я підписки перевищує ліміт PostgreSQL: {name}")
    return name


class PublisherUnavailableError(ConnectionError):
    """Raised when the publisher cannot yet accept a replication connection."""


def _postgres_error_code(error):
    pending = [error]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        code = getattr(current, "pgcode", None) or getattr(
            current, "sqlstate", None
        )
        if code:
            return code
        pending.extend(
            candidate
            for candidate in (
                getattr(current, "__cause__", None),
                getattr(current, "__context__", None),
            )
            if candidate is not None
        )
    return None


def _is_publisher_hba_error(error):
    pending = [error]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if "no pg_hba.conf entry" in str(current).casefold():
            return True
        pgcode = getattr(current, "pgcode", None) or getattr(
            current, "sqlstate", None
        )
        if pgcode == "28000":
            return True
        pending.extend(
            candidate
            for candidate in (
                getattr(current, "__cause__", None),
                getattr(current, "__context__", None),
            )
            if candidate is not None
        )
    return False


def _is_publisher_network_error(error):
    network_markers = (
        "connection refused",
        "connection timed out",
        "timeout expired",
        "could not connect to server",
        "could not translate host name",
        "no route to host",
        "network is unreachable",
        "name or service not known",
        "temporary failure in name resolution",
    )
    authentication_markers = (
        "password authentication failed",
        "authentication failed",
        "does not exist",
        "permission denied",
    )

    pending = [error]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        message = str(current).casefold()
        if any(marker in message for marker in authentication_markers):
            return False
        pgcode = getattr(current, "pgcode", None)
        if pgcode:
            return pgcode.startswith("08")
        if any(marker in message for marker in network_markers):
            return True
        pending.extend(
            candidate
            for candidate in (
                getattr(current, "__cause__", None),
                getattr(current, "__context__", None),
            )
            if candidate is not None
        )
    return False


def _is_missing_replication_slot_error(error):
    pending = [error]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        message = str(current).casefold()
        if "replication slot" in message and (
            "does not exist" in message or "doesn't exist" in message
        ):
            return True
        pending.extend(
            candidate
            for candidate in (
                getattr(current, "__cause__", None),
                getattr(current, "__context__", None),
            )
            if candidate is not None
        )
    return False


class SchemaManager:
    def __init__(self, database):
        self.database = database
        self.schema_info = SchemaInfo(database)

    def _quote_ident(self, name):
        """Безпечно екранує ідентифікатор PostgreSQL через psycopg2.quote_ident."""
        conn = self.database.connection()
        return ext.quote_ident(name, conn)

    def _validate_identifier(self, name, label='Ідентифікатор'):
        """Перевіряє, що ім'я об'єкта БД містить лише дозволені символи."""
        if not name or not IDENTIFIER_RE.match(name):
            raise ValueError(f'Некоректний {label}: "{name}"')

    def _validate_table_list(self, tables, label='Список таблиць'):
        """Перевіряє, що список таблиць містить лише дозволені символи."""
        if not tables or not TABLE_LIST_RE.match(tables):
            raise ValueError(f'Некоректний {label}: "{tables}"')

    def _validate_host(self, host):
        """Перевіряє, що hostname/IP містить лише дозволені символи."""
        if not host:
            raise ValueError(f'Некоректний хост: "{host}"')
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            if not HOST_RE.fullmatch(host) or host.startswith(".") or ".." in host:
                raise ValueError(f'Некоректний хост: "{host}"')
        else:
            if getattr(address, "scope_id", None):
                raise ValueError(f'Некоректний хост: "{host}"')

    def _validate_port(self, port):
        """Перевіряє, що порт є цілим числом у допустимому діапазоні."""
        try:
            port_int = int(port)
        except (TypeError, ValueError):
            raise ValueError(f'Некоректний порт: "{port}"')
        if not (1 <= port_int <= 65535):
            raise ValueError(f'Порт поза діапазоном 1-65535: {port_int}')

    def _validate_actions(self, actions):
        """Перевіряє, що дії реплікації містять лише дозволені символи."""
        if not actions or not ACTIONS_RE.match(actions):
            raise ValueError(f'Некоректні дії реплікації: "{actions}"')

    @staticmethod
    def _canonical_host(host):
        try:
            return ipaddress.ip_address(host).compressed
        except ValueError:
            return host.rstrip(".").casefold()

    def _subscription_name(
        self,
        publication_name,
        publisher_host,
        publisher_port,
        publisher_dbname,
        subscriber_host,
        subscriber_port,
        subscriber_dbname,
    ):
        """Return the shared subscription/slot name for one directed endpoint pair."""
        self._validate_identifier(publication_name, "Ім'я публікації")
        self._validate_host(publisher_host)
        self._validate_port(publisher_port)
        self._validate_identifier(publisher_dbname, "Ім'я бази видавця")
        self._validate_host(subscriber_host)
        self._validate_port(subscriber_port)
        self._validate_identifier(subscriber_dbname, "Ім'я бази підписника")

        return deterministic_subscription_name(
            publication_name,
            publisher_host,
            publisher_port,
            publisher_dbname,
            subscriber_host,
            subscriber_port,
            subscriber_dbname,
        )

    def _subscription_definitions(self, scaledb_type, variant):
        if scaledb_type == "registrator":
            definitions = [
                ("sc_calculations_delete", False),
                ("sc_photos_delete", False),
            ]
        elif scaledb_type == "server":
            definitions = [
                ("sc_status", True),
                ("sc_calculations", True),
                ("sc_photos", True),
            ]
        else:
            raise ValueError(f"Непідтримуваний тип SCALE: {scaledb_type!r}")

        if variant == "all":
            return definitions
        if variant == "status":
            return [item for item in definitions if item[0] == "sc_status"]
        if variant == "calculations":
            return [item for item in definitions if "calculations" in item[0]]
        if variant == "photos":
            return [item for item in definitions if "photos" in item[0]]
        raise ValueError(f"Непідтримуваний варіант реплікації: {variant!r}")

    def _published_publications(self, scaledb_type, variant="all"):
        if scaledb_type == "registrator":
            publications = ["sc_status", "sc_calculations", "sc_photos"]
        elif scaledb_type == "server":
            publications = ["sc_calculations_delete", "sc_photos_delete"]
        else:
            raise ValueError(f"Непідтримуваний тип SCALE: {scaledb_type!r}")
        if variant == "all":
            return publications
        if variant == "status":
            return [name for name in publications if name == "sc_status"]
        if variant == "calculations":
            return [name for name in publications if "calculations" in name]
        if variant == "photos":
            return [name for name in publications if "photos" in name]
        raise ValueError(f"Непідтримуваний варіант реплікації: {variant!r}")

    def _ensure_replication_slot(self, slot_name, database_name):
        self._validate_identifier(slot_name, "Ім'я replication slot")
        cursor = self.database.execute_sql(
            """
            SELECT plugin, slot_type, database, temporary
            FROM pg_replication_slots
            WHERE slot_name = %s
            """,
            (slot_name,),
        )
        try:
            slot = cursor.fetchone()
        finally:
            cursor.close()
        if slot is not None:
            if slot != ("pgoutput", "logical", database_name, False):
                raise ValueError(
                    f"Replication slot {slot_name!r} вже існує, але не "
                    f"відповідає базі {database_name!r}"
                )
            return False

        self.database.execute_sql(
            "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')",
            (slot_name,),
        )
        return True

    def prepare_reverse_slots(
        self,
        subscriber_host,
        subscriber_port,
        subscriber_dbname,
        publisher_host,
        publisher_port,
        variant="all",
    ):
        """Create slots for the reciprocal subscriptions expected from a peer."""
        self._validate_host(subscriber_host)
        self._validate_port(subscriber_port)
        self._validate_identifier(subscriber_dbname, "Ім'я бази підписника")
        self._validate_host(publisher_host)
        self._validate_port(publisher_port)
        self._validate_identifier(self.database.database, "Ім'я локальної бази")

        publications = self._published_publications(
            self.schema_info.get_scaledb_type(), variant
        )
        created = []
        for publication in publications:
            name = self._subscription_name(
                publication,
                publisher_host,
                publisher_port,
                self.database.database,
                subscriber_host,
                subscriber_port,
                subscriber_dbname,
            )
            if self._ensure_replication_slot(name, self.database.database):
                created.append(name)
        return created

    def drop_replication_slot(self, slot_name, database_name=None):
        """Drop one verified SCALE logical slot, terminating its active sender if needed."""
        self._validate_identifier(slot_name, "Ім'я replication slot")
        database_name = database_name or self.database.database
        self._validate_identifier(database_name, "Ім'я бази даних")

        deadline = time.monotonic() + 5
        while True:
            cursor = self.database.execute_sql(
                """
                SELECT plugin, slot_type, database, temporary, active, active_pid
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                (slot_name,),
            )
            try:
                slot = cursor.fetchone()
            finally:
                cursor.close()
            if slot is None:
                return False
            if slot[:4] != ("pgoutput", "logical", database_name, False):
                raise ValueError(
                    f"Replication slot {slot_name!r} не відповідає очікуваній "
                    f"логічній реплікації бази {database_name!r}"
                )

            if slot[4]:
                active_pid = slot[5]
                if active_pid is None:
                    raise RuntimeError(
                        f"Активний replication slot {slot_name!r} не має active_pid"
                    )
                cursor = self.database.execute_sql(
                    "SELECT pg_terminate_backend(%s)",
                    (active_pid,),
                )
                cursor.close()

            try:
                cursor = self.database.execute_sql(
                    "SELECT pg_drop_replication_slot(%s)",
                    (slot_name,),
                )
                cursor.close()
                return True
            except Exception as error:
                if _postgres_error_code(error) != "55006":
                    raise
                if time.monotonic() >= deadline:
                    raise RuntimeError(
                        f"Replication slot {slot_name!r} залишається активним"
                    ) from error
                time.sleep(0.1)

    def _escape_connection_string(self, host, port, dbname, user, password):
        """Формує безпечний connection string для PostgreSQL."""
        self._validate_host(host)
        self._validate_port(port)
        self._validate_identifier(dbname, "Ім'я бази даних")
        self._validate_identifier(user, "Ім'я користувача")
        # Екрануємо одинарні лапки в паролі для безпечного вбудовування в SQL-рядок
        escaped_password = str(password).replace("'", "''")
        return f"host={host} port={int(port)} user={user} password={escaped_password} dbname={dbname} connect_timeout=30"

    def _create_enum_if_not_exists(self, type_name, values_str):
        """Перевіряє системний каталог і створює ENUM тільки якщо його ще немає."""
        sql = f"""
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = '{type_name}') THEN
                    CREATE TYPE public.{type_name} AS ENUM ({values_str});
                END IF;
            END $$;
        """
        self.database.execute_sql(sql)

    def create_scaledb_id(self):
        sql_check = "SELECT 1 FROM pg_type WHERE typname = 'sc_scaledb_id';"
        if self.database.execute_sql(sql_check).fetchone():
            return

        uuid_val = self.database.execute_sql("SELECT * FROM gen_random_uuid();").fetchone()[0]

        sql_str = f"""
            CREATE TYPE public.sc_scaledb_id AS ENUM ('{uuid_val}');
        """
        self.database.execute_sql(sql_str)

    def create_scaledb_type(self, scaledb_type):
        if scaledb_type not in SCALEDB_TYPES:
            raise Exception('Невідомий тип бази даних')

        sql_check = "SELECT 1 FROM pg_type WHERE typname = 'sc_scaledb_type';"
        if self.database.execute_sql(sql_check).fetchone():
            return

        sql_str = f"""
            CREATE TYPE public.sc_scaledb_type AS ENUM ('{scaledb_type}');
        """
        self.database.execute_sql(sql_str)

    def drop_tables(self):
        scaledb_type = self.schema_info.get_scaledb_type()

        if scaledb_type == 'server':
            sql_str = """
                DROP TRIGGER IF EXISTS sc_photos_move_row ON public.sc_photos_registrator;
                DROP TRIGGER IF EXISTS sc_calculations_move_row ON public.sc_calculations_registrator;

                DROP FUNCTION IF EXISTS public.sc_photos_move_row();
                DROP FUNCTION IF EXISTS public.sc_calculations_move_row();

                DROP TABLE IF EXISTS public.sc_photos_server;
                DROP TABLE IF EXISTS public.sc_calculations_server;
            """
            self.database.execute_sql(sql_str)

        sql_str = """
            DROP TRIGGER IF EXISTS sc_set_id ON public.sc_scales;

            DROP FUNCTION IF EXISTS public.sc_set_id();

            DROP TABLE IF EXISTS public.sc_photos_registrator;
            DROP TABLE IF EXISTS public.sc_calculations_registrator;
            DROP TABLE IF EXISTS public.sc_cameras;
            DROP TABLE IF EXISTS public.sc_connections;
            DROP TABLE IF EXISTS public.sc_scale_indications;
            DROP TABLE IF EXISTS public.sc_scales;

            DROP TYPE IF EXISTS public.sc_indications;
            DROP TYPE IF EXISTS public.sc_models;
            DROP TYPE IF EXISTS public.sc_camera_models;
            DROP TYPE IF EXISTS public.sc_operations;
        """
        self.database.execute_sql(sql_str)

    def create_tables(self):
        scaledb_type = self.schema_info.get_scaledb_type()

        if scaledb_type not in SCALEDB_TYPES:
            raise Exception('Невідомий тип бази даних')

        # 1. Безпечно створюємо типи даних ENUM через внутрішню функцію
        self._create_enum_if_not_exists('sc_indications', "'net', 'tare', 'gross', 'uneven_load', 'center_displacement', 'vizok1', 'vizok2'")
        self._create_enum_if_not_exists('sc_models', "'XK3118T1', 'A9', 'TVP', 'C8', 'CAS1560A', 'D2008f (KU08)'")
        self._create_enum_if_not_exists('sc_camera_models', "'HIKVISION'")
        self._create_enum_if_not_exists('sc_operations', "'up', 'down'")

        # 2. Створюємо plpgsql-функції генерації ID
        sql_functions = """
            CREATE OR REPLACE FUNCTION public.sc_set_id()
                RETURNS trigger
                LANGUAGE 'plpgsql'
                COST 100
                VOLATILE NOT LEAKPROOF
            AS $BODY$
            BEGIN
                IF NEW.id IS NULL THEN
                    NEW.id := gen_random_uuid();
                END IF;
                RETURN NEW;
            END;
            $BODY$;
        """
        self.database.execute_sql(sql_functions)

        # 3. Базова структура таблиц реєстратора
        sql_tables = """
            CREATE TABLE IF NOT EXISTS public.sc_scales
            (
                id uuid NOT NULL,
                name character varying(160) COLLATE pg_catalog."default" NOT NULL,
                last_seen timestamp with time zone NOT NULL DEFAULT CURRENT_TIMESTAMP,
                basic_indication sc_indications NOT NULL DEFAULT 'net',
                basic_value integer NOT NULL DEFAULT 0 ,
                operation sc_operations,
                model sc_models NOT NULL,
                CONSTRAINT sc_devices_pkey PRIMARY KEY (id),
                CONSTRAINT sc_scales_name_key UNIQUE (name)
            ) TABLESPACE pg_default;

            CREATE TABLE IF NOT EXISTS public.sc_scale_indications
            (
                scale uuid NOT NULL,
                indication sc_indications NOT NULL,
                value integer NOT NULL DEFAULT 0,
                value_timestamp timestamp with time zone NOT NULL DEFAULT CURRENT_TIMESTAMP,
                stab_value integer NOT NULL DEFAULT 0,
                stab_timestamp timestamp with time zone NOT NULL DEFAULT CURRENT_TIMESTAMP,
                CONSTRAINT sc_scale_indications_pkey PRIMARY KEY (scale, indication),
                CONSTRAINT sc_scale_indications_scale_fkey FOREIGN KEY (scale)
                    REFERENCES public.sc_scales (id) MATCH FULL
                    ON UPDATE NO ACTION
                    ON DELETE CASCADE
            ) TABLESPACE pg_default;

            CREATE TABLE IF NOT EXISTS public.sc_connections
            (
                scale uuid NOT NULL,
                port character varying(30) COLLATE pg_catalog."default" NOT NULL,
                baudrate integer NOT NULL DEFAULT 9600,
                sleep_timeout real NOT NULL DEFAULT 0.45,
                command_timeout real NOT NULL DEFAULT 1,
                CONSTRAINT sc_connections_pkey PRIMARY KEY (scale),
                CONSTRAINT sc_connections_scale_fkey FOREIGN KEY (scale)
                    REFERENCES public.sc_scales (id) MATCH FULL
                    ON UPDATE NO ACTION
                    ON DELETE CASCADE
            ) TABLESPACE pg_default;
        """
        self.database.execute_sql(sql_tables)

        sql_tables_part2 = """
            CREATE TABLE IF NOT EXISTS public.sc_calculations_registrator
            (
                scale uuid NOT NULL,
                begin_timestamp timestamp with time zone NOT NULL,
                end_timestamp timestamp with time zone NOT NULL,
                indication sc_indications NOT NULL,
                delta integer NOT NULL,
                rest integer NOT NULL,
                operation sc_operations,
                CONSTRAINT sc_calculations_registrator_pkey PRIMARY KEY (scale, end_timestamp, indication),
                CONSTRAINT sc_calculations_registrator_scale_fkey FOREIGN KEY (scale)
                    REFERENCES public.sc_scales (id) MATCH FULL
                    ON UPDATE NO ACTION
                    ON DELETE CASCADE,
                CONSTRAINT sc_calculations_registrator_delta_check CHECK (delta <> 0) NOT VALID
            ) TABLESPACE pg_default;

            CREATE TABLE IF NOT EXISTS public.sc_cameras
            (  
                scale uuid NOT NULL,
                ip inet NOT NULL,
                "user" character varying(80) COLLATE pg_catalog."default" NOT NULL,
                password character varying(80) COLLATE pg_catalog."default" NOT NULL,
                read_timeout real NOT NULL DEFAULT 1,
                model sc_camera_models NOT NULL,
                CONSTRAINT sc_cameras_pkey PRIMARY KEY (scale, ip),
                CONSTRAINT sc_cameras_scale_fkey FOREIGN KEY (scale)
                    REFERENCES public.sc_scales (id) MATCH FULL
                    ON UPDATE NO ACTION
                    ON DELETE CASCADE NOT VALID
            ) TABLESPACE pg_default;

            CREATE TABLE IF NOT EXISTS public.sc_photos_registrator
            (
                scale uuid NOT NULL,
                ip inet NOT NULL,
                photo_timestamp timestamp with time zone NOT NULL DEFAULT CURRENT_TIMESTAMP,
                data bytea NOT NULL,
                CONSTRAINT sc_photos_registrator_pkey PRIMARY KEY (scale, ip, photo_timestamp),
                CONSTRAINT sc_photos_registrator_scale_fkey FOREIGN KEY (scale)
                    REFERENCES public.sc_scales (id) MATCH FULL
                    ON UPDATE NO ACTION
                    ON DELETE CASCADE
            ) TABLESPACE pg_default;
        """
        self.database.execute_sql(sql_tables_part2)

        # 4. Безпечне створення тригера генерації ID (захист pg_trigger)
        sql_trigger_sc_set_id = """
            DO $$
            BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'sc_set_id') THEN
                    CREATE TRIGGER sc_set_id
                        BEFORE INSERT ON public.sc_scales
                        FOR EACH ROW EXECUTE FUNCTION public.sc_set_id();
                END IF;
            END $$;
        """
        self.database.execute_sql(sql_trigger_sc_set_id)

        # 5. Специфіка центрального сервера СУБД
        if scaledb_type == 'server':
            sql_server_tables = """
                CREATE TABLE IF NOT EXISTS public.sc_calculations_server
                (
                    scale uuid NOT NULL,
                    begin_timestamp timestamp with time zone NOT NULL,
                    end_timestamp timestamp with time zone NOT NULL,
                    indication sc_indications NOT NULL,
                    delta integer NOT NULL,
                    rest integer NOT NULL,
                    operation sc_operations,
                    CONSTRAINT sc_calculations_server_pkey PRIMARY KEY (scale, end_timestamp, indication),
                    CONSTRAINT sc_calculations_server_scale_fkey FOREIGN KEY (scale)
                        REFERENCES public.sc_scales (id) MATCH FULL
                        ON UPDATE NO ACTION
                        ON DELETE CASCADE,
                    CONSTRAINT sc_calculations_server_delta_check CHECK (delta <> 0) NOT VALID
                ) TABLESPACE pg_default;

                CREATE TABLE IF NOT EXISTS public.sc_photos_server
                (
                    scale uuid NOT NULL,
                    ip inet NOT NULL,
                    photo_timestamp timestamp with time zone NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    data bytea NOT NULL,
                    CONSTRAINT sc_photos_server_pkey PRIMARY KEY (scale, ip, photo_timestamp),
                    CONSTRAINT sc_photos_server_scale_fkey FOREIGN KEY (scale)
                        REFERENCES public.sc_scales (id) MATCH FULL
                        ON UPDATE NO ACTION
                        ON DELETE CASCADE
                ) TABLESPACE pg_default;
            """
            self.database.execute_sql(sql_server_tables)

            sql_server_functions = """
                CREATE OR REPLACE FUNCTION public.sc_calculations_move_row()
                    RETURNS trigger LANGUAGE 'plpgsql' COST 100 VOLATILE NOT LEAKPROOF
                AS $BODY$
                    BEGIN
                        INSERT INTO public.sc_calculations_server SELECT NEW.*;
                        DELETE FROM public.sc_calculations_registrator WHERE (scale=NEW.scale) AND (indication=NEW.indication) AND (end_timestamp=NEW.end_timestamp);
                        RETURN NULL;
                    END;
                $BODY$;

                CREATE OR REPLACE FUNCTION public.sc_photos_move_row()
                    RETURNS trigger LANGUAGE 'plpgsql' COST 100 VOLATILE NOT LEAKPROOF
                AS $BODY$
                    BEGIN
                        INSERT INTO public.sc_photos_server SELECT NEW.*;
                        DELETE FROM public.sc_photos_registrator WHERE (scale=NEW.scale) AND (ip=NEW.ip) AND (photo_timestamp=NEW.photo_timestamp);
                        RETURN NULL;
                    END;
                $BODY$;
            """
            self.database.execute_sql(sql_server_functions)

            sql_server_triggers = """
                DO $$
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'sc_calculations_move_row') THEN
                        CREATE TRIGGER sc_calculations_move_row
                            AFTER INSERT ON public.sc_calculations_registrator
                            FOR EACH ROW EXECUTE FUNCTION public.sc_calculations_move_row();
                    END IF;

                    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname = 'sc_photos_move_row') THEN
                        CREATE TRIGGER sc_photos_move_row
                            AFTER INSERT ON public.sc_photos_registrator
                            FOR EACH ROW EXECUTE FUNCTION public.sc_photos_move_row();
                    END IF;
                END $$;

                ALTER TABLE public.sc_calculations_registrator ENABLE ALWAYS TRIGGER sc_calculations_move_row;
                ALTER TABLE public.sc_photos_registrator ENABLE ALWAYS TRIGGER sc_photos_move_row;
            """
            self.database.execute_sql(sql_server_triggers)

    def delete_publication(self, publication_name):
        self._validate_identifier(publication_name, 'Ім\'я публікації')
        quoted = self._quote_ident(publication_name)
        self.database.execute_sql(f"DROP PUBLICATION IF EXISTS {quoted};")

    def create_publication(self, publication_name, table_name, actions):
        # Видаляємо стару публікацію перед створенням актуальної, щоб уникнути конфліктів
        self.delete_publication(publication_name)
        self._validate_identifier(publication_name, 'Ім\'я публікації')
        self._validate_table_list(table_name, 'Список таблиць')
        self._validate_actions(actions)
        quoted_pub = self._quote_ident(publication_name)
        # table_name — це список таблиць через кому; кожну потрібно екранувати окремо
        quoted_tables = ', '.join(self._quote_ident(t.strip()) for t in table_name.split(','))
        sql_str = f"CREATE PUBLICATION {quoted_pub} FOR TABLE {quoted_tables} WITH (publish = '{actions}');"
        self.database.execute_sql(sql_str)

    def delete_publications(self, variant):
        scaledb_type = self.schema_info.get_scaledb_type()
        if scaledb_type == 'registrator':
            if variant in ('all', 'status'): self.delete_publication('sc_status')
            if variant in ('all', 'calculations'): self.delete_publication('sc_calculations')
            if variant in ('all', 'photos'): self.delete_publication('sc_photos')
        elif scaledb_type == 'server':
            if variant in ('all', 'calculations'): self.delete_publication('sc_calculations_delete')
            if variant in ('all', 'photos'): self.delete_publication('sc_photos_delete')

    def create_publications(self, variant):
        scaledb_type = self.schema_info.get_scaledb_type()
        if scaledb_type == 'registrator':
            if variant in ('all', 'status'): self.create_publication('sc_status', 'sc_scales,sc_scale_indications', 'insert,update')
            if variant in ('all', 'calculations'): self.create_publication('sc_calculations', "sc_calculations_registrator", 'insert')
            if variant in ('all', 'photos'): self.create_publication('sc_photos', "sc_photos_registrator", 'insert')
        elif scaledb_type == 'server':
            if variant in ('all', 'calculations'): self.create_publication('sc_calculations_delete', "sc_calculations_registrator", 'delete')
            if variant in ('all', 'photos'): self.create_publication('sc_photos_delete', "sc_photos_registrator", 'delete')

    def delete_subscription(self, subscription_name, drop_remote_slot=True):
        """Drop a subscription and optionally leave its publisher slot for peer cleanup."""
        self._validate_identifier(subscription_name, 'Ім\'я підписки')
        quoted = self._quote_ident(subscription_name)
        cursor = self.database.execute_sql(
            """
            SELECT subslotname, subconninfo
            FROM pg_subscription
            WHERE subname = %s
            """,
            (subscription_name,),
        )
        try:
            subscription = cursor.fetchone()
        finally:
            cursor.close()
        if subscription is None:
            return False

        slot_name, connection_info = subscription
        if not drop_remote_slot:
            try:
                self.database.execute_sql(f"ALTER SUBSCRIPTION {quoted} DISABLE;")
                self.database.execute_sql(
                    f"ALTER SUBSCRIPTION {quoted} SET (slot_name = NONE);"
                )
                self.database.execute_sql(f"DROP SUBSCRIPTION {quoted};")
            except Exception as local_error:
                raise RuntimeError(
                    f"Не вдалося локально видалити підписку "
                    f"{subscription_name!r}: {local_error}"
                ) from local_error
            return bool(slot_name)

        connection_parameters = ext.parse_dsn(connection_info)
        try:
            connect_timeout = int(connection_parameters.get("connect_timeout", "0"))
        except ValueError:
            connect_timeout = 0
        connection_info_changed = not 1 <= connect_timeout <= PUBLISHER_CONNECT_TIMEOUT
        bounded_connection_info = connection_info
        if connection_info_changed:
            bounded_connection_info = ext.make_dsn(
                connection_info,
                connect_timeout=PUBLISHER_CONNECT_TIMEOUT,
            )
            self.database.execute_sql(
                f"ALTER SUBSCRIPTION {quoted} CONNECTION %s",
                (bounded_connection_info,),
            )

        def restore_connection_info():
            if connection_info_changed:
                self.database.execute_sql(
                    f"ALTER SUBSCRIPTION {quoted} CONNECTION %s",
                    (connection_info,),
                )

        try:
            self.database.execute_sql(f"DROP SUBSCRIPTION {quoted};")
            return False
        except Exception as drop_error:
            if not (
                _is_publisher_network_error(drop_error)
                or _is_missing_replication_slot_error(drop_error)
            ):
                try:
                    restore_connection_info()
                except Exception as restore_error:
                    raise RuntimeError(
                        f"Не вдалося видалити підписку {subscription_name!r} "
                        f"({drop_error}); також не вдалося відновити її "
                        f"параметри з'єднання ({restore_error})"
                    ) from drop_error
                raise
            print(
                f"   [УВАГА] Не вдалося видалити віддалений слот "
                f"{slot_name!r} для підписки {subscription_name!r}: "
                f"{drop_error}",
                file=sys.stderr,
            )
            print(
                "   Видаляю локальну підписку без віддаленого слота.",
                file=sys.stderr,
            )
            try:
                self.database.execute_sql(f"ALTER SUBSCRIPTION {quoted} DISABLE;")
                self.database.execute_sql(f"ALTER SUBSCRIPTION {quoted} SET (slot_name = NONE);")
                self.database.execute_sql(f"DROP SUBSCRIPTION {quoted};")
            except Exception as local_error:
                try:
                    restore_connection_info()
                except Exception as restore_error:
                    raise RuntimeError(
                        f"Не вдалося локально видалити підписку "
                        f"{subscription_name!r} ({local_error}); також не "
                        f"вдалося відновити параметри з'єднання "
                        f"({restore_error})"
                    ) from drop_error
                raise RuntimeError(
                    f"Не вдалося локально видалити підписку "
                    f"{subscription_name!r}: {local_error}"
                ) from drop_error
            return True

    def create_subscription(
        self,
        subscription_name,
        publication_name,
        host,
        port,
        dbname,
        user,
        password,
        deferred=False,
        copy_data=True,
    ):
        self._validate_identifier(subscription_name, 'Ім\'я підписки')
        self._validate_identifier(publication_name, 'Ім\'я публікації')
        con_str = self._escape_connection_string(host, port, dbname, user, password)
        quoted_sub = self._quote_ident(subscription_name)
        quoted_pub = self._quote_ident(publication_name)

        print(f"  -> [CREATE SUB] {subscription_name} -> {publication_name} @ {host}:{port}/{dbname}", file=sys.stderr)

        subscription_cursor = self.database.execute_sql(
            """
            SELECT subslotname, subpublications, subconninfo, subenabled
            FROM pg_subscription
            WHERE subname = %s
            """,
            (subscription_name,),
        )
        try:
            local_subscription = subscription_cursor.fetchone()
        finally:
            subscription_cursor.close()

        from scale_dbms.database.connection import init_database
        from scale_dbms.database.config import DatabaseConnectionConfig
        remote_cfg = DatabaseConnectionConfig(
            database=dbname,
            user=user,
            password=password,
            host=host if host else "localhost",
            port=port,
            connect_timeout=PUBLISHER_CONNECT_TIMEOUT,
        )
        if deferred:
            if local_subscription:
                slot_name, publications, connection_string, enabled = local_subscription
                if (
                    slot_name != subscription_name
                    or publication_name not in publications
                    or connection_string != con_str
                ):
                    raise ValueError(
                        f"Підписка {subscription_name!r} вже існує, але її "
                        "публікація або віддалене підключення відрізняються"
                    )
                print(
                    f"  -> [CREATE SUB] Відкладена підписка "
                    f"'{subscription_name}' вже існує",
                    file=sys.stderr,
                )
                return

            sql_str = (
                f"CREATE SUBSCRIPTION {quoted_sub} CONNECTION '{con_str}' "
                f"PUBLICATION {quoted_pub} WITH "
                f"(connect = false, create_slot = false, "
                f"slot_name = '{subscription_name}');"
            )
            with self.database.manual_commit():
                self.database.execute_sql(sql_str)
            print(
                f"  -> [CREATE SUB] Створено відкладену підписку "
                f"'{subscription_name}' (видавець поки не потрібен)",
                file=sys.stderr,
            )
            return

        if local_subscription and not local_subscription[3]:
            slot_name, publications, connection_string, _ = local_subscription
            if (
                slot_name != subscription_name
                or publication_name not in publications
                or connection_string != con_str
            ):
                raise ValueError(
                    f"Підписка {subscription_name!r} вже існує, але її "
                    "публікація або віддалене підключення відрізняються"
                )
            self.activate_subscription(
                subscription_name,
                host,
                port,
                dbname,
                user,
                password,
                copy_data=copy_data,
            )
            return

        remote_db = init_database(remote_cfg)
        try:
            remote_db.connect()
        except Exception as error:
            if _is_publisher_hba_error(error):
                raise RuntimeError(
                    f"Видавець {host}:{port}/{dbname} відхилений правилом "
                    f"pg_hba.conf: {error}"
                ) from error
            if _is_publisher_network_error(error):
                raise PublisherUnavailableError(
                    f"Видавець {host}:{port}/{dbname} недоступний: {error}"
                ) from error
            raise
        created_slot = False
        try:
            slot_check = remote_db.execute_sql(
                """
                SELECT plugin, slot_type, database, temporary
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                (subscription_name,),
            )
            try:
                remote_slot = slot_check.fetchone()
            finally:
                slot_check.close()

            if local_subscription:
                slot_name, publications, connection_string, enabled = local_subscription
                if (
                    slot_name != subscription_name
                    or publication_name not in publications
                    or connection_string != con_str
                ):
                    raise ValueError(
                        f"Підписка {subscription_name!r} вже існує, але її "
                        "публікація або віддалене підключення відрізняються"
                    )
                if not remote_slot:
                    raise ValueError(
                        f"Підписка {subscription_name!r} існує, але її слот "
                        "відсутній на видавці"
                    )
                if remote_slot != ("pgoutput", "logical", dbname, False):
                    raise ValueError(
                        f"Слот {subscription_name!r} існує на видавці, але "
                        "його тип, plugin або база не відповідають підписці"
                    )
                print(
                    f"  -> [CREATE SUB] Підписка і слот "
                    f"'{subscription_name}' вже налаштовані",
                    file=sys.stderr,
                )
                if not enabled:
                    self.activate_subscription(
                        subscription_name,
                        host,
                        port,
                        dbname,
                        user,
                        password,
                        copy_data=copy_data,
                    )
                return

            if remote_slot:
                raise ValueError(
                    f"Слот {subscription_name!r} вже існує на видавці, але "
                    "локальної підписки, яка підтверджує його належність, немає"
                )

            # Створюємо слот окремо, щоб уникнути deadlock при реплікації
            # між базами одного PostgreSQL-кластера.
            # https://www.postgresql.org/docs/current/sql-createsubscription.html
            remote_db.execute_sql(
                "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')",
                (subscription_name,),
            )
            created_slot = True
            print(
                f"  -> [CREATE SUB] Реплікаційний слот "
                f"'{subscription_name}' створено на видавці",
                file=sys.stderr,
            )
        finally:
            remote_db.close()

        sql_str = (
            f"CREATE SUBSCRIPTION {quoted_sub} CONNECTION '{con_str}' "
            f"PUBLICATION {quoted_pub} WITH "
            f"(copy_data = {'true' if copy_data else 'false'}, "
            "create_slot = false);"
        )
        try:
            with self.database.manual_commit():
                self.database.execute_sql(sql_str)
        except Exception as error:
            if created_slot:
                cleanup_db = init_database(remote_cfg)
                cleanup_db.connect()
                try:
                    cleanup_db.execute_sql(
                        "SELECT pg_drop_replication_slot(%s)",
                        (subscription_name,),
                    )
                except Exception as cleanup_error:
                    raise RuntimeError(
                        f"Не вдалося створити підписку {subscription_name!r} "
                        f"({error}); також не вдалося прибрати слот "
                        f"({cleanup_error})"
                    ) from error
                finally:
                    cleanup_db.close()
            raise

    def activate_subscription(
        self, subscription_name, host, port, dbname, user, password, copy_data=False
    ):
        """Create a deferred subscription's publisher slot and activate it."""
        self._validate_identifier(subscription_name, 'Ім\'я підписки')
        con_str = self._escape_connection_string(host, port, dbname, user, password)
        quoted_sub = self._quote_ident(subscription_name)

        cursor = self.database.execute_sql(
            """
            SELECT subslotname, subconninfo, subenabled
            FROM pg_subscription
            WHERE subname = %s
            """,
            (subscription_name,),
        )
        try:
            subscription = cursor.fetchone()
        finally:
            cursor.close()
        if subscription is None:
            raise ValueError(f"Підписка {subscription_name!r} не знайдена")
        slot_name, connection_string, enabled = subscription
        if connection_string != con_str:
            raise ValueError(
                f"Параметри віддаленого видавця не збігаються з підпискою "
                f"{subscription_name!r}"
            )
        if enabled:
            return
        if slot_name != subscription_name:
            raise ValueError(
                f"Підписка {subscription_name!r} не має очікуваного слота"
            )

        from scale_dbms.database.connection import init_database
        from scale_dbms.database.config import DatabaseConnectionConfig

        remote_db = init_database(
            DatabaseConnectionConfig(
                database=dbname,
                user=user,
                password=password,
                host=host,
                port=port,
                connect_timeout=PUBLISHER_CONNECT_TIMEOUT,
            )
        )
        try:
            remote_db.connect()
        except Exception as error:
            if _is_publisher_hba_error(error):
                raise RuntimeError(
                    f"Видавець {host}:{port}/{dbname} відхилений правилом "
                    f"pg_hba.conf: {error}"
                ) from error
            if _is_publisher_network_error(error):
                raise PublisherUnavailableError(
                    f"Видавець {host}:{port}/{dbname} недоступний: {error}"
                ) from error
            raise
        created_slot = False
        try:
            cursor = remote_db.execute_sql(
                """
                SELECT plugin, slot_type, database, temporary
                FROM pg_replication_slots
                WHERE slot_name = %s
                """,
                (slot_name,),
            )
            try:
                slot = cursor.fetchone()
            finally:
                cursor.close()
            if slot is None:
                remote_db.execute_sql(
                    "SELECT pg_create_logical_replication_slot(%s, 'pgoutput')",
                    (slot_name,),
                )
                created_slot = True
            elif slot != ("pgoutput", "logical", dbname, False):
                raise ValueError(
                    f"Слот {slot_name!r} уже существует, але не відповідає "
                    "відкладеній підписці"
                )
        finally:
            remote_db.close()

        try:
            self.database.execute_sql(f"ALTER SUBSCRIPTION {quoted_sub} ENABLE")
            self.database.execute_sql(
                f"ALTER SUBSCRIPTION {quoted_sub} "
                f"REFRESH PUBLICATION WITH (copy_data = "
                f"{'true' if copy_data else 'false'})"
            )
        except Exception as error:
            if created_slot:
                cleanup_db = init_database(
                    DatabaseConnectionConfig(
                        database=dbname,
                        user=user,
                        password=password,
                        host=host,
                        port=port,
                        connect_timeout=PUBLISHER_CONNECT_TIMEOUT,
                    )
                )
                cleanup_db.connect()
                try:
                    cleanup_db.execute_sql(
                        "SELECT pg_drop_replication_slot(%s)", (slot_name,)
                    )
                except Exception as cleanup_error:
                    raise RuntimeError(
                        f"Не вдалося активувати підписку {subscription_name!r} "
                        f"({error}); також не вдалося прибрати слот "
                        f"({cleanup_error})"
                    ) from error
                finally:
                    cleanup_db.close()
            raise

    def activate_remote_subscriptions(
        self,
        subscriber_host,
        subscriber_port,
        subscriber_dbname,
        subscriber_user,
        subscriber_password,
        expected_publications,
        copy_data=False,
        publisher_host=None,
    ):
        """Activate matching remote deferred subscriptions; never create them remotely."""
        self._validate_host(subscriber_host)
        self._validate_port(subscriber_port)
        self._validate_identifier(subscriber_dbname, "Ім'я бази даних")
        self._validate_identifier(subscriber_user, "Ім'я користувача")
        if not expected_publications:
            return []
        if publisher_host is None:
            raise ValueError("Не вказано адресу локального видавця")
        self._validate_host(publisher_host)

        local_port_cursor = self.database.execute_sql(
            "SELECT inet_server_port()"
        )
        try:
            local_port_row = local_port_cursor.fetchone()
        finally:
            local_port_cursor.close()
        if not local_port_row or local_port_row[0] is None:
            raise ValueError(
                "PostgreSQL не повернув порт локального підключення"
            )
        local_publisher_port = int(local_port_row[0])
        expected_names = {
            self._subscription_name(
                publication,
                publisher_host,
                local_publisher_port,
                self.database.database,
                subscriber_host,
                subscriber_port,
                subscriber_dbname,
            ): publication
            for publication in expected_publications
        }

        from scale_dbms.database.connection import init_database
        from scale_dbms.database.config import DatabaseConnectionConfig

        subscriber_db = init_database(
            DatabaseConnectionConfig(
                database=subscriber_dbname,
                user=subscriber_user,
                password=subscriber_password,
                host=subscriber_host,
                port=subscriber_port,
                connect_timeout=PUBLISHER_CONNECT_TIMEOUT,
            )
        )
        try:
            subscriber_db.connect()
        except Exception as error:
            if _is_publisher_hba_error(error):
                raise RuntimeError(
                    f"Вузол-підписник {subscriber_host}:{subscriber_port}/"
                    f"{subscriber_dbname} відхилений правилом pg_hba.conf: "
                    f"{error}"
                ) from error
            if _is_publisher_network_error(error):
                raise PublisherUnavailableError(
                    f"Вузол-підписник {subscriber_host}:{subscriber_port}/"
                    f"{subscriber_dbname} недоступний: {error}"
                ) from error
            raise
        try:
            placeholders = ", ".join(["%s"] * len(expected_names))
            cursor = subscriber_db.execute_sql(
                f"""
                SELECT subname, subslotname, subpublications, subconninfo, subenabled
                FROM pg_subscription
                WHERE subdbid = (
                    SELECT oid FROM pg_database WHERE datname = current_database()
                )
                  AND subname IN ({placeholders})
                """,
                tuple(expected_names),
            )
            try:
                rows = cursor.fetchall()
            finally:
                cursor.close()

            if not rows:
                return []

            subscriptions = {
                name: (slot_name, tuple(publications), connection_string, enabled)
                for name, slot_name, publications, connection_string, enabled in rows
            }
            missing_names = expected_names.keys() - subscriptions.keys()
            if missing_names:
                raise ValueError(
                    "На віддаленому вузлі відсутні підписки для: "
                    + ", ".join(
                        expected_names[name] for name in sorted(missing_names)
                    )
                )

            from psycopg2.extensions import parse_dsn

            for name, publication in expected_names.items():
                slot_name, publications, conninfo, enabled = subscriptions[name]
                if (
                    slot_name != name
                    or publications != (publication,)
                ):
                    raise ValueError(
                        f"Відкладена підписка {name!r} має неочікуваний слот "
                        "або список публікацій"
                    )
                remote_parameters = parse_dsn(conninfo)
                configured_host = remote_parameters.get("host", "")
                configured_port = int(remote_parameters.get("port", 5432))
                if (
                    self._canonical_host(configured_host)
                    != self._canonical_host(publisher_host)
                    or configured_port != local_publisher_port
                    or remote_parameters.get("dbname") != self.database.database
                ):
                    raise ValueError(
                        f"Підключення підписки {name!r} не відповідає "
                        "локальному видавцю"
                    )
                if enabled:
                    cursor = self.database.execute_sql(
                        """
                        SELECT plugin, slot_type, database, temporary
                        FROM pg_replication_slots
                        WHERE slot_name = %s
                        """,
                        (name,),
                    )
                    try:
                        slot = cursor.fetchone()
                    finally:
                        cursor.close()
                    if slot != (
                        "pgoutput",
                        "logical",
                        self.database.database,
                        False,
                    ):
                        raise ValueError(
                            f"Активна підписка {name!r} не має сумісного слота"
                        )
                    continue
                self._ensure_replication_slot(name, self.database.database)
                quoted = self._quote_ident(name)
                subscriber_db.execute_sql(
                    f"ALTER SUBSCRIPTION {quoted} ENABLE"
                )
                subscriber_db.execute_sql(
                    f"ALTER SUBSCRIPTION {quoted} REFRESH PUBLICATION "
                    f"WITH (copy_data = {'true' if copy_data else 'false'})"
                )
            return list(expected_names)
        finally:
            subscriber_db.close()

    def delete_subscriptions(
        self,
        variant,
        host,
        port,
        dbname,
        subscriber_host,
        subscriber_port,
    ):
        """Delete the local subscription group for one directed publisher endpoint."""
        scaledb_type = self.schema_info.get_scaledb_type()
        definitions = self._subscription_definitions(scaledb_type, variant)
        report = {"deleted": [], "remote_slots_deferred": [], "errors": []}

        for publication, _ in definitions:
            name = self._subscription_name(
                publication,
                host,
                port,
                dbname,
                subscriber_host,
                subscriber_port,
                self.database.database,
            )
            try:
                remote_slot_deferred = self.delete_subscription(
                    name,
                    drop_remote_slot=False,
                )
                report["deleted"].append(name)
                if remote_slot_deferred:
                    report["remote_slots_deferred"].append(name)
            except Exception as error:
                report["errors"].append((name, str(error)))
        return report

    def delete_reverse_slots(
        self,
        subscriber_host,
        subscriber_port,
        subscriber_dbname,
        publisher_host,
        publisher_port,
        variant="all",
    ):
        """Remove local slots reserved for the reciprocal subscriptions."""
        self._validate_host(subscriber_host)
        self._validate_port(subscriber_port)
        self._validate_identifier(subscriber_dbname, "Ім'я бази підписника")
        self._validate_host(publisher_host)
        self._validate_port(publisher_port)
        publications = self._published_publications(
            self.schema_info.get_scaledb_type(), variant
        )
        removed = []
        errors = []
        for publication in publications:
            name = self._subscription_name(
                publication,
                publisher_host,
                publisher_port,
                self.database.database,
                subscriber_host,
                subscriber_port,
                subscriber_dbname,
            )
            try:
                if self.drop_replication_slot(name, self.database.database):
                    removed.append(name)
            except Exception as error:
                errors.append((name, str(error)))
        return {"removed": removed, "errors": errors}

    def create_subscriptions(
        self,
        variant,
        host,
        port,
        dbname,
        user,
        password,
        deferred=False,
        subscriber_host=None,
        subscriber_port=None,
    ):
        if subscriber_host is None or subscriber_port is None:
            raise ValueError(
                "Для детермінованого імені підписки потрібні адреса і порт "
                "локального вузла"
            )
        definitions = self._create_subscriptions(
            variant,
            host,
            port,
            dbname,
            user,
            password,
            subscriber_host,
            subscriber_port,
        )
        if deferred:
            return True

        for name, _, copy_data in definitions:
            try:
                self.activate_subscription(
                    name,
                    host,
                    port,
                    dbname,
                    user,
                    password,
                    copy_data=copy_data,
                )
            except PublisherUnavailableError as error:
                print(
                    f"{error}\nВидавець недоступний; відкладені підписки "
                    "залишаються неактивними.",
                    file=sys.stderr,
                )
                return True
        return False

    def _create_subscriptions(
        self,
        variant,
        host,
        port,
        dbname,
        user,
        password,
        subscriber_host,
        subscriber_port,
    ):
        scaledb_type = self.schema_info.get_scaledb_type()
        self._validate_host(host)
        self._validate_port(port)
        self._validate_identifier(dbname, "Ім'я бази видавця")
        self._validate_host(subscriber_host)
        self._validate_port(subscriber_port)
        self._validate_identifier(self.database.database, "Ім'я локальної бази")

        definitions = self._subscription_definitions(scaledb_type, variant)
        subscriptions = []
        for publication, copy_data in definitions:
            name = self._subscription_name(
                publication,
                host,
                port,
                dbname,
                subscriber_host,
                subscriber_port,
                self.database.database,
            )
            self.create_subscription(
                name,
                publication,
                host,
                port,
                dbname,
                user,
                password,
                deferred=True,
                copy_data=copy_data,
            )
            subscriptions.append((name, publication, copy_data))
        return subscriptions

    def delete_all_subscriptions(self):
        """Remove subscriptions and managed slots belonging only to this database."""
        report = {
            "deleted": [],
            "publisher_unavailable": [],
            "slots_removed": [],
            "errors": [],
        }
        cursor = self.database.execute_sql(
            """
            SELECT subname
            FROM pg_subscription
            WHERE subdbid = (
                SELECT oid FROM pg_database WHERE datname = current_database()
            )
            ORDER BY subname
            """
        )
        try:
            subscription_names = [row[0] for row in cursor.fetchall()]
        finally:
            cursor.close()

        for name in subscription_names:
            try:
                used_fallback = self.delete_subscription(name)
                report["deleted"].append(name)
                if used_fallback:
                    report["publisher_unavailable"].append(name)
            except Exception as error:
                report["errors"].append((name, str(error)))

        cursor = self.database.execute_sql(
            """
            SELECT slot_name
            FROM pg_replication_slots
            WHERE database = current_database()
              AND left(slot_name, 6) = 'scale_'
            ORDER BY slot_name
            """
        )
        try:
            managed_slots = [row[0] for row in cursor.fetchall()]
        finally:
            cursor.close()

        for name in managed_slots:
            try:
                if self.drop_replication_slot(name, self.database.database):
                    report["slots_removed"].append(name)
            except Exception as error:
                report["errors"].append((name, str(error)))
        return report

    def delete_all_publications(self):
        try:
            cursor = self.database.execute_sql("SELECT pubname FROM pg_publication;")
            publications = [row[0] for row in cursor.fetchall()]

            if not publications: return

            for pubname in publications:
                try:
                    quoted = self._quote_ident(pubname)
                    self.database.execute_sql(f"DROP PUBLICATION {quoted};")
                except Exception as pub_err:
                    print(f"   [Помилка] Не вдалося видалити публікацію {pubname}: {pub_err}")
        except Exception as e:
            print(f"[Помилка SchemaManager] Не вдалося прочитати таблицю pg_publication: {e}")


    def register_node(
        self, host, port, dbname, user, password, local_host, local_port
    ):
        """Створює підписки логічної реплікації для віддаленого вузла.

        Мережевий доступ (listen_addresses, pg_hba.conf, firewall) налаштовує
        зовнішній адміністративний шар, наприклад пакет scale-database.
        scale-dbms відповідає лише за об'єкти реплікації всередині PostgreSQL.
        """
        self._validate_host(host)
        self._validate_port(port)
        print(f" -> Створення підписок логічної реплікації для хоста {host}...")
        self.create_subscriptions(
            variant='all', host=host, port=port, dbname=dbname,
            user=user, password=password,
            subscriber_host=local_host, subscriber_port=local_port,
        )

    def unregister_node(
        self, host, port, dbname, local_host, local_port
    ):
        """Видаляє підписки логічної реплікації віддаленого вузла.

        Видалення HBA-записів, зміна listen_addresses та firewall належать
        зовнішньому адміністративному шару, а не scale-dbms.
        """
        self._validate_host(host)
        print(f" -> Демонтаж підписок для хоста {host}...")
        self.delete_subscriptions(
            variant='all', host=host, port=port, dbname=dbname,
            subscriber_host=local_host, subscriber_port=local_port,
        )
        print(f"[Успіх] Підписки для {host} видалені.")
