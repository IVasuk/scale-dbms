import contextlib
import unittest
from unittest.mock import Mock, patch

from scale_dbms.schema.schema_manager import (
    PUBLISHER_CONNECT_TIMEOUT,
    PublisherUnavailableError,
    SchemaManager,
    _is_publisher_hba_error,
)


class FakeCursor:
    def __init__(self, row=None):
        self.row = row
        self.closed = False

    def fetchone(self):
        return self.row

    def fetchall(self):
        return self.row or []

    def close(self):
        self.closed = True


class FakeDatabase:
    def __init__(self, subscription=None, database="local_db"):
        self.subscription = subscription
        self.database = database
        self.statements = []

    def execute_sql(self, statement, params=None):
        self.statements.append((statement, params))
        if "inet_server_port()" in statement:
            return FakeCursor((5432,))
        if "SELECT subslotname, subconninfo\n" in statement:
            if self.subscription is None:
                return FakeCursor(None)
            return FakeCursor(
                (self.subscription[0], self.subscription[2])
            )
        if "FROM pg_subscription" in statement:
            if (
                "SELECT subslotname, subconninfo, subenabled" in statement
                and self.subscription is not None
                and len(self.subscription) == 4
            ):
                return FakeCursor(
                    (
                        self.subscription[0],
                        self.subscription[2],
                        self.subscription[3],
                    )
                )
            return FakeCursor(self.subscription)
        return FakeCursor()

    def connection(self):
        return object()

    @contextlib.contextmanager
    def manual_commit(self):
        yield


class FakeRemoteDatabase(FakeDatabase):
    def __init__(self, slot=None, database="local_db"):
        super().__init__(database=database)
        self.slot = slot
        self.closed = False

    def execute_sql(self, statement, params=None):
        self.statements.append((statement, params))
        if "FROM pg_replication_slots" in statement:
            return FakeCursor(self.slot)
        return FakeCursor()

    def connect(self):
        return self

    def close(self):
        self.closed = True


class SchemaManagerSubscriptionTests(unittest.TestCase):
    def setUp(self):
        self.local = FakeDatabase()
        self.manager = SchemaManager(self.local)
        self.manager._quote_ident = lambda name: f'"{name}"'
        self.manager.schema_info.get_scaledb_id = lambda: "12345678-1234-5678-1234-567812345678"

    def test_generated_names_are_short_and_deterministic_per_node(self):
        endpoint = (
            "server.example",
            5432,
            "server_db",
            "registrator-1",
            5544,
            "registrator_db",
        )
        name = self.manager._subscription_name("sc_calculations", *endpoint)

        self.assertEqual(
            name,
            self.manager._subscription_name("sc_calculations", *endpoint),
        )
        self.assertNotEqual(
            name,
            self.manager._subscription_name(
                "sc_calculations",
                "server.example",
                5432,
                "server_db",
                "registrator-2",
                5544,
                "registrator_db",
            ),
        )
        self.assertNotEqual(
            name,
            self.manager._subscription_name(
                "sc_calculations",
                "server.example",
                5432,
                "server_db",
                "registrator-1",
                5545,
                "registrator_db",
            ),
        )
        self.assertLessEqual(len(name.encode("utf-8")), 63)
        self.assertTrue(name.startswith("scale_sc_calculations_"))

    def test_names_are_same_for_both_sides_and_canonical_hosts(self):
        publisher_name = self.manager._subscription_name(
            "sc_calculations",
            "192.0.2.10",
            5432,
            "server_db",
            "REGISTRATOR.EXAMPLE.",
            5544,
            "registrator_db",
        )
        subscriber_name = self.manager._subscription_name(
            "sc_calculations",
            "192.0.2.10",
            5432,
            "server_db",
            "registrator.example",
            5544,
            "registrator_db",
        )
        reverse_name = self.manager._subscription_name(
            "sc_calculations",
            "registrator.example",
            5544,
            "registrator_db",
            "192.0.2.10",
            5432,
            "server_db",
        )

        self.assertEqual(publisher_name, subscriber_name)
        self.assertNotEqual(publisher_name, reverse_name)
        self.assertLessEqual(len(publisher_name.encode()), 63)

    def test_create_subscriptions_and_delete_use_same_generated_names(self):
        created = []
        deleted = []
        self.manager.schema_info.get_scaledb_type = lambda: "server"
        self.manager.create_subscription = lambda *args, **kwargs: created.append(
            (args, kwargs)
        )
        self.manager.delete_subscription = lambda name, **kwargs: (
            deleted.append((name, kwargs)) or True
        )

        self.manager.create_subscriptions(
            "all",
            "registrator-1",
            5432,
            "registrator",
            "replicator",
            "secret",
            deferred=True,
            subscriber_host="server-1",
            subscriber_port=5432,
        )
        report = self.manager.delete_subscriptions(
            "all",
            "registrator-1",
            5432,
            "registrator",
            subscriber_host="server-1",
            subscriber_port=5432,
        )

        deleted_names = [name for name, _ in deleted]
        self.assertEqual([call[0][0] for call in created], deleted_names)
        self.assertTrue(
            all(
                kwargs["drop_remote_slot"] is False
                for _, kwargs in deleted
            )
        )
        self.assertEqual(report["remote_slots_deferred"], deleted_names)
        self.assertEqual(
            [call[0][1] for call in created],
            ["sc_status", "sc_calculations", "sc_photos"],
        )

    def test_prepare_reverse_slots_uses_peer_subscription_names(self):
        self.manager.schema_info.get_scaledb_type = lambda: "registrator"
        ensured = []
        self.manager._ensure_replication_slot = (
            lambda name, database: ensured.append((name, database)) or True
        )

        created = self.manager.prepare_reverse_slots(
            subscriber_host="server.example",
            subscriber_port=5432,
            subscriber_dbname="server_db",
            publisher_host="registrator.example",
            publisher_port=5544,
        )

        expected = [
            self.manager._subscription_name(
                publication,
                "registrator.example",
                5544,
                "local_db",
                "server.example",
                5432,
                "server_db",
            )
            for publication in ("sc_status", "sc_calculations", "sc_photos")
        ]
        self.assertEqual(created, expected)
        self.assertEqual(
            ensured,
            [(name, "local_db") for name in expected],
        )

    def test_drop_active_replication_slot_retries_until_termination_finishes(self):
        class ActiveSlotError(Exception):
            pgcode = "55006"

        class PeeweeDatabaseError(Exception):
            pass

        class ActiveSlotDatabase(FakeDatabase):
            def __init__(self):
                super().__init__()
                self.slot_exists = True
                self.slot_active = True
                self.termination_count = 0
                self.drop_attempts = 0

            def execute_sql(self, statement, params=None):
                self.statements.append((statement, params))
                if "SELECT plugin, slot_type, database, temporary, active, active_pid" in statement:
                    if not self.slot_exists:
                        return FakeCursor(None)
                    return FakeCursor(
                        ("pgoutput", "logical", "local_db", False, self.slot_active, 42)
                    )
                if "pg_terminate_backend" in statement:
                    self.termination_count += 1
                    if self.termination_count == 2:
                        self.slot_active = False
                    return FakeCursor((True,))
                if "pg_drop_replication_slot" in statement:
                    self.drop_attempts += 1
                    if self.slot_active:
                        try:
                            raise ActiveSlotError("replication slot is active")
                        except ActiveSlotError as error:
                            raise PeeweeDatabaseError(str(error)) from error
                    self.slot_exists = False
                    return FakeCursor()
                return FakeCursor()

        database = ActiveSlotDatabase()
        manager = SchemaManager(database)

        removed = manager.drop_replication_slot("scale_reverse", "local_db")

        self.assertTrue(removed)
        self.assertEqual(database.termination_count, 2)
        self.assertEqual(database.drop_attempts, 2)
        self.assertFalse(database.slot_exists)

    def test_create_subscriptions_falls_back_for_publisher_unavailability(self):
        self.manager._create_subscriptions = lambda *args: [
            ("subscription_a", "sc_status", True)
        ]
        activation = []

        def unavailable(*args, **kwargs):
            activation.append(args[0])
            raise PublisherUnavailableError("connection refused")

        self.manager.activate_subscription = unavailable
        deferred = self.manager.create_subscriptions(
            "all",
            "publisher",
            5432,
            "publisher_db",
            "replicator",
            "secret",
            subscriber_host="subscriber",
            subscriber_port=5433,
        )

        self.assertTrue(deferred)
        self.assertEqual(activation, ["subscription_a"])

    def test_create_subscriptions_does_not_fallback_for_other_errors(self):
        self.manager._create_subscriptions = lambda *args: [
            ("subscription_a", "sc_status", True)
        ]
        self.manager.activate_subscription = Mock(
            side_effect=ValueError("publication missing")
        )
        with self.assertRaisesRegex(ValueError, "publication missing"):
            self.manager.create_subscriptions(
                "all",
                "publisher",
                5432,
                "publisher_db",
                "replicator",
                "secret",
                subscriber_host="subscriber",
                subscriber_port=5433,
            )

        self.manager.activate_subscription.assert_called_once()

    def test_publisher_connect_timeout_fails_over_to_deferred_subscription(self):
        class UnavailableRemote(FakeRemoteDatabase):
            def connect(self):
                raise RuntimeError("connection to server failed: Connection refused")

        self.manager.schema_info.get_scaledb_type = lambda: "registrator"
        self.manager._create_subscriptions = lambda *args: [
            ("subscription_a", "sc_calculations_delete", False)
        ]
        captured = []

        def unavailable(*args, **kwargs):
            captured.extend(args)
            raise PublisherUnavailableError("connection refused")

        self.manager.activate_subscription = unavailable
        deferred = self.manager.create_subscriptions(
            "all",
            "publisher",
            5432,
            "publisher_db",
            "replicator",
            "secret",
            subscriber_host="registrator.example",
            subscriber_port=5433,
        )

        self.assertTrue(deferred)
        self.assertEqual(captured[0], "subscription_a")

    def test_missing_publisher_hba_rule_falls_back_to_deferred_subscriptions(self):
        class HbaDeniedError(RuntimeError):
            pgcode = "28000"

        class HbaDeniedRemote(FakeRemoteDatabase):
            def connect(self):
                raise HbaDeniedError(
                    'no pg_hba.conf entry for host "192.168.3.103", '
                    'user "scale_admin", database "scale_server_test", SSL encryption'
                )

        self.manager.schema_info.get_scaledb_type = lambda: "registrator"
        self.manager._create_subscriptions = lambda *args: [
            ("sub_a", "sc_calculations_delete", False),
            ("sub_b", "sc_photos_delete", False),
        ]
        self.manager.activate_subscription = Mock(
            side_effect=PublisherUnavailableError("no pg_hba.conf entry")
        )
        deferred = self.manager.create_subscriptions(
            "all",
            "192.168.3.19",
            5432,
            "scale_server_test",
            "scale_admin",
            "secret",
            subscriber_host="192.168.3.103",
            subscriber_port=5432,
        )

        self.assertTrue(deferred)
        self.manager.activate_subscription.assert_called_once()

    def test_hba_error_is_distinct_from_network_error(self):
        class HbaError(RuntimeError):
            pgcode = "28000"

        error = HbaError(
            'no pg_hba.conf entry for host "192.0.2.10", '
            'user "scale", database "server_db"'
        )
        self.assertTrue(_is_publisher_hba_error(error))
        from scale_dbms.schema.schema_manager import _is_publisher_network_error
        self.assertFalse(_is_publisher_network_error(error))

    def test_authentication_error_does_not_create_deferred_subscription(self):
        class InvalidCredentialsRemote(FakeRemoteDatabase):
            def connect(self):
                raise RuntimeError("password authentication failed for user")

        self.manager.schema_info.get_scaledb_type = lambda: "registrator"
        self.manager._create_subscriptions = lambda *args: [
            ("sub_a", "sc_calculations_delete", False)
        ]
        self.manager.activate_subscription = Mock(
            side_effect=RuntimeError("password authentication failed for user")
        )
        with self.assertRaisesRegex(RuntimeError, "password authentication failed"):
            self.manager.create_subscriptions(
                "all",
                "publisher",
                5432,
                "publisher_db",
                "replicator",
                "secret",
                subscriber_host="subscriber",
                subscriber_port=5433,
            )

    def test_existing_unassociated_slot_is_rejected(self):
        remote = FakeRemoteDatabase(
            slot=("pgoutput", "logical", "publisher_db", False)
        )
        with patch(
            "scale_dbms.database.connection.init_database", return_value=remote
        ):
            with self.assertRaisesRegex(ValueError, "локальної підписки"):
                self.manager.create_subscription(
                    "sc_calculations_123",
                    "sc_calculations",
                    "publisher",
                    5432,
                    "publisher_db",
                    "replicator",
                    "secret",
                )

        self.assertFalse(
            any("CREATE SUBSCRIPTION" in statement for statement, _ in self.local.statements)
        )

    def test_matching_existing_subscription_and_slot_are_idempotent(self):
        name = "sc_calculations_123"
        publication = "sc_calculations"
        host, port, dbname, user, password = (
            "publisher",
            5432,
            "publisher_db",
            "replicator",
            "secret",
        )
        connection_string = self.manager._escape_connection_string(
            host, port, dbname, user, password
        )
        self.local.subscription = (
            name,
            [publication],
            connection_string,
            True,
        )
        remote = FakeRemoteDatabase(
            slot=("pgoutput", "logical", dbname, False)
        )

        with patch(
            "scale_dbms.database.connection.init_database", return_value=remote
        ):
            self.manager.create_subscription(
                name, publication, host, port, dbname, user, password
            )

        self.assertFalse(
            any("CREATE SUBSCRIPTION" in statement for statement, _ in self.local.statements)
        )

    def test_deferred_subscription_does_not_connect_to_publisher(self):
        with patch(
            "scale_dbms.database.connection.init_database",
            side_effect=AssertionError("deferred setup must not connect remotely"),
        ):
            self.manager.create_subscription(
                "sc_calculations_123",
                "sc_calculations",
                "publisher",
                5432,
                "publisher_db",
                "replicator",
                "secret",
                deferred=True,
            )

        statement = next(
            sql for sql, _ in self.local.statements if "CREATE SUBSCRIPTION" in sql
        )
        self.assertIn("connect = false", statement)
        self.assertIn("create_slot = false", statement)
        self.assertIn("slot_name = 'sc_calculations_123'", statement)

    def test_existing_unowned_deferred_subscription_is_not_replaced(self):
        self.local.subscription = (
            "another_slot",
            ["sc_calculations"],
            "host=other dbname=other",
            False,
        )
        with self.assertRaisesRegex(ValueError, "вже існує"):
            self.manager.create_subscription(
                "sc_calculations_123",
                "sc_calculations",
                "publisher",
                5432,
                "publisher_db",
                "replicator",
                "secret",
                deferred=True,
            )
        self.assertFalse(
            any("CREATE SUBSCRIPTION" in statement for statement, _ in self.local.statements)
        )

    def test_active_creation_activates_a_matching_deferred_subscription(self):
        name = "sc_calculations_123"
        publication = "sc_calculations"
        host, port, dbname, user, password = (
            "publisher",
            5432,
            "publisher_db",
            "replicator",
            "secret",
        )
        conninfo = self.manager._escape_connection_string(
            host, port, dbname, user, password
        )
        self.local.subscription = (name, [publication], conninfo, False)
        remote = FakeRemoteDatabase(
            slot=("pgoutput", "logical", dbname, False)
        )

        with patch(
            "scale_dbms.database.connection.init_database",
            return_value=remote,
        ):
            self.manager.create_subscription(
                name, publication, host, port, dbname, user, password
            )

        self.assertTrue(
            any("ALTER SUBSCRIPTION" in statement and "ENABLE" in statement
                for statement, _ in self.local.statements)
        )
        self.assertTrue(
            any("REFRESH PUBLICATION" in statement
                for statement, _ in self.local.statements)
        )

    def test_publisher_activates_matching_remote_deferred_subscription(self):
        publisher_host, publisher_port, publisher_dbname = (
            "192.0.2.10",
            5432,
            "local_db",
        )
        subscriber_host, subscriber_port, subscriber_dbname = (
            "198.51.100.20",
            5433,
            "registrator_db",
        )
        user, password = (
            "replicator",
            "secret",
        )
        name = self.manager._subscription_name(
            "sc_calculations_delete",
            publisher_host,
            publisher_port,
            publisher_dbname,
            subscriber_host,
            subscriber_port,
            subscriber_dbname,
        )
        conninfo = self.manager._escape_connection_string(
            publisher_host,
            publisher_port,
            publisher_dbname,
            user,
            password,
        )
        subscriber = FakeRemoteDatabase(
            database=subscriber_dbname
        )
        subscription = (
            name,
            name,
            ["sc_calculations_delete"],
            conninfo,
            False,
        )

        def execute_subscriber_sql(statement, params=None):
            subscriber.statements.append((statement, params))
            if "FROM pg_subscription" in statement:
                return FakeCursor([subscription])
            return FakeCursor()

        subscriber.execute_sql = execute_subscriber_sql
        self.local.database = publisher_dbname
        with patch(
            "scale_dbms.database.connection.init_database",
            return_value=subscriber,
        ) as init_subscriber:
            activated = self.manager.activate_remote_subscriptions(
                subscriber_host=subscriber_host,
                subscriber_port=subscriber_port,
                subscriber_dbname=subscriber_dbname,
                subscriber_user="replicator",
                subscriber_password="secret",
                expected_publications=["sc_calculations_delete"],
                copy_data=True,
                publisher_host=publisher_host,
            )

        self.assertEqual(activated, [name])
        self.assertEqual(
            init_subscriber.call_args.args[0].connect_timeout,
            PUBLISHER_CONNECT_TIMEOUT,
        )
        self.assertTrue(
            any(
                "pg_create_logical_replication_slot" in statement
                for statement, _ in self.local.statements
            )
        )
        self.assertTrue(
            any(
                "ALTER SUBSCRIPTION" in statement and "ENABLE" in statement
                for statement, _ in subscriber.statements
            )
        )
        self.assertTrue(
            any(
                "REFRESH PUBLICATION" in statement
                and "copy_data = true" in statement
                for statement, _ in subscriber.statements
            )
        )
        self.assertFalse(
            any("CREATE SUBSCRIPTION" in statement for statement, _ in subscriber.statements)
        )

    def test_remote_activation_does_not_create_missing_subscription(self):
        remote = FakeRemoteDatabase(database="registrator_db")
        self.local.database = "local_db"
        with patch(
            "scale_dbms.database.connection.init_database",
            return_value=remote,
        ):
            result = self.manager.activate_remote_subscriptions(
                subscriber_host="registrator.example",
                subscriber_port=5432,
                subscriber_dbname="registrator_db",
                subscriber_user="replicator",
                subscriber_password="secret",
                expected_publications=["sc_calculations_delete"],
                publisher_host="server.example",
            )
        self.assertEqual(result, [])
        self.assertFalse(
            any("CREATE SUBSCRIPTION" in sql for sql, _ in remote.statements)
        )

    def test_delete_subscription_falls_back_only_for_network_or_missing_slot(self):
        class NetworkFailureDatabase(FakeDatabase):
            drop_attempts = 0

            def execute_sql(self, statement, params=None):
                if statement.startswith("DROP SUBSCRIPTION"):
                    self.statements.append((statement, params))
                    self.drop_attempts += 1
                    if self.drop_attempts == 1:
                        raise RuntimeError("connection refused")
                return super().execute_sql(statement, params)

        database = NetworkFailureDatabase(
            subscription=(
                "scale_sub",
                ["sc_status"],
                "host=publisher connect_timeout=30",
                False,
            )
        )
        manager = SchemaManager(database)
        manager._quote_ident = lambda name: f'"{name}"'

        used_fallback = manager.delete_subscription("scale_sub")

        self.assertTrue(used_fallback)
        statements = [sql for sql, _ in database.statements]
        self.assertIn('ALTER SUBSCRIPTION "scale_sub" DISABLE;', statements)
        self.assertIn(
            'ALTER SUBSCRIPTION "scale_sub" SET (slot_name = NONE);',
            statements,
        )
        self.assertIn('DROP SUBSCRIPTION "scale_sub";', statements)
        bounded_connections = [
            params[0]
            for sql, params in database.statements
            if "CONNECTION %s" in sql and params
        ]
        self.assertTrue(bounded_connections)
        self.assertIn("connect_timeout=5", bounded_connections[0])

    def test_drop_subscription_treats_sqlstate_08_as_network_failure(self):
        class LocalizedPublisherConnectionFailure(Exception):
            pgcode = "08006"

        class PublisherUnavailableDatabase(FakeDatabase):
            drop_attempts = 0

            def execute_sql(self, statement, params=None):
                if statement.startswith("DROP SUBSCRIPTION"):
                    self.statements.append((statement, params))
                    self.drop_attempts += 1
                    if self.drop_attempts == 1:
                        raise LocalizedPublisherConnectionFailure(
                            "could not connect to publisher: timeout перекладено"
                        )
                return super().execute_sql(statement, params)

        database = PublisherUnavailableDatabase(
            subscription=(
                "scale_sub",
                ["sc_status"],
                "host=publisher",
                False,
            )
        )
        manager = SchemaManager(database)
        manager._quote_ident = lambda name: f'"{name}"'

        used_fallback = manager.delete_subscription("scale_sub")

        self.assertTrue(used_fallback)
        self.assertTrue(
            any("ALTER SUBSCRIPTION" in sql for sql, _ in database.statements)
        )

    def test_group_delete_detaches_local_subscription_without_remote_attempt(self):
        database = FakeDatabase(
            subscription=(
                "scale_sub",
                ["sc_status"],
                "host=publisher connect_timeout=30",
                False,
            )
        )
        manager = SchemaManager(database)
        manager._quote_ident = lambda name: f'"{name}"'

        deferred = manager.delete_subscription(
            "scale_sub",
            drop_remote_slot=False,
        )

        self.assertTrue(deferred)
        statements = [sql for sql, _ in database.statements]
        self.assertIn('ALTER SUBSCRIPTION "scale_sub" DISABLE;', statements)
        self.assertIn(
            'ALTER SUBSCRIPTION "scale_sub" SET (slot_name = NONE);',
            statements,
        )
        self.assertIn('DROP SUBSCRIPTION "scale_sub";', statements)
        self.assertFalse(any("CONNECTION %s" in sql for sql in statements))

    def test_delete_subscription_does_not_fallback_for_authentication_errors(self):
        class AuthenticationError(RuntimeError):
            pgcode = "28P01"

        class AuthenticationFailureDatabase(FakeDatabase):
            def execute_sql(self, statement, params=None):
                if statement.startswith("DROP SUBSCRIPTION"):
                    self.statements.append((statement, params))
                    raise AuthenticationError("password authentication failed")
                return super().execute_sql(statement, params)

        database = AuthenticationFailureDatabase(
            subscription=(
                "scale_sub",
                ["sc_status"],
                "host=publisher connect_timeout=30",
                False,
            )
        )
        manager = SchemaManager(database)
        manager._quote_ident = lambda name: f'"{name}"'

        with self.assertRaisesRegex(RuntimeError, "password authentication failed"):
            manager.delete_subscription("scale_sub")

        self.assertFalse(
            any("DISABLE" in sql for sql, _ in database.statements)
        )
        connection_updates = [
            params[0]
            for sql, params in database.statements
            if "CONNECTION %s" in sql and params
        ]
        self.assertEqual(len(connection_updates), 2)
        self.assertIn("connect_timeout=5", connection_updates[0])
        self.assertEqual(
            connection_updates[1],
            "host=publisher connect_timeout=30",
        )

    def test_delete_all_subscriptions_scopes_catalog_query_to_current_database(self):
        self.local.subscription = None

        report = self.manager.delete_all_subscriptions()

        self.assertEqual(report["deleted"], [])
        self.assertEqual(report["errors"], [])
        subscription_query = next(
            sql
            for sql, _ in self.local.statements
            if "FROM pg_subscription" in sql
        )
        self.assertIn("subdbid", subscription_query)
        self.assertIn("current_database()", subscription_query)


if __name__ == "__main__":
    unittest.main()
