import unittest
from scale_dbms.database.config import DatabaseConnectionConfig


class DatabaseConnectionConfigTests(unittest.TestCase):
    def test_defaults(self):
        cfg = DatabaseConnectionConfig("db", "admin", "secret")
        self.assertEqual(cfg.host, "localhost")
        self.assertEqual(cfg.port, 5432)

    def test_port_is_normalized(self):
        cfg = DatabaseConnectionConfig("db", "admin", "secret", port="5544")
        self.assertEqual(cfg.port, 5544)

    def test_connect_timeout_is_normalized_and_validated(self):
        cfg = DatabaseConnectionConfig(
            "db", "admin", "secret", connect_timeout="5"
        )
        self.assertEqual(cfg.connect_timeout, 5)
        with self.assertRaises(ValueError):
            DatabaseConnectionConfig(
                "db", "admin", "secret", connect_timeout=0
            )

    def test_empty_password_is_rejected(self):
        with self.assertRaises(ValueError):
            DatabaseConnectionConfig("db", "admin", "")

    def test_invalid_port_is_rejected(self):
        with self.assertRaises(ValueError):
            DatabaseConnectionConfig("db", "admin", "secret", port=70000)

    def test_mapping_requires_password(self):
        with self.assertRaises(ValueError):
            DatabaseConnectionConfig.from_mapping({"database": "db", "user": "admin"})


if __name__ == "__main__":
    unittest.main()
