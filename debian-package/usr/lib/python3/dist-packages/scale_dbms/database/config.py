"""Typed PostgreSQL connection settings for scale-dbms.

The caller owns configuration-file loading and secret management.  This keeps
scale-dbms independent from Debian package names and filesystem layout.
"""
from dataclasses import dataclass
from typing import Mapping, Any


@dataclass(frozen=True, slots=True)
class DatabaseConnectionConfig:
    database: str
    user: str
    password: str
    host: str = "localhost"
    port: int = 5432
    connect_timeout: int | None = None

    def __post_init__(self) -> None:
        for name in ("database", "user", "host"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Параметр підключення '{name}' не може бути порожнім")
        if not isinstance(self.password, str) or not self.password:
            raise ValueError("Пароль PostgreSQL має бути непорожнім рядком")
        if isinstance(self.port, bool):
            raise ValueError("Порт PostgreSQL має бути цілим числом")
        try:
            port = int(self.port)
        except (TypeError, ValueError) as exc:
            raise ValueError("Порт PostgreSQL має бути числом") from exc
        if str(self.port).strip() not in (str(port), f"+{port}"):
            raise ValueError("Порт PostgreSQL має бути цілим числом")
        if not 1 <= port <= 65535:
            raise ValueError("Порт PostgreSQL має бути в діапазоні 1..65535")
        object.__setattr__(self, "port", port)
        if self.connect_timeout is not None:
            if isinstance(self.connect_timeout, bool):
                raise ValueError("Таймаут підключення має бути цілим числом")
            try:
                timeout = int(self.connect_timeout)
            except (TypeError, ValueError) as exc:
                raise ValueError("Таймаут підключення має бути цілим числом") from exc
            if timeout < 1 or str(self.connect_timeout).strip() != str(timeout):
                raise ValueError("Таймаут підключення має бути додатним цілим числом")
            object.__setattr__(self, "connect_timeout", timeout)

    @classmethod
    def from_mapping(cls, values: Mapping[str, Any]) -> "DatabaseConnectionConfig":
        """Створює конфігурацію з mapping із ключами database/user/password/host/port."""
        if not isinstance(values, Mapping):
            raise TypeError("values має бути mapping-об'єктом")
        try:
            return cls(
                database=values["database"],
                user=values["user"],
                password=values["password"],
                host=values.get("host", "localhost"),
                port=values.get("port", 5432),
                connect_timeout=values.get("connect_timeout"),
            )
        except KeyError as exc:
            raise ValueError(f"Відсутній обов'язковий параметр: {exc.args[0]}") from exc
