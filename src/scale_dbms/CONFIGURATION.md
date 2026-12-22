# Конфігурація та підключення

`scale-dbms` — бібліотека доступу до PostgreSQL через Peewee. Вона **не читає**
INI-файли, `/etc/default/*`, не знає назв пакетів і не зберігає паролі.
Конфігураційними файлами керує застосунок-клієнт, зокрема `scale-database`.

## Узгоджений формат конфігурації scale-database

`/etc/scale-database/scale-database.conf`:

```ini
[postgresql]
host = localhost
port = 5432
user = scale_admin

[system]
timezone = Europe/Kyiv
locale = uk_UA.UTF-8
```

`/etc/scale-database/credentials.conf`:

```ini
[postgresql]
password = replace-with-admin-password
```

Рекомендовані права: каталог `/etc/scale-database` — `0700`, файл
`credentials.conf` — `0600`. Файл із секретом має створювати й обслуговувати
`scale-database`, а не `scale-dbms`. Не передавати пароль у аргументах командного
рядка та не записувати його в журнали.

## Передавання параметрів у scale-dbms

Застосунок читає обидва файли через стандартний `configparser` і передає
бібліотеці готовий об'єкт. Наприклад:

```python
from configparser import ConfigParser
from scale_dbms.database import DatabaseConnectionConfig, init_database

settings = ConfigParser(interpolation=None)
settings.read('/etc/scale-database/scale-database.conf')
secrets = ConfigParser(interpolation=None)
secrets.read('/etc/scale-database/credentials.conf')

connection_config = DatabaseConnectionConfig(
    database='назва_бази',
    user=settings['postgresql']['user'],
    password=secrets['postgresql']['password'],
    host=settings['postgresql'].get('host', 'localhost'),
    port=settings['postgresql'].getint('port', fallback=5432),
)

database = init_database(connection_config)
try:
    database.connect()
    # робота з базою
finally:
    if not database.is_closed():
        database.close()
```

`database` передається окремо, оскільки одна адміністративна конфігурація
використовується для підключення до різних локальних баз. Для віддаленої БД
використовується той самий клас із відповідними `host`, `port`, `database`,
`user` та `password`.

## Межі відповідальності

- `scale-database`: читання конфігурації, зберігання секретів, адміністрування
  PostgreSQL, керування кластерами, `pg_hba.conf`, `listen_addresses` та
  системними службами.
- `scale-dbms`: Peewee-моделі, робота зі схемою, публікаціями, підписками,
  replication slots та іншими об'єктами бази даних.
- Тип бази (`server` або `registrator`) визначається з самої БД через
  `SchemaInfo.get_scaledb_type()`, а не з конфігураційного файла.

`SchemaManager.register_node()` і `unregister_node()` керують підписками
логічної реплікації. Вони не змінюють `pg_hba.conf` і не налаштовують мережевий
доступ: це має зробити `scale-database` до створення підписок і після їх
видалення відповідно.
