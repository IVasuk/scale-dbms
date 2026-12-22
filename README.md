# scale-dbms

`scale-dbms` — Python-бібліотека для SCALE PostgreSQL-схем на Peewee.
Пакет містить моделі бази даних, PostgreSQL SchemaManager, логічну реплікацію,
реплікаційні slots і core-функції для вагових точок.

> Поточний статус: staging. Перед production-встановленням потрібні
> інтеграційні перевірки на реальних серверах PostgreSQL та Ubuntu.

## Основні можливості

- Peewee-моделі `sc_scales`, `sc_scale_indications`, `sc_connections`,
  `sc_cameras`;
- створення, оновлення та видалення вагових точок;
- атомарне створення показників і пов’язаних записів;
- керування PostgreSQL-публікаціями та логічними підписками;
- deterministic names для підписок і slots;
- перевірка SQLSTATE/network/HBA-помилок;
- безпечні локальні двоетапні видалення підписок;
- підтримка відкладених підписок і reverse slots.

## Встановлення

Для користувачів Debian/Ubuntu:

```bash
sudo apt install ./scale-dbms_1.0.68_all.deb
```

Пакет встановлює модулі у:

```text
/usr/lib/python3/dist-packages/scale_dbms
```

Для Python-клієнтів імпортуйте готові core-функції:

```python
from scale_dbms.database import DatabaseConnectionConfig, init_database
from scale_dbms.schema.schema_manager import SchemaManager

config = DatabaseConnectionConfig(
    database="serv1",
    user="scale",
    password="secret",
    host="127.0.0.1",
    port=5432,
)

database = init_database(config)
database.connect()
try:
    manager = SchemaManager(database)
finally:
    if not database.is_closed():
        database.close()
```

Не передавайте пароль через argv або shell history.

## Межі відповідальності

`scale-dbms` не читає `/etc/scale-database`, не керує debconf і не змінює
`pg_hba.conf` самостійно. Конфігурацією підключення та системними правами має
керувати клієнтський пакет `scale-database`.

Докладна конфігурація:

- `src/scale_dbms/CONFIGURATION.md`
- `src/scale_dbms/service/create_scale.py`
- `src/scale_dbms/service/update_scale.py`
- `src/scale_dbms/service/delete_scale.py`
- `src/scale_dbms/schema/schema_manager.py`

## Тестування

```bash
cd scale-dbms
python3 -m unittest discover -s tests
python3 -m compileall -q src
```

Перед production release додайте integration-тести на реальному PostgreSQL:

1. Підключення до локального кластеру.
2. Створення/видалення SCALE-баз.
3. Додавання обох напрямків підписок.
4. Видалення підписок у дві ітерації.
5. Перевірка active/inactive replication slots.
6. Відмову видавця і відновлення з’єднання.
7. HBA auth/network classification.

## Debian-пакет

Версія Debian-контроля знаходиться в:

```text
debian-package/DEBIAN/control
```

Збірка:

```bash
dpkg-deb --root-owner-group --build debian-package \
  scale-dbms_1.0.68_all.deb
```
