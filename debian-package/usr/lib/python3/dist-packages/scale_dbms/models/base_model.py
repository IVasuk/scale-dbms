from peewee import *
from scale_dbms.database.proxy import database_proxy

class BaseModel(Model):
    class Meta:
        database = database_proxy
        legacy_table_names = False
        only_save_dirty = True
