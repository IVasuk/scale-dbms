from peewee import *
from playhouse.postgres_ext import DateTimeTZField
from scale_dbms.models.base_model import BaseModel

class ScScales(BaseModel):
    id = UUIDField(primary_key=True)
    name = CharField(unique=True)
    basic_indication = CharField()
    basic_value = IntegerField()
    last_seen = DateTimeTZField()
    operation = CharField()
    model = CharField()
