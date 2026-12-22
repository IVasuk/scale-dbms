from peewee import *
from playhouse.postgres_ext import DateTimeTZField
from scale_dbms.models.base_model import BaseModel
from scale_dbms.models.references.sc_scales import ScScales

class ScConnections(BaseModel):
    scale = ForeignKeyField(ScScales, backref='connections', column_name='scale', primary_key=True)
    port = CharField()
    baudrate = IntegerField()
    sleep_timeout = FloatField()
    command_timeout = FloatField()
