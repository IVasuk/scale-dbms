from peewee import *
from playhouse.postgres_ext import DateTimeTZField
from scale_dbms.models.base_model import BaseModel
from scale_dbms.models.references.sc_scales import ScScales

class ScCameras(BaseModel):
    scale = ForeignKeyField(ScScales, backref='cameras', column_name='scale',)
    ip = CharField()
    user = CharField()
    password = CharField()
    read_timeout = FloatField()
    model = CharField()

    class Meta:
        primary_key = CompositeKey('scale', 'ip')
