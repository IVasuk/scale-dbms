from peewee import *
from playhouse.postgres_ext import DateTimeTZField
from scale_dbms.models.base_model import BaseModel
from scale_dbms.models.references.sc_scales import ScScales

class ScCalculations(BaseModel):
    scale = ForeignKeyField(ScScales, backref='calculations', column_name='scale')
    begin_timestamp = DateTimeTZField()
    end_timestamp = DateTimeTZField()
    indication = CharField()
    delta = IntegerField()
    rest = IntegerField()
    operation = CharField()

    class Meta:
        primary_key = CompositeKey('scale', 'end_timestamp', 'indication')
