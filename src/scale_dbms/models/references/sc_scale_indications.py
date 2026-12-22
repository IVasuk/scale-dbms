from peewee import *
from playhouse.postgres_ext import DateTimeTZField
from scale_dbms.models.base_model import BaseModel
from scale_dbms.models.references.sc_scales import ScScales

class ScScaleIndications(BaseModel):
    scale = ForeignKeyField(ScScales, backref='indications', column_name='scale')
    indication = CharField()
    value = IntegerField()
    value_timestamp = DateTimeTZField()
    stab_value = IntegerField()
    stab_timestamp = DateTimeTZField()

    class Meta:
        primary_key = CompositeKey('scale', 'indication')
