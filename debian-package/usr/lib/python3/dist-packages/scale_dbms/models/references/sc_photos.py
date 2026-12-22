from peewee import *
from playhouse.postgres_ext import DateTimeTZField
from scale_dbms.models.base_model import BaseModel
from scale_dbms.models.references.sc_scales import ScScales

class ScPhotos(BaseModel):
    scale = ForeignKeyField(ScScales, backref='photos', column_name='scale')
    ip = CharField()
    photo_timestamp = DateTimeTZField()
    data = BlobField()

    class Meta:
        primary_key = CompositeKey('scale', 'ip', 'photo_timestamp')