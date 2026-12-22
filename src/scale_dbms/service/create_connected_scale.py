from scale_dbms.service.create_scale import create_scale
from scale_dbms.service.create_connection import create_connection

def create_connected_scale(db, scale_cfg, connection_cfg):
    with db.atomic():
        scale = create_scale(
            db,
            scale_cfg['name'],
            scale_cfg['model'],
            scale_cfg['basic_indication'],
            scale_cfg['indications'],
        )
        create_connection(
            scale.id,
            connection_cfg['port'],
            connection_cfg['baudrate'],
            connection_cfg['sleep_timeout'],
            connection_cfg['command_timeout'],
        )
    return scale