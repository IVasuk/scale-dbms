"""Оновлення існуючої вагової точки через ORM."""
from scale_dbms.models.references.sc_scales import ScScales
from scale_dbms.models.references.sc_connections import ScConnections
from scale_dbms.models.references.sc_scale_indications import ScScaleIndications
from scale_dbms.models.references.sc_cameras import ScCameras
from scale_dbms.service.create_camera import create_camera
from scale_dbms.service.create_camera import validate_camera_config
from scale_dbms.service.create_connection import create_connection
from scale_dbms.service.create_connection import validate_connection_config
from scale_dbms.schema.schema_info import SchemaInfo


def update_scale(db, scale_id, scale_cfg, connection_cfg, camera_cfg=None):
    """
    Оновлює існуючу вагову точку через ORM, без видалення.
    
    Args:
        db: підключена база даних
        scale_id: UUID існуючої вагової точки
        scale_cfg: словник з ключами 'name', 'model', 'basic_indication', 'indications'
        connection_cfg: словник з ключами 'port', 'baudrate', 'sleep_timeout', 'command_timeout'
        camera_cfg: словник з ключами 'ip', 'user', 'password', 'model', 'read_timeout' або None
    
    Returns:
        Оновлений об'єкт ScScales або None, якщо точка не знайдена
    """
    schema_info = SchemaInfo(db)
    if scale_cfg['model'] not in schema_info.get_sc_models():
        raise ValueError(
            f"Невідома модель вагопроцесора: {scale_cfg['model']}"
        )
    indications = tuple(dict.fromkeys(scale_cfg.get('indications', [])))
    if not indications:
        raise ValueError("Потрібно вказати хоча б один показник")
    if scale_cfg['basic_indication'] not in indications:
        raise ValueError("Базовий показник має входити до списку показників")
    if len(str(scale_cfg['name']).strip()) > 160:
        raise ValueError("Назва вагової точки не може перевищувати 160 символів")
    available_indications = schema_info.get_sc_indications()
    unknown = [
        indication
        for indication in indications
        if indication not in available_indications
    ]
    if unknown:
        raise ValueError(f"Невідомий показник: {unknown[0]}")
    if camera_cfg is not None:
        validate_camera_config(
            camera_cfg['ip'],
            camera_cfg['user'],
            camera_cfg['password'],
            camera_cfg['read_timeout'],
            camera_cfg['model'],
            schema_info.get_sc_camera_models(),
        )

    with db.atomic():
        existing_scale = ScScales.select().where(ScScales.id == scale_id).first()
        if existing_scale is None:
            return None

        duplicate = (
            ScScales.select()
            .where(
                (ScScales.name == scale_cfg['name'])
                & (ScScales.id != scale_id)
            )
            .first()
        )
        if duplicate is not None:
            raise ValueError(
                f"Вагова точка з назвою {scale_cfg['name']!r} вже існує"
            )

        existing_scale.name = scale_cfg['name']
        existing_scale.model = scale_cfg['model']
        existing_scale.basic_indication = scale_cfg['basic_indication']
        existing_scale.save()

        if connection_cfg is not None:
            validate_connection_config(
                connection_cfg['port'],
                connection_cfg['baudrate'],
                connection_cfg['sleep_timeout'],
                connection_cfg['command_timeout'],
            )
            existing_conn = (
                ScConnections.select()
                .where(ScConnections.scale == scale_id)
                .first()
            )
            if existing_conn is not None:
                existing_conn.port = str(connection_cfg['port']).strip()
                existing_conn.baudrate = int(connection_cfg['baudrate'])
                existing_conn.sleep_timeout = float(connection_cfg['sleep_timeout'])
                existing_conn.command_timeout = float(connection_cfg['command_timeout'])
                existing_conn.save()
            else:
                create_connection(
                    scale_id=scale_id,
                    port=connection_cfg['port'],
                    baudrate=connection_cfg['baudrate'],
                    sleep_timeout=connection_cfg['sleep_timeout'],
                    command_timeout=connection_cfg['command_timeout'],
                )

        for indication in indications:
            (
                ScScaleIndications
                .insert(
                    scale=scale_id,
                    indication=indication,
                )
                .on_conflict_ignore()
                .execute()
            )
        (
            ScScaleIndications
            .delete()
            .where(
                (ScScaleIndications.scale == scale_id)
                & (ScScaleIndications.indication.not_in(indications))
            )
            .execute()
        )

        if camera_cfg is not None:
            camera_ip = str(camera_cfg['ip']).strip()
            existing_camera = (
                ScCameras.select()
                .where(
                    (ScCameras.scale == scale_id)
                    & (ScCameras.ip == camera_ip)
                )
                .first()
            )
            if existing_camera is not None:
                existing_camera.user = camera_cfg['user']
                existing_camera.password = camera_cfg['password']
                existing_camera.read_timeout = float(camera_cfg['read_timeout'])
                existing_camera.model = camera_cfg['model']
                existing_camera.save()
            else:
                ScCameras.delete().where(
                    ScCameras.scale == scale_id
                ).execute()
                create_camera(
                    db,
                    scale_id,
                    camera_cfg['model'],
                    camera_ip,
                    camera_cfg['user'],
                    camera_cfg['password'],
                    camera_cfg['read_timeout'],
                )
        else:
            ScCameras.delete().where(
                ScCameras.scale == scale_id
            ).execute()

    return existing_scale
