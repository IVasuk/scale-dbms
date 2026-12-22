from scale_dbms.schema.schema_info import SchemaInfo
from scale_dbms.models.references.sc_cameras import ScCameras
import ipaddress


def validate_camera_config(ip, user, password, read_timeout, model, available_models=None):
    ip = str(ip).strip()
    user = str(user).strip()
    password = str(password)
    try:
        ipaddress.ip_address(ip)
    except ValueError as error:
        raise ValueError(f"Некоректна IP-адреса камери: {ip}") from error
    if not user:
        raise ValueError("Користувач камери не може бути порожнім")
    if not password:
        raise ValueError("Пароль камери не може бути порожнім")
    try:
        read_timeout = float(read_timeout)
    except (TypeError, ValueError) as error:
        raise ValueError("Таймаут камери має бути числом") from error
    if read_timeout < 0:
        raise ValueError("Таймаут камери не може бути від'ємним")
    if available_models is not None and model not in available_models:
        raise ValueError(f"Невідома модель камери: {model}")
    return ip, user, password, read_timeout

def create_camera(db, scale_id, model, ip, user, password, read_timeout = 5.0):
    schema_info = SchemaInfo(db)

    scale_camera_models = schema_info.get_sc_camera_models()

    ip, user, password, read_timeout = validate_camera_config(
        ip,
        user,
        password,
        read_timeout,
        model,
        scale_camera_models,
    )

    camera = ScCameras.create(
        scale=scale_id,
        ip=ip,
        user=user,
        password=password,
        read_timeout=read_timeout,
        model=model,
    )

    return camera