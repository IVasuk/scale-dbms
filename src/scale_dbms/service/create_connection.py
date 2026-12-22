from scale_dbms.models.references.sc_connections import ScConnections

def validate_connection_config(port, baudrate, sleep_timeout, command_timeout):
    try:
        baudrate = int(baudrate)
    except (TypeError, ValueError) as error:
        raise ValueError("Швидкість порту має бути цілим числом") from error
    try:
        sleep_timeout = float(sleep_timeout)
        command_timeout = float(command_timeout)
    except (TypeError, ValueError) as error:
        raise ValueError("Таймаути порту мають бути числами") from error
    if baudrate < 1:
        raise ValueError("Швидкість порту має бути додатним цілим числом")
    if sleep_timeout < 0:
        raise ValueError("Таймаут сну порту не може бути від'ємним")
    if command_timeout < 0:
        raise ValueError("Таймаут команди порту не може бути від'ємним")
    port = str(port).strip()
    if not port:
        raise ValueError("Порт з'єднання не може бути порожнім")
    return port, baudrate, sleep_timeout, command_timeout


def create_connection(scale_id, port, baudrate, sleep_timeout, command_timeout):
    port, baudrate, sleep_timeout, command_timeout = validate_connection_config(
        port,
        baudrate,
        sleep_timeout,
        command_timeout,
    )
    return ScConnections.create(
        scale=scale_id,
        port=port,
        baudrate=baudrate,
        sleep_timeout=sleep_timeout,
        command_timeout=command_timeout,
    )