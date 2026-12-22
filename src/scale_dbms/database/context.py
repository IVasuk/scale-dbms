from scale_dbms.database.proxy import database_proxy

def atomic():
    def decorator(fn):
        def wrapper(*args, **kwargs):
            with database_proxy.atomic():
                return fn(*args, **kwargs)
        return wrapper
    return decorator