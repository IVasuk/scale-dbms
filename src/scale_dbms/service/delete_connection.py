from scale_dbms.models.references.sc_connections import ScConnections

def delete_connection(scale_id):
    """Видаляє запис з'єднання для вказаної вагової точки."""
    return ScConnections.delete().where(ScConnections.scale == scale_id).execute()
