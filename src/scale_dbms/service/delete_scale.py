from scale_dbms.models.references.sc_scales import ScScales


def delete_scale(scale_id=None, name=None):
    """Delete a scale by UUID or exact name."""
    if scale_id is not None:
        scale = ScScales.select().where(ScScales.id == scale_id).first()
    elif name:
        scale = ScScales.select().where(ScScales.name == name).first()
    else:
        raise ValueError("Потрібно вказати scale_id або name")
    if scale is None:
        return False
    with scale._meta.database.atomic():
        return scale.delete_instance(recursive=True) > 0


def delete_all_scales():
    """Delete all scales and their dependent records."""
    database = ScScales._meta.database
    deleted = 0
    with database.atomic():
        for scale in list(ScScales.select()):
            if scale.delete_instance(recursive=True) > 0:
                deleted += 1
    return deleted
