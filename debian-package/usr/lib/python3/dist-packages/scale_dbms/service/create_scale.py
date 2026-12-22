from scale_dbms.schema.schema_info import SchemaInfo
from scale_dbms.models.references.sc_scales import ScScales
from scale_dbms.models.references.sc_scale_indications import ScScaleIndications


def create_scale(db, name, model, basic_indication, indications):
    """Create a scale and its indication records atomically."""
    name = str(name).strip()
    if len(name) > 160:
        raise ValueError("Назва вагової точки не може перевищувати 160 символів")
    if not name:
        raise ValueError("Назва вагової точки не може бути порожньою")
    indications = tuple(dict.fromkeys(indications or ()))
    if not indications:
        raise ValueError("Потрібно вказати хоча б один показник")
    if basic_indication not in indications:
        raise ValueError("Базовий показник має входити до списку показників")

    schema_info = SchemaInfo(db)
    scale_models = schema_info.get_sc_models()
    if model not in scale_models:
        raise ValueError(f"Невідома модель вагопроцесора: {model}")

    available_indications = schema_info.get_sc_indications()
    unknown = [item for item in indications if item not in available_indications]
    if unknown:
        raise ValueError(f"Невідомий показник: {unknown[0]}")

    with db.atomic():
        if ScScales.select().where(ScScales.name == name).exists():
            raise ValueError(f"Вагова точка {name!r} вже існує")
        scale = ScScales.create(
            name=name,
            model=model,
            basic_indication=basic_indication,
        )
        for indication in indications:
            ScScaleIndications.create(
                scale=scale.id,
                indication=indication,
            )
    return scale