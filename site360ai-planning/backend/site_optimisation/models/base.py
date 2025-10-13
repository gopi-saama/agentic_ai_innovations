from pydantic import BaseModel, Field, ConfigDict
from pydantic.alias_generators import to_camel


class AliasModel(BaseModel):
    """A base model that uses camelCase aliases for its fields."""
    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,  # Allows population by both alias and field name
        arbitrary_types_allowed=True
    )
