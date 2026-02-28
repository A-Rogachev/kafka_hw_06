json_schema_str = """
{
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "UserEvent",
    "type": "object",
    "properties": {
        "user_id": {"type": "string"},
        "event_type": {"type": "string", "enum": ["LOGIN", "LOGOUT", "PURCHASE", "VIEW"]},
        "timestamp": {"type": "integer"},
        "metadata": {
        "type": ["object", "null"],
        "additionalProperties": {"type": "string"}
        }
    },
    "required": ["user_id", "event_type", "timestamp"]
}
"""
