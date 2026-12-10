import os


def get_boolean_env_variable(key: str, default: bool = False) -> bool:
    value = os.environ.get(key)  # noqa: TID251  # not yet behind an EnvVar
    if value is None:
        return default
    elif value.lower() in ("true", "1"):
        return True
    else:
        return False
