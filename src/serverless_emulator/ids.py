import secrets

_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789"


def new_id() -> str:
    """Return a Runpod-style resource id: 8 characters from [a-z0-9]."""
    return "".join(secrets.choice(_ALPHABET) for _ in range(8))
