import secrets
import uuid

_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789"


def new_id() -> str:
    """Return a Runpod-style resource id: 8 characters from [a-z0-9]."""
    return "".join(secrets.choice(_ALPHABET) for _ in range(8))


def new_job_id() -> str:
    """Return a job id in the form Runpod's public docs show: `<uuid4>-u1`."""
    return f"{uuid.uuid4()}-u1"
