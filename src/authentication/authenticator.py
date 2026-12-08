import json
from enum import Enum
from pathlib import Path


class Role(Enum):
    CLIENT = "client"
    ADMIN = "admin"


class Service(Enum):
    INFO = "info"
    EXECUTION = "execution"
    RISK_LIMITS = "risk_limits"


class Authenticator:
    """Validate credentials against user data loaded once at startup."""

    def __init__(self, data_file_path: str | Path | None = None) -> None:
        self._credentials: dict[
            tuple[Role, str], tuple[str, tuple[Service, ...]]
        ] = {(Role.ADMIN, "admin"): ("password", ())}

        if data_file_path is None:
            return

        with Path(data_file_path).open(encoding="utf-8") as data_file:
            data = json.load(data_file)

        self._credentials.update({
            (Role.CLIENT, user["username"]): (
                user["password"],
                tuple(Service(service) for service in user["services"]),
            )
            for user in data["users"]
        })

    def authenticate(
        self, username: str, password: str, role: Role
    ) -> tuple[bool, list[Service]]:
        """Return success and purchased services; failures return (False, []).

        The server endpoint chooses the role. Admin success returns (True, [])
        because administrators do not have purchased client services.
        """
        credentials = self._credentials.get((role, username))
        if credentials is None or credentials[0] != password:
            return False, []

        return True, list(credentials[1])
