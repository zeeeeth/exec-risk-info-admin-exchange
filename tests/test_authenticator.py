import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from authentication.authenticator import Authenticator, Role, Service


class TestAdminAuthenticator(TestCase):
    def test_admin_authentication_does_not_open_a_user_data_file(self) -> None:
        with patch("authentication.authenticator.Path.open") as open_file:
            authenticator = Authenticator()
            self.assertEqual(
                authenticator.authenticate("admin", "password", Role.ADMIN),
                (True, []),
            )
            open_file.assert_not_called()

    def test_admin_only_authenticator_rejects_other_credentials(self) -> None:
        authenticator = Authenticator()
        for username, password, role in (
            ("admin", "wrong", Role.ADMIN),
            ("unknown", "password", Role.ADMIN),
            ("admin", "password", Role.CLIENT),
        ):
            with self.subTest(username=username, password=password, role=role):
                self.assertEqual(
                    authenticator.authenticate(username, password, role),
                    (False, []),
                )


class TestAuthenticator(TestCase):
    def setUp(self) -> None:
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.data_file = Path(directory.name) / "users.json"
        self.data_file.write_text(
            json.dumps({
                "users": [
                    {
                        "username": "trader",
                        "password": "secret",
                        "full_name": "Test Trader",
                        "services": ["info", "execution", "risk_limits"],
                    },
                    {
                        "username": "viewer",
                        "password": "viewer-secret",
                        "full_name": "Test Viewer",
                        "services": ["info"],
                    },
                    {
                        "username": "unsubscribed",
                        "password": "secret",
                        "full_name": "Unsubscribed User",
                        "services": [],
                    },
                    {
                        "username": "admin",
                        "password": "client-secret",
                        "full_name": "Client Named Admin",
                        "services": ["info"],
                    },
                ]
            }),
            encoding="utf-8",
        )
        self.authenticator = Authenticator(self.data_file)

    def test_returns_purchased_services_as_enums(self) -> None:
        self.assertEqual(
            self.authenticator.authenticate("trader", "secret", Role.CLIENT),
            (True, [Service.INFO, Service.EXECUTION, Service.RISK_LIMITS]),
        )
        self.assertEqual(
            self.authenticator.authenticate("viewer", "viewer-secret", Role.CLIENT),
            (True, [Service.INFO]),
        )

    def test_invalid_credentials_return_no_services(self) -> None:
        for username, password in (
            ("trader", "wrong"), ("unknown", "secret"), ("", ""),
        ):
            with self.subTest(username=username):
                self.assertEqual(
                    self.authenticator.authenticate(username, password, Role.CLIENT),
                    (False, []),
                )

    def test_admin_and_client_credentials_are_isolated(self) -> None:
        for username, password, role, expected in (
            ("admin", "password", Role.ADMIN, (True, [])),
            ("admin", "wrong", Role.ADMIN, (False, [])),
            ("admin", "password", Role.CLIENT, (False, [])),
            ("admin", "client-secret", Role.CLIENT, (True, [Service.INFO])),
            ("admin", "client-secret", Role.ADMIN, (False, [])),
            ("trader", "secret", Role.ADMIN, (False, [])),
        ):
            with self.subTest(username=username, password=password, role=role):
                self.assertEqual(
                    self.authenticator.authenticate(username, password, role), expected,
                )

    def test_client_without_services_can_authenticate(self) -> None:
        self.assertEqual(
            self.authenticator.authenticate("unsubscribed", "secret", Role.CLIENT),
            (True, []),
        )

    def test_credentials_are_loaded_once(self) -> None:
        self.data_file.unlink()
        self.assertEqual(
            self.authenticator.authenticate("viewer", "viewer-secret", Role.CLIENT),
            (True, [Service.INFO]),
        )
