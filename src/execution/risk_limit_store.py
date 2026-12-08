"""Atomic persistence of limit configuration in the supplied user data file."""

from dataclasses import asdict
import json
import os
from pathlib import Path
import tempfile

from execution.risk_manager import AMOUNT_SCALE, InstrumentLimits, RollingLimit, UserLimits


class RiskLimitStore:
    def __init__(self, data_file_path: str | Path) -> None:
        self.path = Path(data_file_path)

    def _read_document(self) -> dict:
        with self.path.open(encoding="utf-8") as stream:
            document = json.load(stream)
        if not isinstance(document, dict) or not isinstance(document.get("users"), list):
            raise ValueError("Invalid user data file")
        return document

    @staticmethod
    def _rolling(value: object) -> RollingLimit:
        if not isinstance(value, dict) or set(value) != {"limit", "window_in_seconds"}:
            raise ValueError("Invalid saved rolling limit")
        return RollingLimit(**value)

    def load_all(self) -> tuple[dict[str, UserLimits], dict[tuple[str, str], InstrumentLimits]]:
        document = self._read_document()
        if "risk_limits" not in document:
            return {}, {}
        saved = document["risk_limits"]
        if (not isinstance(saved, dict) or set(saved) != {"version", "amount_scale", "users"}
                or type(saved["version"]) is not int or saved["version"] != 1
                or type(saved["amount_scale"]) is not int or saved["amount_scale"] != AMOUNT_SCALE
                or not isinstance(saved["users"], dict)):
            raise ValueError("Invalid or unsupported saved risk configuration")
        users: dict[str, UserLimits] = {}
        instruments: dict[tuple[str, str], InstrumentLimits] = {}
        for username, settings in saved["users"].items():
            if (not username or not isinstance(settings, dict)
                    or set(settings) != {"user_limits", "instruments"}
                    or not isinstance(settings["instruments"], dict)):
                raise ValueError("Invalid saved user risk settings")
            user = settings["user_limits"]
            if not isinstance(user, dict) or set(user) != {"max_outstanding_quantity", "message_rate_rolling_limit"}:
                raise ValueError("Invalid saved user limits")
            users[username] = UserLimits(user["max_outstanding_quantity"], self._rolling(user["message_rate_rolling_limit"]))
            for symbol, limits in settings["instruments"].items():
                if (not symbol or not isinstance(limits, dict) or set(limits) != {
                    "max_outstanding_quantity", "max_outstanding_amount_units",
                    "order_quantity_rolling_limit", "order_amount_rolling_limit",
                }):
                    raise ValueError("Invalid saved instrument limits")
                instruments[(username, symbol)] = InstrumentLimits(
                    limits["max_outstanding_quantity"], limits["max_outstanding_amount_units"],
                    self._rolling(limits["order_quantity_rolling_limit"]),
                    self._rolling(limits["order_amount_rolling_limit"]),
                )
        return users, instruments

    def save(
        self, user_limits: dict[str, UserLimits],
        instrument_limits: dict[tuple[str, str], InstrumentLimits],
    ) -> None:
        document = self._read_document()  # Preserve credentials and unrelated current fields.
        users = {}
        for username in set(user_limits) | {owner for owner, _ in instrument_limits}:
            users[username] = {
                "user_limits": asdict(user_limits.get(username, UserLimits())),
                "instruments": {symbol: asdict(limits)
                                for (owner, symbol), limits in instrument_limits.items() if owner == username},
            }
        document["risk_limits"] = {"version": 1, "amount_scale": AMOUNT_SCALE, "users": users}
        temporary: str | None = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.path.parent,
                                             prefix=".risk-", suffix=".json", delete=False) as stream:
                temporary = stream.name
                json.dump(document, stream, indent=2, allow_nan=False)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
        finally:
            if temporary is not None:
                Path(temporary).unlink(missing_ok=True)
