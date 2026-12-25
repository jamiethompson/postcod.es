"""Stable, deliberately redacted V4 failures."""


class V4Error(Exception):
    def __init__(self, code: str, detail: str, recovery: str, exit_code: int = 2):
        self.code = code
        self.detail = detail
        self.recovery = recovery
        self.exit_code = exit_code
        # A rights or target refusal affects every job in this run.
        self.stops_run = exit_code == 3
        super().__init__(detail)


def require(condition, code="schema_mismatch", detail="The document does not satisfy its declared schema.",
            recovery="Correct the declared schema and retry.", exit_code=2):
    if not condition:
        raise V4Error(code, detail, recovery, exit_code)
