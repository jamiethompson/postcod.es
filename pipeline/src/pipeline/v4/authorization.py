"""Separate one invocation's fixed declarations from live permission checks."""
from copy import deepcopy

from . import manifest, registry, service
from .policy import GrantWindow


def _read_only(*args, **kwargs):
    raise TypeError("Execution declarations are read-only")


class _Object(dict):
    """Keep the JSON shape expected by adapters, canonical encoding and psycopg."""
    __setitem__ = __delitem__ = __ior__ = clear = pop = popitem = setdefault = update = _read_only

    def __deepcopy__(self, memo):
        # Validators can request an independent working copy.
        return deepcopy(dict(self), memo)


class _Array(list):
    __setitem__ = __delitem__ = __iadd__ = __imul__ = _read_only
    append = clear = extend = insert = pop = remove = reverse = sort = _read_only

    def __deepcopy__(self, memo):
        return deepcopy(list(self), memo)


def _freeze(value):
    if isinstance(value, dict):
        return _Object((key, _freeze(item)) for key, item in value.items())
    if isinstance(value, list):
        return _Array(_freeze(item) for item in value)
    return value


class RunAuthorization:
    """Created before workers start, never shared with another run or inspection."""

    def __init__(self, conn, selected, value, watch):
        self.watch = watch
        lock = _freeze(value)
        self.lock = lock
        self.selected = selected
        self.grant_ids = tuple(grant['id'] for grant in lock['grants'])
        self.versions = registry.locked_grant_versions(conn, self.grant_ids)
        records = registry.current_grants(conn)
        service.validate_lock(lock, environment=selected.environment, root=selected.root,
                              grant_records=records, watch=watch)
        self.grant_window = GrantWindow(lock['grants'])
        self.grant_window.check()

        # Only the product and parser family choose installed code and resources.
        # File-specific header and version hashes were checked on every input.
        parsers = {}
        for item in lock['inputs']:
            key = (item['envelope']['product'], item['parser']['schema'])
            parsers.setdefault(key, item)
        self.parsers = tuple(parsers.values())

    def recheck(self, conn):
        lock = self.lock
        versions = registry.locked_grant_versions(conn, self.grant_ids)
        if versions != self.versions:
            # A new revision can deny permission or change its scope, and a
            # replaced record can be corrupt. Keep the original refusal codes.
            service.validate_lock(lock, environment=self.selected.environment,
                                  root=self.selected.root, grant_records=registry.current_grants(conn))
        else:
            self.grant_window.check()
            manifest.validate_transforms(lock['transforms'], lock['config'])
            for item in self.parsers:
                manifest.validate_parser(item)
            if not self.watch.unchanged():
                service.check_input_folder(lock, self.selected.root)
        self.grant_window.check()
