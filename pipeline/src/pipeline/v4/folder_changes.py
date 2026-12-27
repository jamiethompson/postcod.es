"""Notice structural changes to a local lab input folder during one command.

The first check is always a real inventory. Enrol each directory before
listing it. Never consume a change and mark the old inventory clean again.
An event requires a complete new inventory. Only a fresh observation
covering that entire inventory can support later shortcuts.
This tracks names and file identities only. Readers still hash source bytes.
"""
from contextlib import ExitStack
import os
from pathlib import Path
import select
import sys
from threading import RLock

from . import service


class FolderChanges:
    def __init__(self):
        self._resources = ExitStack()
        self._guard = RLock()
        self._directory = None
        self._disabled = False
        self.invalidation_reason = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.disable()

    @property
    def active(self):
        """Whether an enrolled observer still holds its monitoring resources."""
        return self._directory is not None and not self._disabled

    def disable(self):
        self._disabled = True
        self._resources.close()

    def watch(self, directory):
        """Enrol before listing, either during setup or under the worker lock."""
        if self._disabled:
            return
        try:
            info = directory.stat(follow_symlinks=False)
            if self._directory is None:
                if directory.resolve(strict=True) != directory:
                    return self.disable()
                self._directory = directory
                self._identity = info
                if sys.platform == 'darwin':
                    # Restrict the shortcut to the local macOS data volume.
                    if info.st_dev != Path('/System/Volumes/Data').stat().st_dev:
                        return self.disable()
                    self._events = _MacEvents(self._resources)
                elif sys.platform == 'linux':
                    self._events = _LinuxEvents(self._resources, info.st_dev)
                else:
                    return self.disable()
            if info.st_dev != self._identity.st_dev:
                return self.disable()
            self._events.add(directory)
        except (OSError, AttributeError, ValueError):
            # Missing kernel support, permissions or a watch/descriptor limit.
            self.disable()

    def recheck(self, value, root):
        """One worker checks or replaces the listing while the other waits."""
        with self._guard:
            monitored = self.active
            if self.unchanged():
                return
            if monitored:
                self._refresh(value, root)
                return
        # Unsupported storage, failed enrolment or inspection's final walk.
        # Independent inventories have no state to share between workers.
        service.check_input_folder(value, root)

    def _refresh(self, value, root):
        # The old handles are closed. Enrol from the root before walking
        # again. Never share a partial listing, even on an interrupted walk.
        self._directory = None
        self._disabled = False
        try:
            service.check_input_folder(value, root, watch=self)
        except BaseException:
            self.disable()
            raise

        # A second change during the walk might be behind the scanner.
        # Check once without monitoring and stay on full checks thereafter.
        if self.active and not self._check_observation():
            service.check_input_folder(value, root)

    def unchanged(self):
        with self._guard:
            return self.active and self._check_observation()

    def _check_observation(self):
        try:
            # Replacing an ancestor may leave a watch on the old folder.
            if self._directory.resolve(strict=True) != self._directory:
                reason = 'directory path changed'
            elif not os.path.samestat(self._identity, self._directory.stat()):
                reason = 'directory identity changed'
            else:
                reason = self._events.change_reason()
                if reason is None:
                    return True
        except OSError as error:
            reason = f'OSError errno={error.errno}'
        except ValueError:
            reason = 'invalid directory or observer'
        if self.invalidation_reason is None:
            self.invalidation_reason = reason
        self.disable()
        return False


class _MacEvents:
    """One vnode registration per directory, sharing a single event queue."""
    def __init__(self, resources):
        self._resources = resources
        self._queue = select.kqueue()
        resources.callback(self._queue.close)

    def add(self, directory):
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        self._resources.callback(os.close, fd)
        changes = (select.KQ_NOTE_WRITE | select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME
                   | select.KQ_NOTE_ATTRIB | select.KQ_NOTE_LINK | select.KQ_NOTE_REVOKE)
        event = select.kevent(fd, filter=select.KQ_FILTER_VNODE,
                              flags=select.KQ_EV_ADD, fflags=changes)
        self._queue.control([event], 0, 0)

    def change_reason(self):
        events = self._queue.control(None, 1, 0)
        return f'kqueue={events[0].fflags:#x}' if events else None


class _LinuxEvents:
    """Readiness alone is enough. Overflow and removal invalidate the listing too."""
    def __init__(self, resources, device):
        import ctypes

        # A mount over a watched directory need not emit an inotify event.
        # Poll the mount table too, and decline remote or unknown filesystems.
        mounts = resources.enter_context(open('/proc/self/mountinfo', 'rb'))
        self._poll = select.poll()
        self._poll.register(mounts, select.POLLPRI)
        device_id = f'{os.major(device)}:{os.minor(device)}'.encode()
        if not any(line.split()[2] == device_id and
                   line.split(b' - ', 1)[1].split()[0] in {b'ext4', b'xfs', b'btrfs', b'tmpfs'}
                   for line in mounts):
            raise OSError('Unsupported filesystem')
        libc = ctypes.CDLL(None)
        self._fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
        if self._fd < 0:
            raise OSError('Cannot open inotify')
        resources.callback(os.close, self._fd)
        self._poll.register(self._fd, select.POLLIN)
        self._add = libc.inotify_add_watch
        self._add.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32)

    def add(self, directory):
        # linux/inotify.h: ATTRIB, MOVED_FROM/TO, CREATE, DELETE, DELETE_SELF,
        # MOVE_SELF. Require an actual directory and refuse symlink traversal.
        changes = 0x00000004 | 0x00000fc0
        only_directory = 0x01000000
        no_follow = 0x02000000
        if self._add(self._fd, os.fsencode(directory), changes | only_directory | no_follow) < 0:
            raise OSError('Cannot monitor directory')

    def change_reason(self):
        ready = self._poll.poll(0)
        if not ready:
            return None
        # These are the two registered descriptors. A single poll can
        # report both, including error flags. Any signal still invalidates.
        return ' '.join(sorted(
            f'{"inotify" if fd == self._fd else "mount_table"}={flags:#x}'
            for fd, flags in ready))
