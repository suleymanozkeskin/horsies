"""What a client check problem is about, and the dict form of a host problem."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
from typing import Literal, NotRequired, TypedDict

from perennial._catalog.catalog import CheckProblemCode
from perennial._sites import SourceSite, site_dict
from perennial.core.bridge_dict import BridgeDict

type SubjectKind = Literal['TASK', 'WORKFLOW_VERSION', 'CHECK_INPUT', 'SCHEDULE', 'APP_MODULE', 'PROGRAM']


class SubjectWire(TypedDict):
    """The subject as the bridge takes it. `name` is absent for the kind `PROGRAM`."""

    kind: SubjectKind
    name: NotRequired[str]
    version: NotRequired[int]
    index: NotRequired[int]


class HostProblem(TypedDict):
    """A host problem as the bridge takes it: the core gives it its severity. `site`: where the problem is in the source
    of the app, or `None` when the client cannot read the place."""

    code: str
    subject: SubjectWire
    detail: str
    site: BridgeDict | None


@dataclasses.dataclass(frozen=True, slots=True)
class HostSubject:
    """What a client problem is about. The core renders the subject text, so the three clients print the same one."""

    kind: SubjectKind
    name: str = ''
    version: int | None = None
    index: int | None = None

    def wire(self) -> SubjectWire:
        """The subject as the bridge takes it."""
        wire: SubjectWire = {'kind': self.kind}
        if self.kind != 'PROGRAM':
            wire['name'] = self.name
        if self.version is not None:
            wire['version'] = self.version
        if self.index is not None:
            wire['index'] = self.index
        return wire

    @staticmethod
    def of_wire(wire: SubjectWire) -> HostSubject:
        """The subject of a wire dict (the inverse of `wire`)."""
        return HostSubject(
            wire['kind'],
            name=wire.get('name', ''),
            version=wire.get('version'),
            index=wire.get('index'),
        )

    def __str__(self) -> str:
        match self.kind:
            case 'TASK':
                return f'task {self.name}'
            case 'WORKFLOW_VERSION':
                return f'workflow {self.name} version {self.version}'
            case 'CHECK_INPUT':
                return f'workflow {self.name} version {self.version} check input {self.index}'
            case 'SCHEDULE':
                return f'schedule {self.name}'
            case 'APP_MODULE':
                return f'app module {self.name}'
            case 'PROGRAM':
                return 'program'


def workflow_subject(name: str, version: int) -> HostSubject:
    return HostSubject('WORKFLOW_VERSION', name=name, version=version)


def host_problem(code: CheckProblemCode, subject: HostSubject, detail: str, site: SourceSite | None) -> HostProblem:
    return {'code': code.value, 'subject': subject.wire(), 'detail': detail, 'site': site_dict(site)}
