"""What a client check problem is about, and the dict form of a host problem."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import Literal, cast

from horsies._catalog.catalog import CheckProblemCode

@dataclasses.dataclass(frozen=True)
class CheckSubject:
    """What a client problem is about. The core renders the subject text, so the three clients print the same one."""

    kind: Literal['TASK', 'WORKFLOW_VERSION', 'CHECK_INPUT', 'SCHEDULE', 'APP_MODULE', 'PROGRAM']
    name: str = ''
    version: int | None = None
    index: int | None = None

    def wire(self) -> dict[str, object]:
        """The subject as the bridge takes it."""
        wire: dict[str, object] = {'kind': self.kind}
        if self.kind != 'PROGRAM':
            wire['name'] = self.name
        if self.version is not None:
            wire['version'] = self.version
        if self.index is not None:
            wire['index'] = self.index
        return wire

    @staticmethod
    def of_wire(wire: Mapping[str, object]) -> CheckSubject:
        """The subject of a wire dict (the inverse of `wire`)."""
        kind = cast("Literal['TASK', 'WORKFLOW_VERSION', 'CHECK_INPUT', 'SCHEDULE', 'APP_MODULE', 'PROGRAM']", wire['kind'])
        version = wire.get('version')
        index = wire.get('index')
        return CheckSubject(
            kind,
            name=str(wire.get('name', '')),
            version=int(cast('int', version)) if version is not None else None,
            index=int(cast('int', index)) if index is not None else None,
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


def workflow_subject(name: str, version: int) -> CheckSubject:
    return CheckSubject('WORKFLOW_VERSION', name=name, version=version)


def host_problem(code: CheckProblemCode, subject: CheckSubject, detail: str) -> dict[str, object]:
    return {'code': code.value, 'subject': subject.wire(), 'detail': detail}
