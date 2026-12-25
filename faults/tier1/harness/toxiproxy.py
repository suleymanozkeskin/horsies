"""Pure-stdlib Toxiproxy HTTP API client for unprivileged network fault injection.

Uses Toxiproxy's ``timeout`` toxic with ``timeout=0`` for TCP blackholes (zero
``iptables`` / ``NET_ADMIN``), ``reset_peer`` for TCP RSTs, ``latency`` for
in-flight write holds, and proxy ``enabled=False`` for hard connection refusal.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from typing import Any, Literal

from faults.tier1.harness.http_error_body import read_error_body

StreamDirection = Literal['upstream', 'downstream']


class ToxiproxyClient:
    """Control plane client for Toxiproxy at ``http://toxiproxy:8474``."""

    def __init__(self, base_url: str = 'http://toxiproxy:8474') -> None:
        self._base_url = base_url.rstrip('/')

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        allowed_statuses: tuple[int, ...] = (200,),
        timeout: float = 10.0,
    ) -> Any:
        url = f'{self._base_url}{path}'
        data = json.dumps(body).encode('utf-8') if body is not None else None
        headers = {'Content-Type': 'application/json'} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                status = resp.status
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            status = exc.code
            raw = read_error_body(exc, method=method, url=url)
        if status not in allowed_statuses:
            detail = raw.decode('utf-8', errors='replace')
            raise RuntimeError(
                f'Toxiproxy {method} {path} returned HTTP {status}: {detail}'
            )
        if not raw:
            return None
        return json.loads(raw.decode('utf-8'))

    def wait_ready(self, *, timeout_s: float = 30.0) -> str:
        deadline = time.monotonic() + timeout_s
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            try:
                info = self._request('GET', '/version', timeout=2.0)
                if isinstance(info, dict) and 'version' in info:
                    return str(info['version'])
                return str(info)
            except Exception as exc:
                last_err = exc
                time.sleep(0.25)
        raise RuntimeError(f'Toxiproxy did not become ready within {timeout_s}s: {last_err}')

    def reset_all(self) -> None:
        """Enable all proxies and strip all toxics."""
        self._request('POST', '/reset', allowed_statuses=(204, 200))

    def ensure_proxy(self, name: str, *, listen: str, upstream: str) -> None:
        """Verify proxy ``name`` exists and is enabled."""
        proxies = self._request('GET', '/proxies')
        if isinstance(proxies, dict) and name in proxies:
            self.set_enabled(name, True)
            self.clear_toxics(name)
            return
        self._request(
            'POST',
            '/proxies',
            body={
                'name': name,
                'listen': listen,
                'upstream': upstream,
                'enabled': True,
            },
            allowed_statuses=(201, 200),
        )

    def get_proxy(self, proxy: str) -> dict[str, Any]:
        """Inspect proxy ``proxy`` state (enabled flag, active toxics)."""
        result = self._request('GET', f'/proxies/{proxy}', allowed_statuses=(200,))
        if not isinstance(result, dict):
            raise RuntimeError(
                f'Toxiproxy GET /proxies/{proxy} returned non-object payload: {result!r}',
            )
        return result

    def set_enabled(self, proxy: str, enabled: bool) -> None:
        """Enable or disable a proxy (``enabled=False`` drops existing links and refuses new connects)."""
        self._request(
            'POST',
            f'/proxies/{proxy}',
            body={'enabled': enabled},
            allowed_statuses=(200,),
        )

    def repoint_proxy(
        self,
        name: str,
        *,
        listen: str,
        upstream: str,
        enabled: bool = True,
    ) -> dict[str, Any]:
        """Recreate ``name`` bound to ``listen`` pointing at ``upstream`` and return read-back."""
        self._request('DELETE', f'/proxies/{name}', allowed_statuses=(204, 404))
        self._request(
            'POST',
            '/proxies',
            body={
                'name': name,
                'listen': listen,
                'upstream': upstream,
                'enabled': enabled,
            },
            allowed_statuses=(201, 200),
        )
        return self.get_proxy(name)

    def clear_toxics(self, proxy: str) -> None:
        toxics = self._request('GET', f'/proxies/{proxy}/toxics', allowed_statuses=(200,))
        if not isinstance(toxics, list):
            return
        for toxic in toxics:
            name = toxic.get('name')
            if isinstance(name, str):
                self._request(
                    'DELETE',
                    f'/proxies/{proxy}/toxics/{name}',
                    allowed_statuses=(204, 404),
                )

    def add_toxic(
        self,
        proxy: str,
        *,
        name: str,
        toxic_type: str,
        stream: StreamDirection,
        attributes: dict[str, Any],
        toxicity: float = 1.0,
    ) -> dict[str, Any]:
        return self._request(
            'POST',
            f'/proxies/{proxy}/toxics',
            body={
                'name': name,
                'type': toxic_type,
                'stream': stream,
                'toxicity': toxicity,
                'attributes': attributes,
            },
            allowed_statuses=(200, 201),
        )

    def remove_toxic(self, proxy: str, name: str) -> None:
        self._request(
            'DELETE',
            f'/proxies/{proxy}/toxics/{name}',
            allowed_statuses=(204, 404),
        )

    def add_blackhole(self, proxy: str, *, prefix: str = 'blackhole') -> None:
        """Inject a full TCP blackhole using Toxiproxy ``timeout=0`` on both directions."""
        self.add_toxic(
            proxy,
            name=f'{prefix}_upstream',
            toxic_type='timeout',
            stream='upstream',
            attributes={'timeout': 0},
            toxicity=1.0,
        )
        self.add_toxic(
            proxy,
            name=f'{prefix}_downstream',
            toxic_type='timeout',
            stream='downstream',
            attributes={'timeout': 0},
            toxicity=1.0,
        )

    def add_latency(
        self,
        proxy: str,
        *,
        latency_ms: int,
        jitter_ms: int = 0,
        stream: StreamDirection = 'upstream',
        name: str = 'latency',
        toxicity: float = 1.0,
    ) -> None:
        self.add_toxic(
            proxy,
            name=name,
            toxic_type='latency',
            stream=stream,
            attributes={'latency': latency_ms, 'jitter': jitter_ms},
            toxicity=toxicity,
        )

    def add_reset_peer(
        self,
        proxy: str,
        *,
        timeout_ms: int = 0,
        stream: StreamDirection = 'downstream',
        name: str = 'reset_peer',
        toxicity: float = 1.0,
    ) -> None:
        self.add_toxic(
            proxy,
            name=name,
            toxic_type='reset_peer',
            stream=stream,
            attributes={'timeout': timeout_ms},
            toxicity=toxicity,
        )
