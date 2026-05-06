# -*- coding: utf-8 -*-
"""Heartbeat/offline detection and QoS1 reliability helpers.

This module provides:

* HeartbeatProcessor: refreshes device online state on heartbeat.
* OfflineScanner: marks devices offline when heartbeat timeout elapsed.
* AckManager: generates fast ACK payloads for DATA_UP messages.
* DedupCache: de-duplicates retransmissions with sliding time window.
"""

from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timedelta
from threading import RLock
from typing import Dict, Optional, Tuple


@dataclass(frozen=True)
class DeviceState:
    device_id: str
    last_seen_at: datetime
    online: bool


class HeartbeatProcessor(object):
    """Tracks heartbeat timestamps and online status for devices."""

    def __init__(self):
        self._states: Dict[str, DeviceState] = {}
        self._lock = RLock()

    def process_heartbeat(self, device_id: str, now: Optional[datetime] = None) -> DeviceState:
        """Update heartbeat time and set device to online.

        :param device_id: device unique id
        :param now: current timestamp, defaults to utcnow
        """
        now = now or datetime.utcnow()
        state = DeviceState(device_id=device_id, last_seen_at=now, online=True)
        with self._lock:
            self._states[device_id] = state
        return state

    def get_state(self, device_id: str) -> Optional[DeviceState]:
        with self._lock:
            return self._states.get(device_id)

    def mark_offline(self, device_id: str) -> Optional[DeviceState]:
        with self._lock:
            state = self._states.get(device_id)
            if state is None:
                return None
            if not state.online:
                return state
            offline_state = DeviceState(
                device_id=state.device_id,
                last_seen_at=state.last_seen_at,
                online=False,
            )
            self._states[device_id] = offline_state
            return offline_state

    def all_states(self) -> Dict[str, DeviceState]:
        with self._lock:
            return dict(self._states)


class OfflineScanner(object):
    """Periodically scans and marks timeout devices offline."""

    def __init__(self, heartbeat_processor: HeartbeatProcessor, heartbeat_interval_seconds: int = 60):
        self.heartbeat_processor = heartbeat_processor
        self.heartbeat_interval_seconds = heartbeat_interval_seconds

    @property
    def offline_timeout(self) -> timedelta:
        return timedelta(seconds=self.heartbeat_interval_seconds * 3)

    def scan(self, now: Optional[datetime] = None):
        now = now or datetime.utcnow()
        deadline = now - self.offline_timeout
        offline_devices = []
        for device_id, state in self.heartbeat_processor.all_states().items():
            if state.online and state.last_seen_at < deadline:
                offline_state = self.heartbeat_processor.mark_offline(device_id)
                if offline_state is not None:
                    offline_devices.append(offline_state)
        return offline_devices


class DedupCache(object):
    """Sliding-window de-dup cache for (device_id, seq/msg_id)."""

    def __init__(self, max_entries: int = 10000, ttl_seconds: int = 600):
        self.max_entries = max_entries
        self.ttl_seconds = ttl_seconds
        self._store: "OrderedDict[Tuple[str, str], datetime]" = OrderedDict()
        self._lock = RLock()

    def _evict_expired(self, now: datetime) -> None:
        expiry = now - timedelta(seconds=self.ttl_seconds)
        while self._store:
            _, created_at = next(iter(self._store.items()))
            if created_at >= expiry:
                break
            self._store.popitem(last=False)

    def seen(self, device_id: str, sequence: str, now: Optional[datetime] = None) -> bool:
        """Return True if packet already seen, otherwise register and return False."""
        now = now or datetime.utcnow()
        key = (device_id, str(sequence))
        with self._lock:
            self._evict_expired(now)
            if key in self._store:
                self._store.move_to_end(key)
                return True
            self._store[key] = now
            if len(self._store) > self.max_entries:
                self._store.popitem(last=False)
            return False


class AckManager(object):
    """Builds QoS1 ACK response for DATA_UP packets."""

    @staticmethod
    def ack_for_data_up(payload: dict, now: Optional[datetime] = None) -> dict:
        now = now or datetime.utcnow()
        device_id = payload.get('device_id')
        msg_id = payload.get('msg_id') or payload.get('seq')
        return {
            'type': 'ACK',
            'device_id': device_id,
            'msg_id': msg_id,
            'status': 'ok',
            'ts': now.isoformat() + 'Z',
        }
