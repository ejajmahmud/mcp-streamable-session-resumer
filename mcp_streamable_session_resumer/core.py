"""Core Mcp-Session-Id lifecycle, monotonic SSE replay ring, and backpressure queue."""
import json
import secrets
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, List, Optional


class SessionError(Exception):
    """Base error for MCP Streamable HTTP session operations."""


class SessionNotFoundError(SessionError):
    """Raised when Mcp-Session-Id is unknown, expired, or terminated (HTTP 404)."""


class BackpressureError(SessionError):
    """Raised when per-session queue exceeds capacity under reject overflow policy."""


class CursorEvictedError(SessionError):
    """Raised when Last-Event-ID predates the oldest retained event in the replay ring."""


@dataclass
class SSEEventFrame:
    event_id: str
    stream_id: str
    seq: int
    data: Dict[str, Any]
    created_at: float

    def to_sse(self) -> str:
        return f"id: {self.event_id}\nevent: message\ndata: {json.dumps(self.data, sort_keys=True)}\n\n"


@dataclass
class StreamableSession:
    session_id: str
    created_at: float
    last_active_at: float
    expires_at: float
    stream_seqs: Dict[str, int] = field(default_factory=dict)
    replay_buffers: Dict[str, Deque[SSEEventFrame]] = field(default_factory=dict)
    outbound_queue: Deque[SSEEventFrame] = field(default_factory=deque)
    dropped_count: int = 0


class StreamableSessionManager:
    """Manages Mcp-Session-Id sessions, Last-Event-ID resumability, and backpressure."""

    def __init__(
        self,
        idle_ttl_seconds: float = 1800.0,
        replay_capacity: int = 256,
        queue_capacity: int = 64,
        overflow_policy: str = "reject",
    ):
        if overflow_policy not in ("reject", "drop_oldest"):
            raise ValueError("overflow_policy must be 'reject' or 'drop_oldest'")
        self.idle_ttl_seconds = idle_ttl_seconds
        self.replay_capacity = replay_capacity
        self.queue_capacity = queue_capacity
        self.overflow_policy = overflow_policy
        self._sessions: Dict[str, StreamableSession] = {}

    def create_session(self, now: Optional[float] = None) -> StreamableSession:
        current = time.time() if now is None else now
        # Printable ASCII 0x21..0x7E per MCP Streamable HTTP spec (hex fits safely)
        sid = secrets.token_hex(16)
        sess = StreamableSession(
            session_id=sid,
            created_at=current,
            last_active_at=current,
            expires_at=current + self.idle_ttl_seconds,
        )
        self._sessions[sid] = sess
        return sess

    def get_session(self, session_id: str, now: Optional[float] = None) -> StreamableSession:
        current = time.time() if now is None else now
        sess = self._sessions.get(session_id)
        if sess is None:
            raise SessionNotFoundError(f"Unknown Mcp-Session-Id: {session_id}")
        if current > sess.expires_at:
            del self._sessions[session_id]
            raise SessionNotFoundError(f"Expired Mcp-Session-Id: {session_id}")
        sess.last_active_at = current
        sess.expires_at = current + self.idle_ttl_seconds
        return sess

    def terminate_session(self, session_id: str) -> None:
        if session_id not in self._sessions:
            raise SessionNotFoundError(f"Unknown Mcp-Session-Id: {session_id}")
        del self._sessions[session_id]

    def publish_event(
        self,
        session_id: str,
        stream_id: str,
        payload: Dict[str, Any],
        now: Optional[float] = None,
    ) -> SSEEventFrame:
        current = time.time() if now is None else now
        sess = self.get_session(session_id, current)

        if len(sess.outbound_queue) >= self.queue_capacity:
            if self.overflow_policy == "reject":
                raise BackpressureError(f"Session {session_id} outbound queue full ({self.queue_capacity})")
            sess.outbound_queue.popleft()
            sess.dropped_count += 1

        next_seq = sess.stream_seqs.get(stream_id, 0) + 1
        sess.stream_seqs[stream_id] = next_seq
        event_id = f"{stream_id}:{next_seq}"
        frame = SSEEventFrame(
            event_id=event_id,
            stream_id=stream_id,
            seq=next_seq,
            data=payload,
            created_at=current,
        )
        ring = sess.replay_buffers.setdefault(stream_id, deque(maxlen=self.replay_capacity))
        ring.append(frame)
        sess.outbound_queue.append(frame)
        return frame

    def drain_queue(self, session_id: str, limit: Optional[int] = None, now: Optional[float] = None) -> List[SSEEventFrame]:
        sess = self.get_session(session_id, now)
        drained: List[SSEEventFrame] = []
        while sess.outbound_queue and (limit is None or len(drained) < limit):
            drained.append(sess.outbound_queue.popleft())
        return drained

    def resume_from(
        self,
        session_id: str,
        last_event_id: str,
        now: Optional[float] = None,
    ) -> List[SSEEventFrame]:
        sess = self.get_session(session_id, now)
        if ":" not in last_event_id:
            raise SessionError(f"Malformed Last-Event-ID: {last_event_id!r}")
        stream_id, raw_seq = last_event_id.rsplit(":", 1)
        try:
            last_seq = int(raw_seq)
        except ValueError as exc:
            raise SessionError(f"Non-integer sequence in Last-Event-ID: {last_event_id!r}") from exc

        ring = sess.replay_buffers.get(stream_id)
        if not ring:
            return []
        oldest_seq = ring[0].seq
        if last_seq < oldest_seq - 1:
            raise CursorEvictedError(
                f"Last-Event-ID {last_event_id} was evicted (oldest retained seq={oldest_seq})"
            )
        return [frame for frame in ring if frame.seq > last_seq]
