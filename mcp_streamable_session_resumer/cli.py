"""CLI for MCP Streamable Session Resumer."""
import argparse
import json
from .core import StreamableSessionManager


def main():
    parser = argparse.ArgumentParser(description="MCP Streamable Session Resumer CLI")
    parser.add_argument("--events", type=int, default=4, help="Number of SSE events to emit")
    args = parser.parse_args()

    mgr = StreamableSessionManager()
    sess = mgr.create_session()
    frames = [mgr.publish_event(sess.session_id, "s1", {"jsonrpc": "2.0", "id": i}) for i in range(1, args.events + 1)]
    replayed = mgr.resume_from(sess.session_id, frames[0].event_id)
    print(json.dumps({
        "mcp_session_id": sess.session_id,
        "replayed_ids": [f.event_id for f in replayed],
    }, indent=2))


if __name__ == "__main__":
    main()
