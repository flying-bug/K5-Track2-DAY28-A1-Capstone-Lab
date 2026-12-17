# Nối trace: đọc header W3C `traceparent` của agent-api, gắn generation của LiteLLM vào ĐÚNG trace
# agent-chat trên Langfuse (existing_trace_id) và dưới span đang chạy (parent_observation_id).
import re

from litellm.integrations.custom_logger import CustomLogger

TRACEPARENT = re.compile(r"^[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$")


def link(headers: dict, metadata: dict) -> None:
    h = {k.lower(): v for k, v in (headers or {}).items()}
    m = TRACEPARENT.match(str(h.get("traceparent", "")).strip().lower())
    if m and set(m.group(1)) != {"0"}:  # trace-id toàn 0 là không hợp lệ theo W3C
        metadata.setdefault("existing_trace_id", m.group(1))
        metadata.setdefault("parent_observation_id", m.group(2))


class TraceparentHook(CustomLogger):
    async def async_pre_call_hook(self, user_api_key_dict, cache, data, call_type):
        headers = (data.get("proxy_server_request") or {}).get("headers") or {}
        link(headers, data.setdefault("metadata", {}))
        return data


proxy_handler_instance = TraceparentHook()

if __name__ == "__main__":  # tự kiểm: python traceparent_hook.py
    md = {}
    link({"Traceparent": "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}, md)
    assert md == {"existing_trace_id": "0af7651916cd43dd8448eb211c80319c", "parent_observation_id": "b7ad6b7169203331"}
    for bad in ({}, {"traceparent": "xyz"}, {"traceparent": "00-" + "0" * 32 + "-b7ad6b7169203331-01"}):
        md = {}
        link(bad, md)
        assert md == {}, bad
    print("ok")
