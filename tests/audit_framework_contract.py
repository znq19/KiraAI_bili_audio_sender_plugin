"""真框架契约测试（有 KiraAI 源码时运行；找不到则打印 SKIP 并退出 0）。

目的：离线套件把 core 全桩掉，发现不了框架签名/行为变化；这里用**真实**
core 类验证插件依赖的契约：
  - send_message_chain / publish_notice 签名（3.5.3 去掉 bot=/memory_message=）
  - Prompt.persist 默认 True；标注只改当前 user prompt（不碰 system/历史）
  - 引用说明：真实 Reply/Record/Video 元素 + 台账 → 当轮消息末尾追加说明
  - _collect_chain_text 对 base64 大字段有上限（不会整段拼进来）

跑法：KIRAAI_ROOT=/path/to/KiraAI python3 tests/audit_framework_contract.py
"""
import asyncio
import hashlib
import inspect
import os
import sys
import tempfile
import time
from pathlib import Path

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FW = os.environ.get("KIRAAI_ROOT") or ""
if not FW or not os.path.isdir(os.path.join(FW, "core")):
    for cand in ("/var/minis/workspace/audit3_20261227/KiraAI_3.5.4",
                 os.path.join(os.path.dirname(ROOT), "KiraAI")):
        if os.path.isdir(os.path.join(cand, "core")):
            FW = cand
            break
if not FW or not os.path.isdir(os.path.join(FW, "core")):
    if os.environ.get("KIRAAI_ROOT"):
        print(f"ERROR: KIRAAI_ROOT={os.environ.get('KIRAAI_ROOT')!r} 下没有 core/，请修正路径")
        raise SystemExit(2)
    print("SKIP: 未找到 KiraAI 框架源码（设置 KIRAAI_ROOT 后重跑）")
    raise SystemExit(0)

PASS, FAIL = [], []


def check(name, cond, extra=""):
    (PASS if cond else FAIL).append(name)
    print(f"{'✓' if cond else '✗'} {name}" + (f"  [{extra}]" if extra and not cond else ""))


async def main():
    tmp = tempfile.mkdtemp(prefix="bili_contract_")
    data = Path(tmp) / "data"
    data.mkdir(parents=True)
    (data / "log.log").touch()
    os.chdir(tmp)
    sys.path.insert(0, FW)
    sys.path.insert(0, ROOT)

    from core.plugin import BasePlugin, on, Priority  # noqa: F401
    from core.chat.message_utils import KiraMessageBatchEvent, KiraIMMessage, MessageChain
    from core.chat.message_elements import Text, Record, Reply, Image
    from core.chat.session import User, Group, Session
    from core.adapter.adapter_info import AdapterInfo
    from core.provider import LLMRequest
    from core.prompt_manager import Prompt
    from core.plugin.context_mixins.messaging import MessagingMixin

    # 1) 框架签名
    sig = inspect.signature(MessagingMixin.send_message_chain)
    params = list(sig.parameters)
    check("C1 send_message_chain 无 bot/memory_message 参数",
          "bot" not in params and "memory_message" not in params, str(params))
    sig2 = inspect.signature(MessagingMixin.publish_notice)
    check("C2 publish_notice 接受 is_mentioned", "is_mentioned" in sig2.parameters)
    check("C3 Prompt.persist 默认 True",
          inspect.signature(Prompt).parameters["persist"].default is True)

    import main as pmain

    # 2) 标注只改当前 user prompt（真实 LLMRequest）
    p = pmain.BiliAudioSenderPlugin.__new__(pmain.BiliAudioSenderPlugin)
    p.enabled = True
    p._auto_sent = {"qq:gm:1": [{
        "rid": "r", "state": "sent", "bvid": "BV1xx411c7mD", "title": "T",
        "file_rel": "data/x.m4a", "match_keys": ["V5Xhy88"], "message_id": "m1",
        "text_key": "https://b23.tv/V5Xhy88", "ts": time.time()}]}
    msg = KiraIMMessage(
        message_id="m1", self_id="10000", timestamp=int(time.time()),
        sender=User("42", "a"), group=Group("1", "g"), bot=User("10000", "bot"),
        chain=MessageChain([Text("https://b23.tv/V5Xhy88")]))
    ev = KiraMessageBatchEvent(
        supported_elements=["text", "record"], timestamp=int(time.time()),
        adapter=AdapterInfo(enabled=True, adapter_id="qq", name="qq", platform="QQ"),
        session=Session("qq", "gm", "1"), messages=[msg])
    req = LLMRequest(
        system_prompt=[Prompt("SYS-CONTENT", name="chat_env", source="system")],
        user_prompt=[Prompt("[msg] https://b23.tv/V5Xhy88", name="message", source="system")])
    sys_before = hashlib.sha256("".join(x.to_string() for x in req.system_prompt).encode()).hexdigest()
    msgs_before = list(req.messages)
    await p.inject_auto_sent_note(ev, req)
    check("C4 标注追加到原消息 prompt",
          "已自动转为语音条发送" in req.user_prompt[0].content, req.user_prompt[0].content)
    check("C5 标注 persist=True（进记忆）", req.user_prompt[0].persist is True)
    check("C6 system prompt 未变",
          sys_before == hashlib.sha256("".join(x.to_string() for x in req.system_prompt).encode()).hexdigest())
    check("C7 历史 req.messages 未改", req.messages == msgs_before)

    # 3) 引用说明（真实 Reply/Record + 台账）
    p._ledger = pmain.SentLedger(Path(tmp) / "plugin_data", logger=None)
    p._ledger.record("qq:gm:1", "8888", kind="voice", title="标题", bvid="BV1xx411c7mD",
                     name="BV1xx411c7mD_标题.m4a", trigger="link")
    qmsg = KiraIMMessage(
        message_id="mq", self_id="10000", timestamp=int(time.time()),
        sender=User("42", "a"), group=Group("1", "g"), bot=User("10000", "bot"),
        chain=MessageChain([Reply("8888", chain=MessageChain([Record(record="data:audio/mpeg;base64,AAAA")])),
                            Text(" 这首是什么歌")]))
    qev = KiraMessageBatchEvent(
        supported_elements=["text", "record"], timestamp=int(time.time()),
        adapter=AdapterInfo(enabled=True, adapter_id="qq", name="qq", platform="QQ"),
        session=Session("qq", "gm", "1"), messages=[qmsg])
    qreq = LLMRequest(user_prompt=[Prompt(
        "[Reply ID: 8888 content: [Record ...]] 这首是什么歌", name="message", source="system")])
    await p.inject_quoted_note(qev, qreq)
    check("C8 引用说明追加在消息末尾",
          qreq.user_prompt[0].content.endswith(
              "[系统提示：被引用的语音条《标题》是插件此前根据 B站链接（BV1xx411c7mD）自动转为语音条发送的]"),
          qreq.user_prompt[0].content)
    check("C9 引用说明不带 URL", "http" not in qreq.user_prompt[0].content)

    # 4) 文本收集对 base64 有上限
    img = Image(image="data:image/png;base64," + "A" * 2_000_000)
    txt = pmain._collect_chain_text(MessageChain([img]))
    check("C10 _collect_chain_text 不拼接 base64 大字段", len(txt) < 1000, f"len={len(txt)}")

    print("\n" + "=" * 60)
    print(f"通过 {len(PASS)} / 失败 {len(FAIL)}")
    if FAIL:
        print("失败项：" + ", ".join(FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
