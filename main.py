import asyncio
import json
import re
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

try:
    from . import bili_dl
    from .sent_ledger import SentLedger
except ImportError:  # 独立运行 / 非包方式加载时回退
    import bili_dl  # type: ignore
    from sent_ledger import SentLedger  # type: ignore

from core.plugin import BasePlugin, on, Priority
from core.logging_manager import get_logger
from core.utils.tool_utils import BaseTool
from core.provider import LLMRequest
from core.chat import MessageChain
from core.chat.message_utils import KiraMessageEvent, KiraMessageBatchEvent
from core.chat.message_elements import Text, Record
from core.utils.path_utils import get_data_path

logger = get_logger("bili_audio_sender", "cyan")

#: B站视频链接 / b23 短链（和视频插件保持同一套识别规则）
_BV_LINK_RE = re.compile(r'https?://(?:www\.|m\.)?bilibili\.com/video/(BV[0-9A-Za-z]{10})', re.I)
_B23_RE = re.compile(r'https?://b23\.tv/([0-9A-Za-z]+)')
_BV_ID_RE = re.compile(r'BV[0-9A-Za-z]{10}')

#: 文本收集上限：只用于找链接/匹配原消息，绝不能把 base64 媒体整段拼进来
_MAX_VALUE_LEN = 4096
_MAX_TOTAL_LEN = 65536
_CHAIN_TEXT_KEYS = ("text", "data", "json", "raw", "url", "content", "summary",
                    "qqdocurl", "prompt", "desc", "title", "caption")


def _short_json(value, limit: int = _MAX_VALUE_LEN) -> str:
    """把 dict/list 序列化为 JSON；含超长字符串（base64 等）或总长超限就放弃。"""
    try:
        if isinstance(value, dict):
            if len(value) > 64:
                return ""
            items = value.items()
        elif isinstance(value, (list, tuple)):
            if len(value) > 64:
                return ""
            items = ((None, v) for v in value)
        else:
            return ""
        for key, val in items:
            if isinstance(key, str) and len(key) > 256:
                return ""
            if isinstance(val, str):
                if len(val) > limit:
                    return ""
            elif isinstance(val, (dict, list, tuple)):
                if not _short_json(val, limit):
                    return ""
        text = json.dumps(value, ensure_ascii=False)
        return text if len(text) <= limit else ""
    except Exception:
        return ""


def _collect_chain_text(chain) -> str:
    """收集消息链里所有可能带链接的文本（有长度上限，跳过 base64 大字段）。

    ⚠️ 不能只看 Text 元素：QQ 小程序卡片（com.tencent.miniapp_01）等不是 Text，
    但字段里带着 qqdocurl（B站短链）。这里只取短字段，避免每条图片/贴纸消息
    都把整段 base64 拼进来再跑正则（实测可到几十 ms）。
    """
    parts = []
    total = 0

    def _add(s) -> bool:
        nonlocal total
        if not isinstance(s, str) or not s:
            return True
        if len(s) > _MAX_VALUE_LEN:
            return True
        parts.append(s)
        total += len(s) + 1
        return total < _MAX_TOTAL_LEN

    try:
        items = list(chain or [])
    except Exception:
        return ""
    for ele in items:
        try:
            if isinstance(ele, Text):
                if not _add(getattr(ele, "text", "") or ""):
                    break
                continue
            for key in _CHAIN_TEXT_KEYS:
                v = getattr(ele, key, None)
                if v is None:
                    continue
                if isinstance(v, str):
                    if not _add(v):
                        return "\n".join(parts)
                elif isinstance(v, (dict, list, tuple)):
                    if not _add(_short_json(v)):
                        return "\n".join(parts)
        except Exception:
            continue
    return "\n".join(parts)


def _find_link_in_obj(obj, depth: int = 0):
    """在 raw_message 结构里找 B站链接（只扫短字符串，避免整包 json.dumps）。"""
    if depth > 4:
        return "", ""
    if isinstance(obj, str):
        if len(obj) > _MAX_VALUE_LEN:
            return "", ""
        m = _BV_LINK_RE.search(obj)
        if m:
            return m.group(1), ""
        m2 = _B23_RE.search(obj)
        if m2:
            return "", m2.group(0)
        return "", ""
    if isinstance(obj, dict):
        for v in obj.values():
            bvid, url = _find_link_in_obj(v, depth + 1)
            if bvid or url:
                return bvid, url
        return "", ""
    if isinstance(obj, (list, tuple)):
        for v in obj:
            bvid, url = _find_link_in_obj(v, depth + 1)
            if bvid or url:
                return bvid, url
    return "", ""


def _normalize_text(s: str) -> str:
    """空白归一化：避免「存的时候没 strip、比的时候 strip」导致永远匹配不上。"""
    s = str(s or "")
    if len(s) > 8192:
        s = s[:8192]
    return re.sub(r"\s+", " ", s).strip()


@dataclass
class SendResult:
    """发送结果（替代靠返回文本协议通信，避免 `startswith`/`split` 脆弱解析）。"""
    ok: bool = False
    title: str = ""
    bvid: str = ""
    path: str = ""
    rel: str = ""
    err: str = ""
    llm_text: str = ""
    user_text: str = ""

    @classmethod
    def from_llm_text(cls, text) -> "SendResult":
        text = str(text or "")
        ok = text.startswith("已直接发送")
        title = text.split("《")[1].split("》")[0] if ("《" in text and "》" in text) else ""
        rel = text.split("发送的文件：")[-1].strip() if "发送的文件：" in text else ""
        if ok:
            user = f"🎵 已发送《{title}》语音条" if title else "🎵 已发送语音条"
            return cls(ok=True, title=title, rel=rel, llm_text=text, user_text=user)
        return cls(ok=False, err=text, llm_text=text, user_text=text)

#: 本插件对**所有能发语音条（record）的平台**开放：
#:   * `"QQ"`          —— OneBot 系 QQ 适配器（NapCat / LLOneBot 等）
#:   * `"QQ Official"` —— QQ 官方机器人（需 `qqbot-fullmsg-bridge` 补 file_type=3 / silk）
#:   * `"Telegram"` / `"Discord"` / `"WebChat"` —— 框架适配器原生支持 record
#: 判断依据是事件声明的 `supported_elements`（2.x 回落 `message_types`），
#: 不再写死平台名；不支持 record 的平台会明确提示，不会静默失败。


def _element_names(event) -> list:
    els = getattr(event, "supported_elements", None)
    if els is None:  # 2.x 兼容
        els = getattr(event, "message_types", None) or []
    try:
        return [str(e).strip().lower() for e in (els or [])]
    except Exception:
        return []


def _can_voice(event) -> bool:
    """当前平台是否声明支持发送语音条（record）。"""
    return "record" in _element_names(event)


class BiliAudioTool(BaseTool):
    name = "bili_audio_send"
    description = (
        "下载B站视频音频并发送语音条到当前聊天平台（需适配器支持 record）。"
        "用户要求点歌/播放/下载B站音频/发语音条时调用。"
        "target传B站链接、BV号或歌曲关键词；关键词会返回候选列表，可自行挑选后传bvid直接发送。"
    )
    parameters = {
        "type": "object",
        "properties": {
            "target": {"type": "string", "description": "B站链接、BV号或歌曲搜索关键词（与bvid至少填一个）"},
            "bvid": {"type": "string", "description": "已知BV号（可选，优先于target解析）"},
        },
    }

    def __init__(self, ctx, plugin):
        self.ctx = ctx
        self.plugin = plugin

    async def execute(self, event, target: str = "", bvid: str = "", *args, **kwargs) -> str:
        if not _can_voice(event):
            ok = False
            try:
                ad = self.ctx.adapter_mgr.get_adapter(event.adapter.name)
                ok = await self.plugin._adapter_supports_voice(ad)
            except Exception:
                ok = False
            if not ok:
                return "当前平台不支持发送语音条"
        target = target or ""
        try:
            res = await self.plugin._handle_request(event, target, bvid)
            if isinstance(res, str):
                return res
            return res.llm_text or res.err or "处理失败"
        except bili_dl.BiliError as e:
            return str(e)          # 可读错误（-404/-412 等已翻译），LLM 直接决策
        except Exception as e:
            logger.exception("[bili_audio_sender] tool failed")
            return f"处理失败：{e}"


class BiliAudioSenderPlugin(BasePlugin):
    def __init__(self, ctx, cfg: dict):
        super().__init__(ctx, cfg)
        # 默认值与 schema.json 保持一致
        self.enabled = True
        self.enable_tool = True
        self.enable_command = False
        self.command_words = ["/点歌", "/下音频"]
        self.auto_send_link = False
        self.allowed_users: list[str] = []
        self.allowed_groups: list[str] = []
        self.permission_denied_message = "❌ 权限不足：你不在本功能白名单内"
        self.search_count = 5
        self.auto_pick_top = False
        self.include_desc = False
        self.desc_max_chars = 100
        self.max_seconds = 600
        self.timeout = 60
        self.cookie = ""
        self.proxy_mode = "auto"
        self.cache_dir_str = "files/bili_cache"
        self.max_cache_files = 50
        self.cleanup_count = 20
        self.files_dir: Path | None = None
        # 运行状态（initialize 里重建；测试用 __new__ 构造时按 getattr 防御）
        self._ledger = None
        self._ledger_save_task: asyncio.Task | None = None
        self._active_paths: set[str] = set()
        self._bvid_locks: dict[str, asyncio.Lock] = {}

    async def initialize(self):
        # sid → [ {rid, state, bvid, title, file_rel, match_keys, message_id, text_key, ts, ...} ]
        self._auto_sent: dict[str, list[dict]] = {}
        self._info_cache: dict[str, tuple[float, dict]] = {}   # bvid → (ts, info)
        self._bg_tasks: set[asyncio.Task] = set()
        self._active_paths = set()
        self._bvid_locks = {}
        self._ledger = SentLedger(self._plugin_data_dir(), logger=logger)
        self._ledger_save_task = None

        sec = self.plugin_cfg.get("section_basic", {})
        self.enabled = sec.get("enabled", True)
        self.enable_tool = sec.get("enable_tool", True)
        self.enable_command = sec.get("enable_command", False)
        self.command_words = [str(w).strip() for w in sec.get("command_words", ["/点歌", "/下音频"])
                              if str(w).strip()]
        self.auto_send_link = sec.get("auto_send_link", False)

        perm = self.plugin_cfg.get("section_permission", {})
        self.allowed_users = [str(u).strip() for u in perm.get("allowed_users", []) if str(u).strip()]
        self.allowed_groups = [str(g).strip() for g in perm.get("allowed_groups", []) if str(g).strip()]
        self.permission_denied_message = perm.get(
            "permission_denied_message", "❌ 权限不足：你不在本功能白名单内")

        s = self.plugin_cfg.get("section_search", {})
        self.search_count = max(1, int(s.get("search_count", 5) or 5))
        self.auto_pick_top = s.get("auto_pick_top", False)
        self.include_desc = s.get("include_desc", False)
        self.desc_max_chars = max(1, int(s.get("desc_max_chars", 100) or 100))

        d = self.plugin_cfg.get("section_download", {})
        self.max_seconds = max(0, int(d.get("max_seconds", 600) or 600))
        self.timeout = max(5, int(d.get("timeout", 60) or 60))
        self.cookie = d.get("cookie", "")
        pm = d.get("proxy_mode", "auto")
        self.proxy_mode = pm if pm in bili_dl.PROXY_MODES else "auto"
        self.cache_dir_str = d.get("cache_dir", "files/bili_cache") or "files/bili_cache"
        self.max_cache_files = max(1, int(d.get("max_cache_files", 50) or 50))
        self.cleanup_count = max(1, int(d.get("cleanup_count", 20) or 20))

        self.files_dir = self._safe_cache_dir(self.cache_dir_str)
        self.files_dir.mkdir(parents=True, exist_ok=True)
        self._cleanup_cache()
        logger.info(
            f"[bili_audio_sender] ready | tool={'on' if self.enable_tool else 'off'} "
            f"cmd={'on' if self.enable_command else 'off'} link={'on' if self.auto_send_link else 'off'} "
            f"pick_top={'on' if self.auto_pick_top else 'off'} max_sec={self.max_seconds} "
            f"proxy={self.proxy_mode} cache={self.cache_dir_str}")

    @staticmethod
    def _safe_cache_dir(raw: str) -> Path:
        """缓存目录必须落在 data/ 内（防止绝对路径 / `..` 让清理删到别处）。"""
        raw = str(raw or "").strip() or "files/bili_cache"
        base = Path(get_data_path()).resolve()
        try:
            cand = Path(raw)
            cand = (cand if cand.is_absolute() else base / cand).resolve()
            if cand == base or base in cand.parents:
                return cand
        except Exception:
            pass
        logger.warning("[bili_audio_sender] 缓存目录越出 data/，已回落默认 files/bili_cache: %s", raw)
        return base / "files" / "bili_cache"

    def _plugin_data_dir(self):
        try:
            d = self.ctx.get_plugin_data_dir()
            if d:
                return Path(d)
        except Exception:
            pass
        try:
            return Path(get_data_path()) / "plugin_data" / "bili_audio_sender"
        except Exception:
            return None

    async def terminate(self):
        """取消所有后台发送任务，避免热重载后旧任务继续往会话里发东西。"""
        tasks = [t for t in getattr(self, "_bg_tasks", set()) if not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._bg_tasks = set()
        save_task = getattr(self, "_ledger_save_task", None)
        if save_task is not None and not save_task.done():
            save_task.cancel()
        self._ledger_save_task = None
        led = getattr(self, "_ledger", None)
        if led is not None:
            try:
                await asyncio.to_thread(led.save_sync)
            except Exception:
                pass

    # ---------- 已发送消息台账（供用户引用时给主 LLM 补说明） ----------
    def _record_sent(self, sid, mid, **fields):
        led = getattr(self, "_ledger", None)
        if led is None:
            return
        try:
            led.record(sid, mid, **fields)
            self._schedule_ledger_save()
        except Exception:
            logger.exception("[bili_audio_sender] 记录已发送台账失败（忽略）")

    def _schedule_ledger_save(self):
        """合并写盘：首次立即、2 秒内合并；在后台线程执行，不阻塞发送路径。"""
        task = getattr(self, "_ledger_save_task", None)
        if task is not None and not task.done():
            return
        try:
            self._ledger_save_task = asyncio.create_task(self._save_ledger_later())
        except Exception:
            pass

    async def _save_ledger_later(self):
        try:
            await asyncio.sleep(2.0)
            led = getattr(self, "_ledger", None)
            if led is not None:
                await asyncio.to_thread(led.save_sync)
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.warning("[bili_audio_sender] 台账后台写盘失败（忽略）")

    def _bvid_lock(self, bvid: str) -> asyncio.Lock:
        locks = self._bvid_locks
        lock = locks.get(bvid)
        if lock is None:
            lock = asyncio.Lock()
            locks[bvid] = lock
        if len(locks) > 256:
            for k in [k for k, v in locks.items() if not v.locked() and k != bvid][:128]:
                locks.pop(k, None)
        return lock

    # ---------- 权限（仅命令式入口生效；LLM 工具与链接钩子不受白名单限制） ----------
    def _is_allowed_event(self, event) -> bool:
        if not self.allowed_users and not self.allowed_groups:
            return True
        user_id = group_id = ""
        if hasattr(event, "message"):  # KiraMessageEvent
            msg = event.message
            if msg.sender and getattr(msg.sender, "user_id", None):
                user_id = str(msg.sender.user_id)
            if msg.group:
                group_id = str(getattr(msg.group, "group_id", ""))
        elif getattr(event, "messages", None):  # KiraMessageBatchEvent
            last = event.messages[-1]
            if last.sender and getattr(last.sender, "user_id", None):
                user_id = str(last.sender.user_id)
            if last.group:
                group_id = str(getattr(last.group, "group_id", ""))
        if self.allowed_users and (not user_id or user_id not in self.allowed_users):
            return False
        if self.allowed_groups and (not group_id or group_id not in self.allowed_groups):
            return False
        return True

    @staticmethod
    def _get_sid(event) -> str:
        sid = getattr(event, "sid", None)
        if sid:
            return sid
        if getattr(event, "session", None) and getattr(event.session, "sid", None):
            return event.session.sid
        last = event.messages[-1]
        adapter = event.adapter.name if event.adapter else "qq"
        if getattr(last, "group", None) and last.group:
            return f"{adapter}:gm:{last.group.group_id}"
        return f"{adapter}:dm:{last.sender.user_id}"

    def _find_cache(self, bvid: str) -> Path | None:
        if self.files_dir is None:
            return None
        bv = str(bvid or "").strip()
        if not _BV_ID_RE.fullmatch(bv):
            return None
        try:
            for f in self.files_dir.iterdir():
                if not f.is_file():
                    continue
                if f.name.startswith(bv + "_") and f.name.endswith(".m4a") \
                        and f.stat().st_size > 0:
                    return f
        except Exception:
            return None
        return None

    async def _adapter_supports_voice(self, ad) -> bool:
        """适配器是否声明支持发送 record（3.x 能力元数据，2.x 回落 message_types）。"""
        if ad is None:
            return False
        try:
            from core.adapter.capabilities import IMCapability
            cap = ad.get_capability(IMCapability)
        except Exception:
            cap = getattr(ad, "im", None) or ad
        try:
            meta = await cap.get_message_metadata()
            els = getattr(meta, "supported_elements", None) or []
            return "record" in {str(e).strip().lower() for e in els}
        except Exception:
            pass
        try:
            els = getattr(ad, "message_types", None) or []
            return "record" in {str(e).strip().lower() for e in els}
        except Exception:
            return False

    def _cleanup_cache(self) -> None:
        """缓存文件超过 max_cache_files 时，按修改时间删除最旧的 cleanup_count 个。

        跳过正在发送的文件（`_active_paths`）与最近 2 分钟内写入的文件，
        避免把另一个任务刚下载/正在读的音频删掉。
        """
        try:
            if self.files_dir is None or not self.files_dir.exists():
                return
            now = time.time()
            active = {str(Path(p).resolve()) for p in getattr(self, "_active_paths", set())}
            files = []
            for f in self.files_dir.iterdir():
                if not f.is_file():
                    continue
                try:
                    if str(f.resolve()) in active:
                        continue
                    if now - f.stat().st_mtime < 120:
                        continue
                except Exception:
                    continue
                files.append(f)
            if len(files) <= self.max_cache_files:
                return
            files.sort(key=lambda f: f.stat().st_mtime)
            to_delete = files[:self.cleanup_count]
            deleted = 0
            for f in to_delete:
                try:
                    f.unlink()
                    deleted += 1
                except Exception:
                    logger.warning(f"[bili_audio_sender] 清理旧缓存失败 {f}")
            logger.info(f"[bili_audio_sender] 缓存清理：删除 {deleted} 个旧文件，剩余 {len(files) - deleted} 个")
        except Exception:
            logger.warning("[bili_audio_sender] 缓存清理异常")

    # ---------- 入口 A：LLM 工具注入 ----------
    @on.llm_request(priority=Priority.HIGH)
    async def inject_tool(self, event, req: LLMRequest, *_):
        if not self.enabled or not self.enable_tool:
            return
        try:
            req.tool_set.add(BiliAudioTool(ctx=self.ctx, plugin=self))
        except Exception:
            logger.exception("[bili_audio_sender] tool inject failed")

    # ---------- 入口 B：命令词钩子 ----------
    @on.im_message(priority=Priority.HIGH)
    async def handle_command(self, event: KiraMessageEvent, *_):
        if not self.enabled or not self.enable_command or not _can_voice(event):
            return
        text = "".join(e.text for e in event.message.chain if isinstance(e, Text)).strip()
        if not text:
            return
        if not any(text == c or text.startswith(c + " ") for c in self.command_words):
            return
        if not self._is_allowed_event(event):
            event.discard(force=True)
            event.stop()
            # 拒绝提示也放后台：钩子里不等待任何网络发送
            self._spawn(self._send_text(event.session.sid, self.permission_denied_message),
                        name="bili_deny")
            return
        args = text.split(maxsplit=1)
        target = args[1].strip() if len(args) > 1 else ""
        sid = event.session.sid
        # 命令不需要进 LLM：先让事件出队，再后台下载/发送，避免阻塞消息总线
        event.discard(force=True)
        event.stop()
        self._spawn(self._command_do(event, sid, target), name="bili_cmd")

    async def _send_text(self, sid: str, text: str):
        try:
            await self.ctx.send_message_chain(sid, MessageChain([Text(str(text))]))
        except Exception:
            logger.warning("[bili_audio_sender] 发送文本失败")

    async def _command_do(self, event, sid: str, target: str):
        """命令式入口的后台执行体（输出顺序与旧版一致：先语音条，后结果文案）。"""
        try:
            res = await self._handle_request(event, target, "", trigger="command")
        except bili_dl.BiliError as e:
            res = SendResult(ok=False, err=str(e), llm_text=str(e), user_text=f"点歌失败：{e}")
        except Exception as e:
            logger.exception("[bili_audio_sender] command failed")
            res = SendResult(ok=False, err=str(e), llm_text=str(e), user_text=f"点歌失败：{e}")
        if isinstance(res, str):
            res = SendResult.from_llm_text(res)
        # 命令路径只发用户向文案（不再把“你无需再次发送…”发给群友）
        await self._send_text(sid, res.user_text or res.llm_text or res.err or "点歌失败")

    # ---------- 入口 C：链接钩子（0 token，非阻塞） ----------
    @staticmethod
    def _msg_id(event) -> str:
        """取消息 ID（用于在上下文里精确定位原消息）。"""
        try:
            for holder in (getattr(event, "message", None), event):
                if holder is None:
                    continue
                v = getattr(holder, "message_id", None)
                if v:
                    return str(v)
        except Exception:
            pass
        return ""

    @staticmethod
    def _is_self_message(event) -> bool:
        """防御：bot 自己发的消息（部分实现会上报）不能再触发自动发送。"""
        try:
            msg = getattr(event, "message", None)
            if msg is None:
                return False
            self_id = str(getattr(msg, "self_id", "") or "")
            sender = getattr(msg, "sender", None)
            sender_id = str(getattr(sender, "user_id", "") or "")
            if self_id and sender_id and self_id == sender_id:
                return True
            raw = getattr(msg, "raw_message", None)
            if isinstance(raw, dict) and str(raw.get("post_type") or "") == "message_sent":
                return True
        except Exception:
            pass
        return False

    def _spawn(self, coro, name: str = ""):
        t = asyncio.create_task(coro, name=name or "bili_bg")
        self._bg_tasks.add(t)

        def _done(task, _name=name or "bili_bg"):
            self._bg_tasks.discard(task)
            if task.cancelled():
                return
            exc = task.exception()
            if exc is not None:
                logger.warning("[bili_audio_sender] 后台任务异常(%s): %s", _name, exc)

        t.add_done_callback(_done)
        return t

    def _prune_state(self):
        """清理过期记录：标注 5 分钟、info 缓存 1 小时 / 最多 200 条。"""
        now = time.time()
        for sid, recs in list(self._auto_sent.items()):
            if isinstance(recs, dict):
                recs = [recs]
            kept = [r for r in recs if now - float(r.get("ts") or 0) <= 300]
            if kept:
                self._auto_sent[sid] = kept
            else:
                self._auto_sent.pop(sid, None)
        self._prune_info_cache(now)

    def _prune_info_cache(self, now: float | None = None):
        now = time.time() if now is None else now
        for bvid, (ts, _info) in list(self._info_cache.items()):
            if now - float(ts) > 3600:
                self._info_cache.pop(bvid, None)
        if len(self._info_cache) > 200:
            for bvid, _ in sorted(self._info_cache.items(),
                                  key=lambda kv: kv[1][0])[:len(self._info_cache) - 200]:
                self._info_cache.pop(bvid, None)

    def _cache_info(self, bvid: str, info: dict) -> None:
        """写 info 缓存并顺手裁剪（auto_send_link 关闭时也能保证有界）。"""
        self._info_cache[bvid] = (time.time(), info)
        self._prune_info_cache()

    @on.im_message(priority=Priority.HIGH)
    async def handle_link(self, event: KiraMessageEvent, *_):
        """检测到 B站链接 → **立即登记** pending 记录 + 后台发送（0 await / 0 阻塞）。

        ⚠️ 记录必须在消息进入 batch 之前写好：框架默认 debounce 1.5s 后就发 LLM
        请求，而下载通常要几秒。等发送完成再写记录会永远赶不上（视频插件踩过）。
        """
        if not self.enabled or not self.auto_send_link or not _can_voice(event):
            return
        # 插件自己的 publish_notice（is_notice=True）不触发自动发送（避免自循环）
        if getattr(getattr(event, "message", None), "is_notice", False):
            return
        if self._is_self_message(event):
            return
        sid = getattr(event.session, "sid", "") or ""
        if not sid:
            return
        self._prune_state()

        chain = getattr(event.message, "chain", None)
        text = _collect_chain_text(chain)
        bvid = ""
        short_url = ""
        if "bilibili" in text or "b23.tv" in text:
            m = _BV_LINK_RE.search(text)
            if m:
                bvid = m.group(1)
                if bvid[:2].lower() == "bv":
                    bvid = "BV" + bvid[2:]
            if not bvid:
                m2 = _B23_RE.search(text)
                if m2:
                    short_url = m2.group(0)
        # 兜底：raw_message（只在链里有非 Text 元素时才扫；只查短字符串，不整包 dumps）
        if not bvid and not short_url:
            try:
                items = list(chain or [])
                if any(not isinstance(ele, Text) for ele in items):
                    raw = getattr(event, "raw_message", None)
                    if raw is None and hasattr(event, "message"):
                        raw = getattr(event.message, "raw_message", None)
                    if raw is None and hasattr(event, "message"):
                        raw = getattr(event.message, "source_message", None)
                    if raw is not None:
                        b2, u2 = _find_link_in_obj(raw)
                        bvid = b2 or ""
                        short_url = u2 or ""
            except Exception:
                pass
        if not bvid and not short_url:
            return

        match_keys = []
        if bvid:
            match_keys.append(bvid)
        m2 = re.search(r'b23\.tv/([0-9A-Za-z]+)', text)
        if m2:
            match_keys.append(m2.group(1))
        if short_url:
            match_keys.append(short_url)
        match_keys = list(dict.fromkeys(match_keys))

        rid = uuid.uuid4().hex
        recs = self._auto_sent.setdefault(sid, [])
        if isinstance(recs, dict):   # 兼容旧结构/旧测试
            recs = [recs]
            self._auto_sent[sid] = recs
        recs.append({
            "rid": rid, "state": "pending", "bvid": bvid, "title": "", "file_rel": "",
            "match_keys": match_keys, "message_id": self._msg_id(event),
            "text_key": _normalize_text(text), "ts": time.time(),
            "injected": False, "attempted": False,
            "source": short_url or bvid, "trigger": "link",
        })
        if len(recs) > 8:            # 每会话只留最近 8 条，防止无界
            del recs[: len(recs) - 8]
        logger.info("[bili_audio_sender] 检测到B站链接，后台发送: %s（sid=%s）",
                    bvid or short_url, sid)
        self._spawn(self._auto_send_do(rid, bvid, short_url, sid),
                    name=f"bili_auto_{rid[:8]}")

    async def _auto_send_do(self, rid: str, bvid: str, short_url: str, sid: str):
        """后台发送：先解析短链，再下载/发送，最后把状态推进到 sent / failed。"""
        def _rec() -> dict:
            recs = self._auto_sent.get(sid) or []
            if isinstance(recs, dict):
                recs = [recs]
            for r in recs:
                if isinstance(r, dict) and r.get("rid") == rid:
                    return r
            return {}

        try:
            if not bvid and short_url:
                try:
                    bvid = await bili_dl.extract_bvid(short_url, self.timeout, self.proxy_mode)
                except Exception as e:
                    logger.info("[bili_audio_sender] b23 解析失败: %s (%s)", short_url, e)
                    bvid = ""
            if not bvid:
                rec = _rec()
                if rec:
                    rec.update(state="failed", reason="短链解析失败", ts=time.time())
                return
            rec = _rec()
            if rec:
                rec["bvid"] = bvid
                keys = list(rec.get("match_keys") or [])
                if bvid not in keys:
                    keys.append(bvid)
                rec["match_keys"] = keys

            # 预取标题：让 1.5s 时的标注尽量带上《标题》；失败不影响发送。
            # _download_and_send 会命中同一份 info 缓存，不会重复请求。
            try:
                cached_info = self._info_cache.get(bvid)
                if cached_info and time.time() - float(cached_info[0]) < 3600:
                    info = cached_info[1]
                else:
                    # 限时 8 秒：只是给标注补标题，慢网不能拖住后台发送
                    info = await bili_dl.get_info(bvid, self.cookie,
                                                  min(self.timeout, 8), self.proxy_mode)
                    self._cache_info(bvid, info)
                if rec and info.get("title"):
                    rec["title"] = str(info["title"])
            except Exception:
                pass

            res = await self._download_and_send(sid, bvid, trigger="link",
                                                source=short_url or bvid)
            if isinstance(res, str):
                res = SendResult.from_llm_text(res)
            rec = _rec()
            if res.ok:
                if rec:
                    rec.update(state="sent", bvid=bvid,
                               title=res.title or rec.get("title") or bvid,
                               file_rel=res.rel, ts=time.time())
            else:
                reason = res.err or res.llm_text or "未知原因"
                if rec:
                    rec.update(state="failed", reason=str(reason)[:120], ts=time.time())
                # 自动发送是后台行为：失败**只记日志**，不往会话里发消息
                logger.warning("[bili_audio_sender] auto_send 未成功: %s", str(reason)[:200])
        except bili_dl.BiliError as e:
            rec = _rec()
            if rec:
                rec.update(state="failed", reason=str(e)[:120], ts=time.time())
            logger.warning("[bili_audio_sender] auto_send 下载失败: %s", e)
        except Exception:
            logger.exception("[bili_audio_sender] link hook failed")
            rec = _rec()
            if rec:
                rec.update(state="failed", reason="内部异常", ts=time.time())

    # ---------- 入口 D：已直发的 LLM 上下文标注 ----------
    @staticmethod
    def _auto_sent_note(sent: dict) -> str:
        state = str(sent.get("state") or "")
        title = str(sent.get("title") or "")
        label = f"《{title}》" if title else ""
        if state == "failed":
            return f"\n[系统提示：该链接自动转语音失败（{sent.get('reason') or '未知原因'}）]"
        if state == "pending":
            # 不宣称“已发送”：下载失败时历史里不会留下假事实
            return f"\n[系统提示：该链接{label}已由插件接管，将自动转为语音条发送]"
        file_rel = str(sent.get("file_rel") or "")
        tail = f"（{file_rel}）" if file_rel else ""
        return f"\n[系统提示：该链接{label}已自动转为语音条发送{tail}]"

    @staticmethod
    def _message_prompt_pairs(event, req):
        pairs = []
        prompts = getattr(req, "user_prompt", None) or []
        prompt_idx = 0
        for msg in getattr(event, "messages", None) or []:
            while prompt_idx < len(prompts) and not (
                    getattr(prompts[prompt_idx], "name", None) == "message"
                    and getattr(prompts[prompt_idx], "source", None) == "system"):
                prompt_idx += 1
            if prompt_idx >= len(prompts):
                break
            pairs.append((msg, prompts[prompt_idx]))
            prompt_idx += 1
        return pairs

    @on.llm_request(priority=Priority.LOW - 5)
    async def inject_auto_sent_note(self, event: KiraMessageBatchEvent, req: LLMRequest, *_):
        if not self.enabled:
            return
        sid = getattr(event.session, "sid", None)
        if not sid:
            return
        recs = self._auto_sent.get(sid)
        if not recs:
            return
        if isinstance(recs, dict):
            recs = [recs]
            self._auto_sent[sid] = recs
        now = time.time()
        recs = [r for r in recs
                if isinstance(r, dict) and now - float(r.get("ts") or 0) <= 300]
        if not recs:
            self._auto_sent.pop(sid, None)
            return
        self._auto_sent[sid] = recs
        pairs = self._message_prompt_pairs(event, req)
        if not pairs:
            return
        consumed = set()
        for rec in recs:
            note = self._auto_sent_note(rec)
            if not note:
                continue
            keys = [k for k in (rec.get("match_keys") or []) if k]
            want_mid = str(rec.get("message_id") or "")
            text_key = rec.get("text_key") or ""
            cross_turn = bool(rec.get("attempted"))
            hit = False
            for msg, p in pairs:
                if not isinstance(getattr(p, "content", None), str):
                    continue
                if want_mid and want_mid == self._msg_id(msg):
                    hit = True
                elif not cross_turn:
                    # 优先用框架已渲染好的 message_str（不含 base64），没有再回落截断收集
                    msg_text = getattr(msg, "message_str", None) or ""
                    if not msg_text:
                        msg_text = _collect_chain_text(getattr(msg, "chain", None))
                    if text_key and _normalize_text(msg_text) == text_key:
                        hit = True
                    elif any(k in msg_text for k in keys):
                        hit = True
                if hit:
                    if note not in p.content:
                        p.content += note
                    logger.info("[bili_audio_sender] 已在上下文里标注「自动转语音」: %s",
                                rec.get("bvid") or (keys[0] if keys else "?"))
                    if (rec.get("state") or "") != "pending":
                        consumed.add(rec.get("rid"))
                    else:
                        rec["injected"] = True
                    rec["attempted"] = True   # 同轮机会已用，跨轮只按 message_id
                    break
            if not hit:
                # 本轮没匹配到不丢记录（跨轮只按 message_id 精确匹配，TTL 兜底）
                rec["attempted"] = True
        if consumed:
            kept = [r for r in recs
                    if not (r.get("rid") in consumed and (r.get("state") or "") != "pending")]
            if kept:
                self._auto_sent[sid] = kept
            else:
                self._auto_sent.pop(sid, None)

    # ---------- 入口 E：用户引用已发送语音条时的说明 ----------
    @staticmethod
    def _quoted_kind_ok(ent: dict, reply) -> bool:
        rc = getattr(reply, "chain", None)
        if not rc:
            return True
        kinds = set()
        try:
            for ele in rc:
                name = type(ele).__name__
                if name == "Video":
                    kinds.add("video")
                elif name == "Record":
                    kinds.add("voice")
        except Exception:
            return True
        if not kinds:
            return True
        return str(ent.get("kind") or "") in kinds

    def _quoted_entry(self, sid: str, reply):
        led = getattr(self, "_ledger", None)
        if led is None:
            return None
        mid = str(getattr(reply, "message_id", "") or "")
        adapter_prefix = str(sid or "").split(":", 1)[0]
        ent = led.lookup(sid, mid, adapter_prefix=adapter_prefix) if mid else None
        if ent is not None:
            return ent
        # 兜底：引用内容里的短字段（Video/Record 的 name/file；跳过 base64）
        rc = getattr(reply, "chain", None)
        if not rc:
            return None
        bvid = ""
        name = ""
        try:
            for ele in rc:
                if type(ele).__name__ not in ("Video", "Record"):
                    continue
                for key in ("name", "file"):
                    v = getattr(ele, key, None)
                    if not isinstance(v, str) or not v or len(v) > 512:
                        continue
                    if v.startswith("data:") or v.startswith("base64://"):
                        continue
                    m = _BV_ID_RE.search(v)
                    if m and not bvid:
                        bvid = m.group(0)
                    if key == "name" and not name:
                        name = v
        except Exception:
            pass
        if bvid or name:
            return led.lookup(sid, "", adapter_prefix=adapter_prefix, bvid=bvid, name=name)
        return None

    @staticmethod
    def _quote_note(ent: dict) -> str:
        title = str(ent.get("title") or "")
        label = f"《{title}》" if title else ""
        bvid = str(ent.get("bvid") or "")
        bv = f"（{bvid}）" if bvid else ""
        return f"[系统提示：被引用的语音条{label}是插件此前根据 B站链接{bv}自动转为语音条发送的]"

    @on.llm_request(priority=Priority.LOW - 5)
    async def inject_quoted_note(self, event: KiraMessageBatchEvent, req: LLMRequest, *_):
        """用户引用 bot 已发送的语音条时，在当轮消息末尾补说明（不唤醒新回合）。"""
        if not self.enabled:
            return
        if getattr(self, "_ledger", None) is None:
            return
        sid = getattr(event.session, "sid", None) or ""
        if not sid:
            return
        try:
            pairs = self._message_prompt_pairs(event, req)
        except Exception:
            return
        for msg, p in pairs:
            if not isinstance(getattr(p, "content", None), str):
                continue
            try:
                chain = list(getattr(msg, "chain", None) or [])
            except Exception:
                continue
            for ele in chain:
                if type(ele).__name__ != "Reply":
                    continue
                try:
                    ent = self._quoted_entry(sid, ele)
                    if ent is None or not self._quoted_kind_ok(ent, ele):
                        continue
                    note = self._quote_note(ent)
                except Exception:
                    continue
                if not note:
                    continue
                target = p
                mid = str(getattr(ele, "message_id", "") or "")
                if mid and f"[Reply ID: {mid}" not in p.content:
                    for _, pp in pairs:
                        if isinstance(getattr(pp, "content", None), str) and \
                                f"[Reply ID: {mid}" in pp.content:
                            target = pp
                            break
                if note in (target.content or ""):
                    continue
                target.content = (target.content or "") + "\n" + note

    # ---------- 核心处理 ----------
    async def _handle_request(self, event, target: str, bvid: str, *, trigger: str = "tool"):
        sid = self._get_sid(event)
        if bvid:
            bv = str(bvid).strip()
            if not _BV_ID_RE.fullmatch(bv):
                msg = "BV号格式不正确（应为 BV + 10 位字母数字）"
                return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)
            return await self._download_and_send(sid, bv, trigger=trigger, source=bv)
        link_bvid = await bili_dl.extract_bvid(target or "", self.timeout, self.proxy_mode)
        if link_bvid:
            return await self._download_and_send(sid, link_bvid, trigger=trigger,
                                                 source=target or link_bvid)
        keyword = (target or "").strip()
        if not keyword:
            msg = "请提供B站链接、BV号或歌曲关键词"
            return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)
        if self.auto_pick_top:
            items = await bili_dl.search(keyword, 5, self.cookie, self.proxy_mode)
            if not items:
                msg = f"B站未找到「{keyword}」相关视频"
                return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)
            top = max(items, key=lambda x: x.get("play", 0))
            return await self._download_and_send(sid, top["bvid"], trigger=trigger,
                                                 source=keyword)
        text = await self._search_and_pick(event, keyword)
        return SendResult(ok=False, llm_text=text, user_text=text)

    async def _search_and_pick(self, event, keyword: str) -> str:
        items = await bili_dl.search(keyword, self.search_count, self.cookie, self.proxy_mode)
        if not items:
            return f"B站未找到「{keyword}」相关视频"
        lines = []
        for i, it in enumerate(items, 1):
            lines.append(f"{i}. {it['title']}｜{it['author']}｜{it['bvid']}")
            if self.include_desc and it.get("desc"):
                lines.append(f"   简介：{it['desc'][:self.desc_max_chars]}")
        lines.append("可直接传 bvid 再次调用直接发送，或展示候选让用户选择。")
        return "B站搜索「" + keyword + "」结果：\n" + "\n".join(lines)

    def _official_bridge_ready(self, ad) -> bool:
        """QQ 官方适配器是否已装上 qqbot-fullmsg-bridge 的媒体补丁。

        核心官方适配器不认 `Record`（`_text_content` 会填
        `[Unsupported message element]`，且 media 白名单只有 File/Image）。
        没装桥接时宁可明确报错，也不能把占位文本当语音条发出去。
        """
        if ad is None:
            return False
        try:
            from core.adapter.capabilities import IMCapability
            cap = ad.get_capability(IMCapability)
        except Exception:
            cap = getattr(ad, "im", None) or ad
        return (bool(getattr(getattr(cap, "_upload_file", None), "_kira_bridge_ftype", False))
                and "_send_message" in getattr(cap, "__dict__", {}))

    async def _download_and_send(self, sid: str, bvid: str, *, trigger: str = "tool",
                                 source: str = "") -> SendResult:
        bvid = str(bvid or "").strip()
        if not _BV_ID_RE.fullmatch(bvid):
            msg = "BV号格式不正确（应为 BV + 10 位字母数字）"
            return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)
        # QQ 官方：没有桥接时明确拒绝（放在最前面，避免白下载一首发不出去的音频）
        ad = None
        try:
            ad = self.ctx.adapter_mgr.get_adapter(str(sid).split(":", 1)[0])
        except Exception:
            ad = None
        platform = str(getattr(getattr(ad, "info", None), "platform", "") or "").strip().lower()
        if platform == "qq official" and not self._official_bridge_ready(ad):
            msg = ("发送失败：QQ 官方机器人需要安装 qqbot-fullmsg-bridge 才能发送语音条"
                   "（核心适配器不支持 Record 元素）")
            return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)

        async with self._bvid_lock(bvid):
            self._cleanup_cache()
            path = self._find_cache(bvid)

            # info 缓存：同一 BV 1 小时内重复点歌 / 重新发送不再走网络
            info = None
            cached = self._info_cache.get(bvid)
            if cached and time.time() - float(cached[0]) < 3600:
                info = cached[1]
            if info is None:
                try:
                    info = await bili_dl.get_info(bvid, self.cookie, self.timeout, self.proxy_mode)
                    self._cache_info(bvid, info)
                except Exception:
                    if path is None:
                        raise
                    # 已有缓存音频：网络暂时不可用也照发，标题退化为 BV 号
                    info = {"title": bvid, "duration": 0, "desc": ""}
                    logger.warning("[bili_audio_sender] get_info 失败，使用缓存文件继续发送: %s", bvid)

            if path is None:
                if self.max_seconds and info["duration"] > self.max_seconds:
                    msg = f"视频时长 {info['duration']}s 超过上限 {self.max_seconds}s，未下载"
                    return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)
                path, _ = await bili_dl.download(bvid, self.files_dir, info=info,
                                                 cookie=self.cookie, timeout=self.timeout,
                                                 proxy_mode=self.proxy_mode)

            title, desc = info["title"], info["desc"]
            chain = MessageChain([Record(record=str(path), name=Path(path).name)])
            active_key = str(Path(path).resolve())
            self._active_paths.add(active_key)
            try:
                result = await self.ctx.send_message_chain(sid, chain)
            finally:
                self._active_paths.discard(active_key)
            err = str(result.err or "") if not result.ok else ""
            # NapCat 长语音发送可能报"超时"但消息实际已送达：超时不当失败报给 LLM，仅记日志
            if not result.ok and "超时" not in err:
                msg = f"发送失败：{err}"
                return SendResult(ok=False, err=msg, llm_text=msg, user_text=msg)
            if not result.ok:
                logger.warning(f"[bili_audio_sender] send reported timeout but may have delivered: {err}")
            # 记录台账：用户引用这条语音条时，主 LLM 能知道它为什么发出
            self._record_sent(sid, getattr(result, "message_id", None),
                              kind="voice", title=title, bvid=bvid,
                              name=Path(path).name, trigger=trigger, source=source or bvid)
            extra = f"\n简介：{desc[:self.desc_max_chars]}" if (self.include_desc and desc) else ""
            try:
                rel = f"data/{Path(path).resolve().relative_to(Path(get_data_path()).resolve()).as_posix()}"
            except ValueError:
                # cache_dir 配成绝对路径（不在 data/ 下）时不能崩：发送已经成功了
                rel = str(path)
            llm_text = (
                f"已直接发送语音条：《{title}》{extra}\n"
                "已发送完毕，你无需再次发送，也无需使用 <file> 标签，只需简单回应用户。\n"
                f"发送的文件：{rel}"
            )
            return SendResult(ok=True, title=title, bvid=bvid, path=str(path), rel=rel,
                              llm_text=llm_text, user_text=f"🎵 已发送《{title}》语音条")
