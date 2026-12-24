"""宸綱的心理醫生 — LINE Messaging API webhook server.

設定（環境變數，不要把密鑰寫進程式碼）:
    LINE_CHANNEL_SECRET        LINE Developers 後台的 Channel secret
    LINE_CHANNEL_ACCESS_TOKEN  LINE Developers 後台的 Channel access token
    AI_PROVIDER                openai 或 anthropic（預設 openai）
    AI_API_KEY                 AI 服務的 API 金鑰；未設定時只用規則回覆
    AI_MODEL                   選填，預設 openai: gpt-4o-mini /
                               anthropic: claude-haiku-4-5
    UPSTASH_REDIS_REST_URL     選填，長期記憶（未設定用記憶體，重啟清空）
    UPSTASH_REDIS_REST_TOKEN   選填，Upstash Redis REST token
    POKE_TOKEN                 選填，/poke-vincent、/summary、/debug 端點驗證 token

行為:
    - 驗證 X-Line-Signature，驗證失敗回 400。
    - 群組/聊天室所有文字訊息都默默記錄進長期記憶（含發話者顯示名稱），
      不回覆、不打擾；被 @提及、訊息含「發言人」/「轉型正義」，
      或引用回覆機器人自己的訊息（quotedMessageId 命中）才回覆，
      回覆時依完整群組對話 + 長期摘要歸納分析。
      只 tag 沒其他文字（或引用+tag）也回覆，依引用內容/最近記錄
      回答最近未答的問題（如踢人：機器人沒權限，幽默整頓點名）。
    - 主動插話：群組累計 30 則未插話訊息時，用 push 主動插一句，
      兩次至少間隔 10 分鐘。
    - 個人聊天：一律回覆。
    - 回覆優先序：代發言 > AI 回覆 > 規則 fallback（AI 失敗時）。
      約嗎/邀約/承諾/價格等都交 AI 聰明即興、自己做決定式回覆，
      不提及宸綱/Chang 本人，不說等本人確認。
    - AI 的 system prompt 是 style_guide.md 全文；長期記憶存 Upstash
      （summary + 最近 300 則 history，全部原文另存 archive 不丟），未設定時用記憶體。
    - join 事件（被加入群組/聊天室）：發歡迎訊息。
    - 程式只做傳輸/記錄/tag 轉換：把人格指南（system prompt）+
      事實（現在時間、群組名單、對這群人的長期了解）+ 帶時間與發話者的完整
      最近記錄餵 Claude，判斷與說法（回什麼、總結什麼、點誰）全交
      Claude 融會貫通；程式不做沉默判斷、不檢查句型、不補 @名字。
      唯一保留的轉換：Claude 寫的 @名字 在送出時轉成 LINE 真 tag
      （已知 userId；未知維持文字）。成員 userId 從發言/被 tag/
      members/ids 學到存起來，只為 tag 轉換。
    - GET /summary?token=...（外部定時器每 6 小時敲，force=1 立即敲）：
      掃群組記憶，餵 Claude 自主說話並 push；1 小時內已敲過跳過。
"""

import base64
import hashlib
import hmac
import json
import os
import re
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

try:
    from zoneinfo import ZoneInfo

    TAIPEI_TZ = ZoneInfo("Asia/Taipei")
except Exception:  # 無 tzdata 時退回固定 UTC+8（台灣無夏令時間）
    TAIPEI_TZ = timezone(timedelta(hours=8), "Asia/Taipei")

import requests
from flask import Flask, abort, request

app = Flask(__name__)

CHANNEL_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
CHANNEL_ACCESS_TOKEN = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "")
LINE_REPLY_URL = "https://api.line.me/v2/bot/message/reply"
LINE_PUSH_URL = "https://api.line.me/v2/bot/message/push"
BOT_NAME = "宸綱的心理醫生"

AI_PROVIDER = os.environ.get("AI_PROVIDER", "openai").strip().lower()
AI_API_KEY = os.environ.get("AI_API_KEY", "")
_DEFAULT_MODELS = {"openai": "gpt-4o-mini", "anthropic": "claude-haiku-4-5"}
AI_MODEL = os.environ.get("AI_MODEL", "") or _DEFAULT_MODELS.get(AI_PROVIDER, "")
AI_MAX_TOKENS = 6000  # 2026-12-24 Chang 要求移除限制：思考+長回覆都放行
AI_TIMEOUT_SECONDS = 45  # LINE replyToken 約 1 分鐘時效，查資料需要時間，留緩衝

UPSTASH_REDIS_REST_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_REDIS_REST_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "")
UPSTASH_TIMEOUT_SECONDS = 5
HISTORY_MAX = 300      # 狀態裡保留最近 300 則供回話；全部原文另存 archive 不丟
HISTORY_KEEP_AFTER_SUMMARY = 200
HISTORY_FEED_LIMIT = 200  # 回話餵最近 200 則完整記錄（含機器人自己講的）

# 主動插話已取消（2026-12-21 Chang 要求：只有提到 Jack綱/月工/宸綱/綱哥
# 才跳出來回，見下方六小時檢查）。門檻保留供日後重開，開關關閉時不插話。
INTERJECT_ENABLED = False
INTERJECT_THRESHOLD = 30
INTERJECT_COOLDOWN_SECONDS = 10 * 60

# /summary 防重複窗口：距上次跳出來回未滿此秒數的群組跳過
# （防定時器重敲/手動重打造成洗版燒額度；外部定時器仍每 6 小時敲）。
SUMMARY_DEDUP_SECONDS = 1 * 3600
# 六小時回覆已取消，改為每 6 小時檢查一次：過去 6 小時內群組有人提到
# Jack綱/月工/宸綱/綱哥、且那次提及還沒回過，才跳出來回；沒提到就安靜。
# Jack綱自己說的話與機器人自己的訊息不算「有人提到」。
SUMMARY_WINDOW_SECONDS = 6 * 3600
SUMMARY_KEYWORDS = ("jack綱", "jack 綱", "月工", "宸綱", "綱哥")
SUMMARY_FALLBACK = "好 你再想想"
# 成員清單同步節流（只為 @名字 轉真 tag 學 userId）
MEMBERS_SYNC_INTERVAL_SECONDS = 3600

WELCOME_MESSAGE = "我是宸綱的心理醫生"

# 群組名單（使用者提供）：只是餵給 Claude 的事實，判斷與點名全交
# Claude 依人格指南+聊天記錄決定，程式不做沉默判斷。
SEED_ROSTER = ("Vincent", "亞斯伯", "公魔", "吃素的", "嘲凱", "Jack綱")

# 暱稱對照（使用者截圖提供）：群組暱稱 -> LINE 顯示名稱。
# Claude 叫人用暱稱（@亞斯伯），送出時程式用顯示名稱找已學到的
# userId 轉真 tag，不必等群組裡再 tag 一次學別名。
SEED_ALIASES = {
    "亞斯伯": "楊雅丞",
    "公魔": "Tony",
    "吃素的": "Allen 蔡睿豪",
    "嘲凱": "Roy 朝凱",
    "Vincent": "Vincent",
}

# 顯示名稱 -> 暱稱：餵 Claude 前把記錄/事實裡的顯示名稱換成暱稱，
# 讓他用同一套名字判斷誰說過話（記錄存的仍是顯示名稱，不動儲存）。
DISPLAY_TO_NICKNAME = {display: nickname
                       for nickname, display in SEED_ALIASES.items()
                       if nickname != display}


def _nickname(name: str) -> str:
    """顯示名稱換暱稱；不在對照表就原樣回傳。"""
    return DISPLAY_TO_NICKNAME.get((name or "").strip(), name)


def _nicknamed_text(text: str) -> str:
    """把文字裡出現的顯示名稱換成暱稱（發話者前綴、@提及、內文提及）。
    英文顯示名稱用字界比對，避免誤傷含相同字母的英文字。"""
    result = text or ""
    for display, nickname in sorted(DISPLAY_TO_NICKNAME.items(),
                                    key=lambda kv: len(kv[0]), reverse=True):
        if display.isascii():
            result = re.sub(r"(?<![A-Za-z0-9_])" + re.escape(display)
                            + r"(?![A-Za-z0-9_])", nickname, result)
        else:
            result = result.replace(display, nickname)
    return result

# 2026-12-24 Chang 要求限制全移除：不再有敏感詞/身分固定攔截，全部交 AI 自己回。

INTERJECT_FALLBACK = "好 你們聊到這 我只問一句 你真的這麼認為嗎？"
POKE_TOKEN = os.environ.get("POKE_TOKEN", "")
POKE_VINCENT_FALLBACK = ("好 Vincent 人家罵我垃圾Ai 你補一句白痴 "
                         "整頓先從我不狀況外開始 你再想想 下一句誰先冷靜")


def _load_system_prompt() -> str:
    """system prompt = style_guide.md 全文，不加任何補充指令。"""
    guide_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "style_guide.md")
    try:
        with open(guide_path, encoding="utf-8") as f:
            return f.read()
    except OSError:
        app.logger.warning("讀不到 style_guide.md，system prompt 為空")
        return ""


SYSTEM_PROMPT = _load_system_prompt()

# 對話狀態：key 為 groupId / roomId / userId。
# 有 Upstash 時存 Redis（長期記憶：summary + 最近 60 則 history +
# 主動插話計數/時間）；未設定或 DB 失敗時 fallback 記憶體（重啟清空）。
# history 每則格式：{"role": "user"/"assistant", "name": 發話者,
# "content": 文字, "ts": epoch 秒}（舊記錄無 ts，視為舊訊息）
# 群友訊息 content 為「名字：文字」，讓 AI 分得清誰說的。
_history_lock = threading.RLock()
_histories: dict[str, deque] = defaultdict(lambda: deque(maxlen=HISTORY_MAX))
_summaries: dict[str, str] = {}
_interject_state: dict[str, dict] = {}  # context_key -> {count, last_at}
_bot_message_ids: dict[str, list] = {}  # context_key -> 最近 bot 訊息 id（引用觸發用）
_bot_message_texts: dict[str, dict] = {}  # context_key -> {bot 訊息 id: 原文}（引用時給 AI 看引的是哪句）
_poked_vincent: dict[str, bool] = {}  # context_key -> /poke-vincent 是否已推過
_last_summary_at: dict[str, float] = {}  # context_key -> 上次六小時總結時間
_updated_at: dict[str, float] = {}  # context_key -> 最後更新時間（記憶體 fallback）
_members: dict[str, dict] = {}  # context_key -> {userId: displayName}（記憶體 fallback）
_aliases: dict[str, dict] = {}  # context_key -> {群組暱稱: userId}（記憶體 fallback）
_last_spoke: dict[str, dict] = {}  # context_key -> {userId: 最後發言 ts}（記憶體 fallback）
_members_synced_at: dict[str, float] = {}  # context_key -> 成員清單上次同步時間
_members_ids_status: dict[str, int] = {}  # context_key -> members/ids API 最近狀態碼（0=未呼叫/例外）
BOT_MESSAGE_IDS_MAX = 50  # 每群組保留最近 50 個 bot 訊息 id

# 發話者顯示名稱快取：userId -> (displayName, 過期時間戳)
_name_cache: dict[str, tuple[str, float]] = {}
_NAME_CACHE_TTL = 24 * 3600
_NAME_NEGATIVE_TTL = 10 * 60  # 查失敗先用「群友」，10 分鐘後再試


def _upstash_enabled() -> bool:
    return bool(UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN)


def _redis_command(command: list) -> object:
    resp = requests.post(
        UPSTASH_REDIS_REST_URL,
        headers={
            "Authorization": f"Bearer {UPSTASH_REDIS_REST_TOKEN}",
            "Content-Type": "application/json",
        },
        json=command,
        timeout=UPSTASH_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    return resp.json().get("result")


def _empty_state() -> dict:
    return {"summary": "", "history": [], "interject_count": 0,
            "last_interject_at": 0.0, "bot_message_ids": [], "bot_message_texts": {},
            "poked_vincent": False, "last_summary_at": 0.0,
            "updated_at": 0.0, "members": {}, "aliases": {}, "last_spoke": {},
            "members_synced_at": 0.0, "members_ids_status": 0}


def _load_state(context_key: str) -> dict:
    """讀完整狀態；Upstash 未設定/失敗時用記憶體。舊格式（無插話欄位）相容。"""
    if _upstash_enabled():
        try:
            raw = _redis_command(["GET", f"bot_memory:{context_key}"])
            if raw:
                # Upstash 回傳通常是 JSON 字串；容忍已解析 dict / 雙重編碼字串
                data = raw if isinstance(raw, dict) else json.loads(raw)
                if isinstance(data, str):
                    data = json.loads(data)
                if not isinstance(data, dict):
                    return _empty_state()
                state = _empty_state()
                state["summary"] = data.get("summary") or ""
                hist = data.get("history") or []
                state["history"] = list(hist) if isinstance(hist, list) else []
                state["interject_count"] = int(data.get("interject_count") or 0)
                state["last_interject_at"] = float(data.get("last_interject_at") or 0.0)
                state["bot_message_ids"] = [
                    str(i) for i in (data.get("bot_message_ids") or [])
                ][-BOT_MESSAGE_IDS_MAX:]
                bmt = data.get("bot_message_texts") or {}
                state["bot_message_texts"] = {
                    str(k): str(v) for k, v in bmt.items() if k and v
                } if isinstance(bmt, dict) else {}
                state["poked_vincent"] = bool(data.get("poked_vincent"))
                state["last_summary_at"] = float(data.get("last_summary_at") or 0.0)
                state["updated_at"] = float(data.get("updated_at") or 0.0)
                mem = data.get("members") or {}
                state["members"] = {str(k): str(v) for k, v in mem.items()
                                     if k and v} if isinstance(mem, dict) else {}
                ali = data.get("aliases") or {}
                state["aliases"] = {str(k): str(v) for k, v in ali.items()
                                     if k and v} if isinstance(ali, dict) else {}
                spoke = data.get("last_spoke") or {}
                if isinstance(spoke, dict):
                    for k, v in spoke.items():
                        try:
                            if k:
                                state["last_spoke"][str(k)] = float(v or 0.0)
                        except (TypeError, ValueError):
                            continue
                state["members_synced_at"] = float(
                    data.get("members_synced_at") or 0.0)
                try:
                    state["members_ids_status"] = int(
                        data.get("members_ids_status") or 0)
                except (TypeError, ValueError):
                    state["members_ids_status"] = 0
                return state
            return _empty_state()
        except Exception:
            app.logger.exception("Upstash 讀記憶失敗，改用記憶體")
    with _history_lock:
        interject = _interject_state.get(context_key) or {}
        return {
            "summary": _summaries.get(context_key, ""),
            "history": list(_histories[context_key]),
            "interject_count": int(interject.get("count") or 0),
            "last_interject_at": float(interject.get("last_at") or 0.0),
            "bot_message_ids": list(_bot_message_ids.get(context_key) or []),
            "bot_message_texts": dict(_bot_message_texts.get(context_key) or {}),
            "poked_vincent": bool(_poked_vincent.get(context_key)),
            "last_summary_at": float(_last_summary_at.get(context_key) or 0.0),
            "updated_at": float(_updated_at.get(context_key) or 0.0),
            "members": dict(_members.get(context_key) or {}),
            "aliases": dict(_aliases.get(context_key) or {}),
            "last_spoke": dict(_last_spoke.get(context_key) or {}),
            "members_synced_at": float(
                _members_synced_at.get(context_key) or 0.0),
            "members_ids_status": int(
                _members_ids_status.get(context_key) or 0),
        }


def _save_state(context_key: str, state: dict) -> None:
    state["updated_at"] = time.time()  # 供掃描時判斷最近活躍的群組
    state["history"] = state["history"][-HISTORY_MAX:]
    state["bot_message_ids"] = list(state.get("bot_message_ids") or [])[-BOT_MESSAGE_IDS_MAX:]
    keep = set(state["bot_message_ids"])
    state["bot_message_texts"] = {
        k: v for k, v in (state.get("bot_message_texts") or {}).items()
        if k in keep}
    if _upstash_enabled():
        try:
            _redis_command([
                "SET",
                f"bot_memory:{context_key}",
                json.dumps(state, ensure_ascii=False),
            ])
            return
        except Exception:
            app.logger.exception("Upstash 存記憶失敗，改存記憶體")
    with _history_lock:
        _summaries[context_key] = state["summary"]
        _histories[context_key] = deque(state["history"], maxlen=HISTORY_MAX)
        _interject_state[context_key] = {
            "count": state["interject_count"],
            "last_at": state["last_interject_at"],
        }
        _bot_message_ids[context_key] = list(state["bot_message_ids"])
        _bot_message_texts[context_key] = dict(state.get("bot_message_texts") or {})
        _poked_vincent[context_key] = bool(state.get("poked_vincent"))
        _last_summary_at[context_key] = float(state.get("last_summary_at") or 0.0)
        _updated_at[context_key] = float(state.get("updated_at") or 0.0)
        _members[context_key] = dict(state.get("members") or {})
        _aliases[context_key] = dict(state.get("aliases") or {})
        _last_spoke[context_key] = dict(state.get("last_spoke") or {})
        _members_synced_at[context_key] = float(
            state.get("members_synced_at") or 0.0)
        _members_ids_status[context_key] = int(
            state.get("members_ids_status") or 0)


_archive_memory: dict[str, list] = defaultdict(list)  # Upstash 未設定時的全量原文（記憶體）


def _archive_append(context_key: str, entries: list[dict],
                    seed_history: list[dict] | None = None) -> None:
    """把訊息原文全部存進 archive（bot_archive:<key> list），永不截斷。
    第一次存時先把狀態裡既有的 history 一併種進去，舊記錄不漏。
    archive 只存不讀（回話餵狀態裡最近 200 則＋摘要），失敗不影響回話。"""
    entries = [e for e in (entries or []) if isinstance(e, dict)]
    if not entries or not context_key:
        return
    if _upstash_enabled():
        try:
            key = f"bot_archive:{context_key}"
            if not _redis_command(["LLEN", key]):
                seed = [e for e in (seed_history or []) if isinstance(e, dict)]
                if seed:
                    _redis_command(["RPUSH", key] + [
                        json.dumps(e, ensure_ascii=False) for e in seed])
            _redis_command(["RPUSH", key] + [
                json.dumps(e, ensure_ascii=False) for e in entries])
            return
        except Exception:
            app.logger.exception("archive 存原文失敗（不影響回話）")
    with _history_lock:
        if not _archive_memory[context_key] and seed_history:
            _archive_memory[context_key].extend(
                e for e in seed_history if isinstance(e, dict))
        _archive_memory[context_key].extend(entries)


def _load_memory(context_key: str) -> tuple[str, list[dict]]:
    state = _load_state(context_key)
    return state["summary"], state["history"]


def _get_history(context_key: str) -> list[dict]:
    return _load_memory(context_key)[1]


def _fmt_ts(ts) -> str:
    try:
        ts = float(ts or 0.0)
    except (TypeError, ValueError):
        ts = 0.0
    if not ts:
        return "時間不明"
    # 伺服器（Render）是 UTC，一律換 Asia/Taipei 再顯示，
    # 現在時間與聊天記錄時間戳同一時區，Claude 才不會差 8 小時。
    return datetime.fromtimestamp(ts, TAIPEI_TZ).strftime("%m/%d %H:%M")


def _is_bot_history_entry(m) -> bool:
    """history 這則是不是機器人自己說的話（role/name/content 前綴任一命中）。"""
    if not isinstance(m, dict):
        return False
    if m.get("role") == "assistant":
        return True
    if str(m.get("name") or "").strip() == BOT_NAME:
        return True
    content = str(m.get("content") or "").lstrip()
    return content.startswith((BOT_NAME + "：", BOT_NAME + ":"))


def _transcript(history: list[dict]) -> str:
    """把 history 轉成逐行對話紀錄，每行帶時間與發話者。
    群友與機器人自己講的全部包含、照時間順序（2026-12-24 起不再過濾）。"""
    lines = []
    for m in history or []:
        if not isinstance(m, dict):
            lines.append(str(m or ""))
            continue
        content = _nicknamed_text(str(m.get("content") or ""))
        stamp = f"[{_fmt_ts(m.get('ts'))}] "
        name = _nickname(str(m.get("name") or "").strip())
        if _is_bot_history_entry(m):
            # 機器人自己的話：content 是原文，補上發話者前綴
            if content.startswith((BOT_NAME + "：", BOT_NAME + ":")):
                lines.append(stamp + content)
            else:
                lines.append(f"{stamp}{BOT_NAME}：{content}")
        elif name:
            lines.append(stamp + content)  # content 已是「名字：文字」
        else:
            lines.append(f"{stamp}對方：{content}")
    return "\n".join(lines)


def _summarize(old_summary: str, history: list[dict]) -> str | None:
    """用 AI 把舊摘要+對話濃縮成長期記憶；AI 不可用回 None。"""
    if not AI_API_KEY:
        return None
    prompt = (
        "把以下群組對話濃縮成長期記憶摘要（繁體中文，1000字內）："
        "記住成員名字/綽號/個性/口頭禪、重要事件、約定、喜好。"
        "只輸出摘要本身。\n\n舊摘要：\n" + (old_summary or "（無）")
        + "\n\n新對話：\n" + _transcript(history)
    )
    messages = [{"role": "user", "content": prompt}]
    try:
        if AI_PROVIDER == "openai":
            return _call_openai(messages, system="你是記憶摘要助手。", max_tokens=1500) or None
        if AI_PROVIDER == "anthropic":
            return _call_anthropic(messages, system="你是記憶摘要助手。", max_tokens=1500, use_web_search=False) or None
    except Exception:
        app.logger.exception("AI 摘要失敗，保留舊摘要")
    return None


def _maybe_summarize(state: dict) -> None:
    """history 滿了就摘要濃縮；摘要失敗就截斷，避免每則訊息重試燒額度。"""
    if len(state["history"]) < HISTORY_MAX:
        return
    new_summary = _summarize(state["summary"], state["history"])
    if new_summary:
        state["summary"] = new_summary
    state["history"] = state["history"][-HISTORY_KEEP_AFTER_SUMMARY:]


def _record_message(context_key: str, speaker: str, text: str,
                    count_interject: bool = False, user_id: str = "") -> dict:
    """默默記錄一則群友/對方訊息（不回覆）。回傳更新後狀態。"""
    with _history_lock:
        state = _load_state(context_key)
        if user_id:
            # 最後發言時間（記錄事實）；名字查不到也照記
            state.setdefault("last_spoke", {})[str(user_id)] = time.time()
            if speaker and speaker != "群友":
                state.setdefault("members", {})[str(user_id)] = speaker
        content = f"{speaker}：{text}" if speaker else text
        entry = {"role": "user", "name": speaker,
                 "content": content, "ts": time.time()}
        _archive_append(context_key, [entry], seed_history=state["history"])
        state["history"].append(entry)
        if count_interject:
            state["interject_count"] += 1
        _maybe_summarize(state)
        _save_state(context_key, state)
        return state


def _append_assistant(context_key: str, text: str,
                      reset_interject: bool = False,
                      mark_interject: bool = False) -> None:
    """記錄機器人自己說的話；reset_interject 歸零計數，mark_interject 記插話時間。"""
    with _history_lock:
        state = _load_state(context_key)
        entry = {"role": "assistant", "name": BOT_NAME, "content": text,
                 "ts": time.time()}
        _archive_append(context_key, [entry], seed_history=state["history"])
        state["history"].append(entry)
        if reset_interject:
            state["interject_count"] = 0
        if mark_interject:
            state["last_interject_at"] = time.time()
        _maybe_summarize(state)
        _save_state(context_key, state)


def _append_history(context_key: str, user_text: str, assistant_text: str) -> None:
    """舊介面相容：一次記錄一問一答。"""
    _record_message(context_key, "", user_text)
    _append_assistant(context_key, assistant_text)


def _remember_bot_message_ids(context_key: str, message_ids,
                              text: str = "") -> None:
    """存 reply/push 回傳的 sentMessages id（最近 50 個）與原文，
    供引用觸發比對、以及引用時讓 AI 知道引的是哪句。"""
    ids = [str(i) for i in (message_ids or []) if i]
    if not ids or not context_key:
        return
    with _history_lock:
        state = _load_state(context_key)
        merged = state["bot_message_ids"] + [i for i in ids
                                             if i not in state["bot_message_ids"]]
        state["bot_message_ids"] = merged[-BOT_MESSAGE_IDS_MAX:]
        if text:
            for i in ids:
                state["bot_message_texts"][i] = text[:1000]
        _save_state(context_key, state)


def _quoted_bot_text(context_key: str, message: dict) -> str:
    """被引用的機器人訊息原文；查不到回空字串。"""
    quoted_id = message.get("quotedMessageId")
    if not quoted_id:
        return ""
    return _load_state(context_key).get("bot_message_texts", {}).get(
        str(quoted_id), "")


def _is_quoted_bot_message(context_key: str, message: dict) -> bool:
    """訊息引用（quotedMessageId）的是不是機器人自己發過的訊息。"""
    quoted_id = message.get("quotedMessageId")
    if not quoted_id:
        return False
    return str(quoted_id) in _load_state(context_key)["bot_message_ids"]


def _mention_alias(text: str, mentionee: dict) -> str:
    """用 mentionee 的 index/length 從原文切出 @ 後的群組暱稱。

    LINE webhook 的 mention index/length 指向原文中「@暱稱」整段
    （暱稱是群組裡設的稱呼，可能與 LINE 顯示名稱不同，如嘲凱/Roy）。
    切不到、不是 @ 開頭、或暱稱為空/機器人自己時回空字串。"""
    try:
        start = int(mentionee.get("index"))
        length = int(mentionee.get("length"))
    except (TypeError, ValueError):
        return ""
    text = text or ""
    if length <= 1 or not (0 <= start < len(text)):
        return ""
    segment = text[start:start + length]
    if not segment.startswith("@"):
        return ""
    alias = segment[1:].strip()
    if not alias or alias in (BOT_NAME, "宸綱的發言人", "群友"):
        return ""
    return alias


def _remember_member(context_key: str, user_id: str, name: str,
                     alias: str = "") -> None:
    """存群組成員 userId↔displayName 與暱稱別名 {暱稱: userId}，
    供之後 @顯示名稱 或 @暱稱 都能轉 textV2 真 tag。"""
    if not context_key or not user_id:
        return
    alias = (alias or "").strip()
    if alias in (BOT_NAME, "宸綱的發言人", "群友"):
        alias = ""
    if (not name or name == "群友") and not alias:
        return
    with _history_lock:
        state = _load_state(context_key)
        changed = False
        if name and name != "群友" and \
                state.setdefault("members", {}).get(str(user_id)) != name:
            state["members"][str(user_id)] = name
            changed = True
        if alias and state.setdefault("aliases", {}).get(alias) != str(user_id):
            state["aliases"][alias] = str(user_id)
            changed = True
        if changed:
            _save_state(context_key, state)


def get_display_name(source: dict) -> str:
    """查發話者顯示名稱（群組/聊天室 member profile），快取；失敗用「群友」。"""
    user_id = source.get("userId") or ""
    if not user_id or not CHANNEL_ACCESS_TOKEN:
        return "群友"
    now = time.time()
    with _history_lock:
        cached = _name_cache.get(user_id)
        if cached and cached[1] > now:
            return cached[0]
    if source.get("groupId"):
        url = (f"https://api.line.me/v2/bot/group/{quote(source['groupId'], safe='')}"
               f"/member/{quote(user_id, safe='')}")
    elif source.get("roomId"):
        url = (f"https://api.line.me/v2/bot/room/{quote(source['roomId'], safe='')}"
               f"/member/{quote(user_id, safe='')}")
    else:
        url = f"https://api.line.me/v2/bot/profile/{quote(user_id, safe='')}"
    name, ttl = "群友", _NAME_NEGATIVE_TTL
    try:
        resp = requests.get(
            url,
            headers={"Authorization": f"Bearer {CHANNEL_ACCESS_TOKEN}"},
            timeout=5,
        )
        if resp.status_code == 200:
            display = (resp.json() or {}).get("displayName", "").strip()
            if display:
                name, ttl = display, _NAME_CACHE_TTL
    except Exception:
        app.logger.exception("查 LINE displayName 失敗，用「群友」")
    with _history_lock:
        _name_cache[user_id] = (name, now + ttl)
    return name


def _fetch_group_member_ids_with_status(
        context_key: str) -> tuple[list | None, int]:
    """同 _fetch_group_member_ids，另回傳 members/ids API 狀態碼
    （200 成功；403 等為 API 拒絕；0=無 token/例外未取得狀態碼）。"""
    if not CHANNEL_ACCESS_TOKEN or context_key[:1] not in ("C", "R"):
        return None, 0
    kind = "group" if context_key[:1] == "C" else "room"
    base_url = (f"https://api.line.me/v2/bot/{kind}/"
                f"{quote(context_key, safe='')}/members/ids")
    ids, seen, start = [], set(), ""
    try:
        for _ in range(20):  # 每頁最多 100 人，上限防無限迴圈
            params = {"start": start} if start else None
            resp = requests.get(
                base_url,
                headers={"Authorization": f"Bearer {CHANNEL_ACCESS_TOKEN}"},
                params=params,
                timeout=5,
            )
            if resp.status_code != 200:
                app.logger.warning("取群組成員清單失敗 %s: %s",
                                   resp.status_code, resp.text)
                return None, int(resp.status_code)
            data = resp.json() or {}
            for uid in data.get("memberIds") or []:
                uid = str(uid)
                if uid and uid not in seen:
                    seen.add(uid)
                    ids.append(uid)
            start = str(data.get("next") or "")
            if not start:
                break
    except Exception:
        app.logger.exception("取群組成員清單失敗，fallback 已記錄 members")
        return None, 0
    return ids, 200


def _fetch_group_member_ids(context_key: str) -> list | None:
    """用 LINE API 取得群組/聊天室成員 userId 清單（分頁 continuation）。
    GET /v2/bot/group/{groupId}/members/ids（room 同理）。
    失敗（無 token、權限不足、API 錯誤）回 None，呼叫端 fallback
    已記錄 members。"""
    return _fetch_group_member_ids_with_status(context_key)[0]


def _sync_group_members(context_key: str, force: bool = False) -> bool:
    """同步群組成員 userId↔displayName 到狀態 members。
    force=False 時距上次同步未滿 MEMBERS_SYNC_INTERVAL_SECONDS 就跳過。
    回傳是否成功從 LINE API 拿到清單；失敗保留已記錄 members 不動。"""
    if context_key[:1] not in ("C", "R"):
        return False
    with _history_lock:
        state = _load_state(context_key)
        if not force and time.time() - float(
                state.get("members_synced_at") or 0.0) \
                < MEMBERS_SYNC_INTERVAL_SECONDS:
            return False
        ids, status = _fetch_group_member_ids_with_status(context_key)
        state["members_ids_status"] = status
        if ids is None:
            # 記錄狀態碼（如 403）供 /debug 與沉默判斷；已記錄 members 保留
            _save_state(context_key, state)
            return False
        source_key = "groupId" if context_key[:1] == "C" else "roomId"
        members = state.setdefault("members", {})
        for uid in ids:
            name = get_display_name({source_key: context_key, "userId": uid})
            if name and name != "群友" and name != BOT_NAME:
                members[str(uid)] = name
        state["members_synced_at"] = time.time()
        _save_state(context_key, state)
        return True


def _history_speakers(state: dict) -> dict[str, float]:
    """聊天記錄中出現過的發話者 {名字: 最後發言 ts}（無 ts 記 0）。
    名字取 history 的 name 欄位，缺值時從 content「名字：文字」前綴補。"""
    speakers: dict[str, float] = {}
    for m in state.get("history") or []:
        if not isinstance(m, dict) or m.get("role") == "assistant":
            continue
        name = str(m.get("name") or "").strip()
        if not name:
            match = re.match(r"^([^：:\n]{1,30})[：:]", str(m.get("content") or ""))
            name = match.group(1).strip() if match else ""
        if not name or name in ("群友", "對方", BOT_NAME):
            continue
        try:
            ts = float(m.get("ts") or 0.0)
        except (TypeError, ValueError):
            ts = 0.0
        if name not in speakers or ts > speakers[name]:
            speakers[name] = ts
    return speakers


def verify_signature(body: bytes, signature: str) -> bool:
    """驗證 X-Line-Signature = base64(HMAC-SHA256(channel_secret, body))。"""
    if not CHANNEL_SECRET or not signature:
        return False
    digest = hmac.new(CHANNEL_SECRET.encode("utf-8"), body, hashlib.sha256).digest()
    expected = base64.b64encode(digest).decode("utf-8")
    return hmac.compare_digest(expected, signature)


def _sent_message_ids(resp) -> list:
    """從 LINE reply/push 回應取 sentMessages[].id；取不到回空清單。"""
    try:
        sent = (resp.json() or {}).get("sentMessages") or []
    except Exception:
        return []
    return [str(m["id"]) for m in sent if isinstance(m, dict) and m.get("id")]



_MENTION_ALL_ALIASES = ("群組各位", "所有人", "All", "all", "ALL", "大家", "各位")


def _build_text_message(text: str, context_key: str = "") -> dict:
    """把文字裡的 @名字 / @All 轉成 LINE textV2 真 tag。

    名字對照該群組狀態 members（userId↔displayName）與 aliases
    （群組暱稱→userId，從 mention 原文學到），@暱稱 也轉真 tag；
    @All/@群組各位/@所有人/@大家/@各位 轉 mentionee type=all。
    只有群組/聊天室（context C/R 開頭）能 mention；個人聊天或沒有
    可轉的 @ 時回一般 text。textV2 的 { } 是控制字元，一般文字裡的
    大括號要跳脫成 {{ }}。placeholder key 只用英數底線，每個 key
    都至少被引用一次（LINE 規則）。"""
    text = (text or "")[:5000]
    if not context_key or context_key[:1] not in ("C", "R") or "@" not in text:
        return {"type": "text", "text": text}
    try:
        state = _load_state(context_key)
        members = state.get("members") or {}
        aliases = state.get("aliases") or {}
    except Exception:
        members, aliases = {}, {}
    # 名字 -> userId（同名取最後存的）；長名字優先，避免短名吃掉長名。
    # 暱稱別名是從實際 mention 學到的對應，同名衝突時以別名為準。
    name_to_id = {}
    for uid, name in members.items():
        if name and name != "群友":
            name_to_id[str(name)] = str(uid)
    for alias, uid in aliases.items():
        if alias and uid and str(alias) != "群友":
            name_to_id[str(alias)] = str(uid)
    # 種子暱稱對照：暱稱 -> 顯示名稱 -> 已學到的 userId。
    # 實際 mention 學到的別名優先，不覆蓋。
    for nickname, display in SEED_ALIASES.items():
        uid = name_to_id.get(display)
        if uid and nickname not in name_to_id:
            name_to_id[nickname] = uid
    candidates = [(alias, None) for alias in _MENTION_ALL_ALIASES]
    candidates += [(name, uid) for name, uid in name_to_id.items()]
    candidates.sort(key=lambda c: len(c[0]), reverse=True)

    out, substitution, keys = [], {}, {}
    i = 0
    while i < len(text):
        if text[i] == "@":
            hit = None
            for name, uid in candidates:
                if not text.startswith(name, i + 1):
                    continue
                end = i + 1 + len(name)
                # 英數結尾的名字後面接英數/底線，代表是另一個字，不算 tag
                if name[-1:].isascii() and name[-1:].isalnum() \
                        and end < len(text) and (text[end].isascii()
                                                 and (text[end].isalnum()
                                                      or text[end] == "_")):
                    continue
                hit = (name, uid, end)
                break
            if hit:
                name, uid, end = hit
                cache_key = uid or "__all__"
                if cache_key not in keys:
                    key = "everyone" if uid is None else f"user{len(keys) + 1}"
                    keys[cache_key] = key
                    substitution[key] = {
                        "type": "mention",
                        "mentionee": ({"type": "all"} if uid is None else
                                      {"type": "user", "userId": uid}),
                    }
                out.append("{" + keys[cache_key] + "}")
                i = end
                continue
        ch = text[i]
        out.append("{{" if ch == "{" else "}}" if ch == "}" else ch)
        i += 1
    if not substitution:
        return {"type": "text", "text": text}
    return {"type": "textV2", "text": "".join(out)[:5000],
            "substitution": substitution}


def reply_text(reply_token: str, text: str, context_key: str = "") -> list:
    """用 replyToken 回覆一則文字訊息（@名字/@All 轉 textV2 真 tag）。
    回傳 sentMessages id 清單。"""
    if not CHANNEL_ACCESS_TOKEN or not reply_token:
        app.logger.warning("缺少 access token 或 replyToken，略過回覆")
        return []
    try:
        resp = requests.post(
            LINE_REPLY_URL,
            headers={
                "Authorization": f"Bearer {CHANNEL_ACCESS_TOKEN}",
                "Content-Type": "application/json",
            },
            json={
                "replyToken": reply_token,
                "messages": [_build_text_message(text, context_key)],
            },
            timeout=10,
        )
    except Exception:
        app.logger.exception("LINE reply API 失敗")
        return []
    if resp.status_code != 200:
        app.logger.warning("LINE reply API 回應 %s: %s", resp.status_code, resp.text)
        return []
    return _sent_message_ids(resp)


def push_text(to: str, text: str, context_key: str = "") -> tuple:
    """用 push message 主動發一則文字（計入 LINE push 額度；
    @名字/@All 轉 textV2 真 tag，context 預設就是 push 目標群組）。
    回傳 (是否成功, sentMessages id 清單)。"""
    if not CHANNEL_ACCESS_TOKEN or not to:
        app.logger.warning("缺少 access token 或 push 目標，略過插話")
        return False, []
    try:
        resp = requests.post(
            LINE_PUSH_URL,
            headers={
                "Authorization": f"Bearer {CHANNEL_ACCESS_TOKEN}",
                "Content-Type": "application/json",
            },
            json={"to": to,
                  "messages": [_build_text_message(text, context_key or to)]},
            timeout=10,
        )
    except Exception:
        app.logger.exception("LINE push API 失敗")
        return False, []
    if resp.status_code != 200:
        app.logger.warning("LINE push API 回應 %s: %s", resp.status_code, resp.text)
        return False, []
    return True, _sent_message_ids(resp)


def is_mentioned(message: dict) -> bool:
    """訊息的 mention 是否包含本機器人（isSelf=True）。"""
    mention = message.get("mention") or {}
    for mentionee in mention.get("mentionees", []):
        if mentionee.get("isSelf"):
            return True
    return False


def _remaining_text(message: dict, text: str) -> str:
    """去掉 @提及與機器人名字後剩下的文字；空字串代表只 tag 沒打其他字。
    用 mentionees 的 index/length 精確切除（LINE webhook 有提供），
    再清掉名字字面與標點空白。"""
    result = text or ""
    mentionees = ((message or {}).get("mention") or {}).get("mentionees") or []
    ranges = []
    for m in mentionees:
        try:
            start = int(m.get("index"))
            length = int(m.get("length"))
        except (TypeError, ValueError):
            continue
        if 0 <= start < len(result) and length > 0:
            ranges.append((start, min(start + length, len(result))))
    for start, end in sorted(ranges, reverse=True):
        result = result[:start] + result[end:]
    for name in ("@聊天的轉型正義", "@宸綱的發言人", "聊天的轉型正義", "宸綱的發言人"):
        result = result.replace(name, "")
    result = result.strip(" \t\r\n：:，,。.！!？?、~～")
    if result in ("轉型正義", "發言人"):  # 只打關鍵字叫它，也算只 tag
        return ""
    return result


def _call_openai(messages: list[dict], system: str = SYSTEM_PROMPT, max_tokens: int = AI_MAX_TOKENS) -> str:
    resp = requests.post(
        "https://api.openai.com/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {AI_API_KEY}",
            "Content-Type": "application/json",
        },
        json={
            "model": AI_MODEL,
            "messages": [{"role": "system", "content": system}] + messages,
            "max_tokens": max_tokens,
            "temperature": 0.9,
        },
        timeout=AI_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"].strip()


def _call_anthropic(messages: list[dict], system: str = SYSTEM_PROMPT, max_tokens: int = AI_MAX_TOKENS, use_web_search: bool = True) -> str:
    payload = {
        "model": AI_MODEL,
        "system": system,
        "messages": messages,
        "max_tokens": max_tokens,
    }
    if use_web_search:
        payload["tools"] = [{
            "type": "web_search_20250305",
            "name": "web_search",
            "max_uses": 5,
        }]
    resp = requests.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key": AI_API_KEY,
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        },
        json=payload,
        timeout=AI_TIMEOUT_SECONDS,
    )
    if not resp.ok:
        app.logger.error(
            "Anthropic API 錯誤 status=%s model=%s body=%s",
            resp.status_code, AI_MODEL, resp.text[:2000],
        )
    resp.raise_for_status()
    data = resp.json()
    blocks = data.get("content", [])
    text = "".join(b.get("text", "") for b in blocks if b.get("type") == "text").strip()
    if not text:
        app.logger.error(
            "Anthropic 空回覆 model=%s stop_reason=%s usage=%s block_types=%s",
            AI_MODEL, data.get("stop_reason"), data.get("usage"),
            [b.get("type") for b in blocks],
        )
    return text


def _call_ai(messages: list[dict]) -> str | None:
    if not AI_API_KEY:
        return None
    try:
        result = None
        if AI_PROVIDER == "openai":
            result = _call_openai(messages)
        elif AI_PROVIDER == "anthropic":
            result = _call_anthropic(messages)
        else:
            app.logger.warning("不支援的 AI_PROVIDER: %s", AI_PROVIDER)
            return None
        if not result:
            app.logger.error(
                "AI 空回覆走 fallback（provider=%s model=%s max_tokens=%s）",
                AI_PROVIDER, AI_MODEL, AI_MAX_TOKENS,
            )
        return result or None
    except Exception:
        app.logger.exception("AI 呼叫失敗（provider=%s）", AI_PROVIDER)
    return None


def _recent_history_for_ai(history: list[dict], limit: int = HISTORY_FEED_LIMIT) -> list[dict]:
    """餵 AI 的記錄是最近 200 則完整聊天，群友與機器人自己講的都包含，
    照時間順序。完整記錄全部存在 Upstash 並持續更新；餵出時只取最近
    200 則，全部原文另存 archive 不丟。"""
    return list((history or [])[-limit:])


def _context_block(context_key: str) -> str:
    """餵給 Claude 的全部事實：現在時間、群組名單、可真 tag 名單、
    長期了解、長期摘要、帶時間與發話者的最近記錄（最近 200 則完整聊天，
    群友與機器人自己講的都包含）。判斷與說法
    全交 Claude 依人格指南融會貫通，程式不下任何判斷。"""
    state = _load_state(context_key)
    summary, history = state.get("summary") or "", state.get("history") or []
    # 可真 tag 名單 = 已學到 userId 的成員（members values）
    # + 群組暱稱別名（aliases keys，從 mention 原文學到），
    # 顯示名稱一律換成暱稱再餵 Claude，跟記錄/名單同一套名字。
    # 事實名單只用暱稱：顯示名稱先換暱稱再列，避免 Claude 對不上人
    taggable = []
    for name in (state.get("members") or {}).values():
        name = _nickname(str(name or "").strip())
        if name and name not in ("群友", BOT_NAME) and name not in taggable:
            taggable.append(name)
    for alias in (state.get("aliases") or {}):
        alias = _nickname(str(alias or "").strip())
        if alias and alias not in ("群友", BOT_NAME) and alias not in taggable:
            taggable.append(alias)
    facts = [f"現在時間（Asia/Taipei）：{_fmt_ts(time.time())}",
             "群組名單：" + "、".join(SEED_ROSTER),
             "可真tag名單：" + ("、".join(taggable) if taggable else "（尚無）")]
    parts = ["【事實】\n" + "\n".join(facts)]
    if summary:
        parts.append(f"【長期記憶摘要】\n{_nicknamed_text(summary)}")
    recent = _recent_history_for_ai(history)
    if recent:
        parts.append(
            "【最近聊天，每行開頭是時間與發話者，最後一行是最新訊息】\n"
            + _transcript(recent)
            + "\n【聊天記錄結束】"
        )
    return "\n\n".join(parts)


def ai_reply(text: str, context_key: str, speaker: str = "") -> str | None:
    """依完整群組對話+摘要產生回覆；AI 不可用回 None。
    人格規則全在 style_guide.md，這裡只給記錄+最新訊息+簡短指向。"""
    context = _context_block(context_key)
    speaker = _nickname(speaker)
    text = _nicknamed_text(text)
    latest = f"{speaker}：{text}" if speaker else text
    prompt = (
        (context + "\n\n" if context else "")
        + f"【最新訊息（發話者：{speaker or '對方'}）】\n{latest}"
    )
    return _call_ai([{"role": "user", "content": prompt}])


def ai_interject(context_key: str) -> str:
    """主動插話：依最近對話插一句，AI 失敗用固定句。人格全在指南。"""
    context = _context_block(context_key)
    prompt = (
        (context + "\n\n" if context else "")
        + "【情境】群組聊得很熱鬧，沒人 tag 你。"
    )
    return _call_ai([{"role": "user", "content": prompt}]) or INTERJECT_FALLBACK


def maybe_interject(source: dict, context_key: str) -> bool:
    """達門檻且過冷卻才 push 插話。回傳是否已插話。push 失敗不影響記錄，
    但一樣歸零計數+記時間，避免每則訊息重試燒 push 額度。
    INTERJECT_ENABLED 關閉時永遠不主動插話（2026-12-21 起）。"""
    if not INTERJECT_ENABLED:
        return False
    state = _load_state(context_key)
    if state["interject_count"] < INTERJECT_THRESHOLD:
        return False
    if time.time() - state["last_interject_at"] < INTERJECT_COOLDOWN_SECONDS:
        return False  # 冷卻中：計數保留，冷卻過後下一則訊息就插
    target = source.get("groupId") or source.get("roomId") or ""
    text = ai_interject(context_key)
    sent, sent_ids = push_text(target, text)
    if sent:
        _append_assistant(context_key, text, reset_interject=True, mark_interject=True)
        _remember_bot_message_ids(context_key, sent_ids, text)
    else:
        with _history_lock:
            state = _load_state(context_key)
            state["interject_count"] = 0
            state["last_interject_at"] = time.time()
            _save_state(context_key, state)
    return sent


KICK_REPLY = "踢人我沒權限啦 LINE沒給我這把刀 但整頓可以"


def rule_fallback(text: str, context_key: str = "",
                  mention_only: bool = False) -> str:
    """AI 不可用時的簡單規則回覆（低風險：招呼、身分、致謝；其餘簡短反問）。
    只 tag 沒文字時依最近記錄回：記錄裡在問踢人就回答踢人這題。"""
    cleaned = text.strip()
    if mention_only or "踢" in cleaned:
        try:
            recent = _transcript(_get_history(context_key)) if context_key else ""
        except Exception:
            recent = ""
        if "踢" in cleaned or any(k in recent for k in ("踢出", "踢人", "踢掉")):
            return KICK_REPLY
        if mention_only:
            return "叫我就是要整頓是不是 你再想想"
    lowered = cleaned.lower()
    if any(k in lowered for k in ("你好", "哈囉", "hi", "hello")):
        return "嗨 有事跟我說就好"
    if "你是誰" in cleaned:
        return "我就是Jack綱啊 只是比較暗的那個"
    if any(k in cleaned for k in ("謝謝", "感謝")):
        return "沒事 不會"
    return "我意思是 你想問的是哪個部分"


def generate_reply(text: str, context_key: str = "default",
                   already_recorded: bool = False, speaker: str = "",
                   mention_only: bool = False, quoted: bool = False) -> str:
    """產生回覆：代發言 > AI > 規則 fallback（AI 失敗時）。
    already_recorded=True 表示最新訊息已先記錄進歷史（群組全記錄流程），
    這裡只補記機器人的回覆，不重複記使用者訊息。
    speaker 為最新訊息發話者，傳給 AI 標明是誰在說話。
    mention_only=True 表示只 tag 機器人沒打其他字（quoted 表示還引用了
    上面一則訊息）：依引用內容/最近記錄回答最近未答的問題，絕不沉默。"""
    cleaned = text.strip()
    reply = None

    # 1. 代發言模式：「發言人 幫我說 <內容>」→ 直接複述內容（不提任何人名）
    for prefix in ("發言人 幫我說", "發言人幫我說", "@宸綱的發言人 幫我說"):
        if cleaned.startswith(prefix):
            content = cleaned[len(prefix):].strip(" ：:")
            reply = content if content else \
                "要幫你說什麼 格式是 發言人 幫我說 <內容>"
            break

    # 2. AI 回覆（限制全移除：不攔截、不固定句，全部交 AI 自己判斷）（去掉 @機器人 前綴再送，避免 AI 把提及當內容）
    if reply is None:
        if mention_only:
            # 只 tag 沒文字：舊版把「@聊天的轉型正義」原樣送 AI，
            # AI 沒被指示回答引用/記錄裡的問題，容易狀況外或回空。
            # 明確指示依引用內容與最近記錄回答最近未答的那題。
            # 情境標記即可，怎麼回答全在人格指南（只 tag/引用章節）
            ai_text = ("（只 tag 你，沒打其他字"
                       + ("，而且引用了上面一則訊息" if quoted else "")
                       + "）")
        else:
            ai_text = cleaned.replace("@宸綱的發言人", "").replace("@聊天的轉型正義", "").strip() or cleaned
        reply = ai_reply(ai_text, context_key, speaker=speaker)
        if reply and not already_recorded:
            _append_history(context_key, ai_text, reply)
            return reply

    # 3. AI 失敗或未設定：規則 fallback（只有 AI 掛掉時才用）（只 tag 也依記錄回答，不沉默）
    if reply is None:
        reply = rule_fallback(cleaned, context_key=context_key,
                              mention_only=mention_only)

    if already_recorded:
        # 機器人已開口，歸零主動插話計數（節制 push）
        _append_assistant(context_key, reply, reset_interject=True)
    return reply


def handle_event(event: dict) -> None:
    event_type = event.get("type")
    reply_token = event.get("replyToken", "")

    if event_type in ("join", "follow"):
        # 被加入群組/聊天室或被加好友：發歡迎訊息並存訊息 id（引用可觸發）
        source = event.get("source") or {}
        context_key = (source.get("groupId") or source.get("roomId")
                       or source.get("userId") or "")
        sent_ids = reply_text(reply_token, WELCOME_MESSAGE)
        if context_key:
            _remember_bot_message_ids(context_key, sent_ids, WELCOME_MESSAGE)
        return

    if event_type != "message":
        return

    message = event.get("message", {})
    if message.get("type") != "text":
        # 非文字（貼圖/圖片/影片/語音/檔案）也記一筆佔位，記錄才完整；不觸發回覆
        source = event.get("source") or {}
        context_key = (source.get("groupId") or source.get("roomId")
                       or source.get("userId") or "default")
        is_group = source.get("type") in ("group", "room")
        label = {"sticker": "[貼圖]", "image": "[圖片]", "video": "[影片]",
                 "audio": "[語音]", "file": "[檔案]", "location": "[位置]"
                 }.get(message.get("type"), f"[{message.get('type')}]")
        with _history_lock:
            _record_message(context_key,
                            get_display_name(source) if is_group else "",
                            label, count_interject=False,
                            user_id=source.get("userId") or "" if is_group else "")
        return

    text = message.get("text", "")
    source = event.get("source") or {}
    source_type = source.get("type", "")
    context_key = (
        source.get("groupId") or source.get("roomId") or source.get("userId") or "default"
    )
    is_group = source_type in ("group", "room")
    triggered = (
        source_type == "user"
        or is_mentioned(message)
        or "發言人" in text
        or "轉型正義" in text
        # 引用回覆機器人自己的訊息也回應，不用 tag
        or (is_group and _is_quoted_bot_message(context_key, message))
    )

    # 只 tag 沒其他文字（或引用+tag）也算叫它，依引用/記錄回答
    quoted = bool(message.get("quotedMessageId"))
    mention_only = triggered and not _remaining_text(message, text)

    # 序列化處理，避免同時多則訊息讀寫記憶互相覆蓋
    with _history_lock:
        # 所有訊息先默默記錄（含發話者名字）；未被叫到的群組訊息累計插話計數。
        # 引用訊息 webhook 只給 quotedMessageId、不給引用內容，
        # 記錄時標註引用，讓 AI 知道要回上面那則（內容在記錄裡找得到）。
        speaker = get_display_name(source) if is_group else ""
        if quoted:
            quoted_text = _quoted_bot_text(context_key, message)
            record_text = text + (
                f"（引用了你說的：『{quoted_text}』）" if quoted_text
                else "（引用了上面一則訊息）")
        else:
            record_text = text
        _record_message(context_key, speaker, record_text,
                        count_interject=is_group and not triggered,
                        user_id=source.get("userId") or "" if is_group else "")
        if is_group:
            # 被 tag 的人也存 userId↔顯示名稱，並用 mention index/length
            # 從原文切出 @暱稱 存別名（之後 @暱稱 也能真 tag，
            # 就算他本人還沒說過話）
            for mentionee in ((message.get("mention") or {})
                              .get("mentionees") or []):
                mid = mentionee.get("userId") or ""
                if mid and not mentionee.get("isSelf"):
                    msrc = dict(source, userId=mid)
                    _remember_member(context_key, mid,
                                     get_display_name(msrc),
                                     alias=_mention_alias(text, mentionee))

        if triggered:
            # 個人聊天一律回；群組被 @ 或提到「發言人」/「轉型正義」才回，
            # 回覆依完整群組對話+摘要歸納分析
            try:
                reply = generate_reply(text, context_key, already_recorded=True,
                                       speaker=speaker,
                                       mention_only=mention_only,
                                       quoted=quoted)
            except Exception:
                app.logger.exception("產生回覆失敗，用規則 fallback")
                reply = rule_fallback(text, context_key=context_key,
                                      mention_only=mention_only)
            sent_ids = reply_text(reply_token, reply, context_key=context_key)
            if not sent_ids:
                # replyToken 可能因服務休眠喚醒太慢而過期：改用 push 補送，
                # 不然被叫到卻完全沒回（2026-12-21 12:56 公魔引用沒回）。
                # 只在 reply 失敗時才 push，正常回覆不吃 push 額度。
                app.logger.warning("reply 失敗，改用 push 補送")
                _, sent_ids = push_text(context_key, reply,
                                        context_key=context_key)
            _remember_bot_message_ids(context_key, sent_ids, reply)
        elif is_group:
            # 沒被叫到：只記錄，聊太熱鬧（達門檻+過冷卻）才主動插一句
            maybe_interject(source, context_key)


@app.route("/callback", methods=["POST"])
def callback():
    body = request.get_data()
    signature = request.headers.get("X-Line-Signature", "")
    if not verify_signature(body, signature):
        abort(400)

    payload = request.get_json(silent=True) or {}
    for event in payload.get("events", []):
        try:
            handle_event(event)
        except Exception:  # 單一事件失敗不要讓整個 webhook 掛掉
            app.logger.exception("處理事件失敗: %s", event.get("type"))
    return "OK"


def _all_context_keys() -> list:
    """列出所有記憶 context_key（Upstash SCAN bot_memory:*；記憶體 fallback）。"""
    if _upstash_enabled():
        keys, seen, cursor = [], set(), "0"
        try:
            for _ in range(100):  # 上限防無限迴圈
                result = _redis_command(
                    ["SCAN", cursor, "MATCH", "bot_memory:*", "COUNT", "100"])
                # Upstash REST 回傳 [cursor, [key, ...]]；cursor 可能是 int 或 str
                if not isinstance(result, (list, tuple)) or len(result) < 2:
                    raise ValueError(f"SCAN 回傳格式異常: {type(result).__name__}")
                cursor = str(result[0])
                batch = result[1] or []
                if isinstance(batch, str):  # 容忍單一 key 字串
                    batch = [batch]
                for k in batch:
                    if isinstance(k, bytes):
                        k = k.decode("utf-8", "ignore")
                    if not isinstance(k, str):
                        continue
                    # key 可能是完整 bot_memory:<id>，也容忍已去掉前綴
                    context_key = k[len("bot_memory:"):] if k.startswith("bot_memory:") else k
                    if context_key and context_key not in seen:
                        seen.add(context_key)
                        keys.append(context_key)
                if cursor == "0":
                    break
            return keys
        except Exception:
            app.logger.exception("Upstash SCAN 失敗，改掃記憶體")
    with _history_lock:
        return list(_histories.keys())


_POKE_KEYWORDS = ("連罵你什麼都不知道", "白痴")


def _history_entry_text(m) -> tuple[str, str]:
    """容忍 history 各種格式，回傳 (name, content) 字串。"""
    if isinstance(m, dict):
        return str(m.get("name") or ""), str(m.get("content") or "")
    if isinstance(m, str):
        return "", m
    return "", str(m or "")


def _select_poke_group() -> dict:
    """掃所有 bot_memory:* 選要 push 的群組。

    優先序：含關鍵句（連罵你什麼都不知道/白痴）> 含 Vincent（名字或內容，
    不分大小寫；名稱查不到時會存成「群友」，所以關鍵句比名字可靠）
    > 最近更新的群組（updated_at，其次歷史長度）> 任一群組 key。
    群組 key 以 C（group）/R（room）開頭；個人 U 開頭只在完全沒群組時才用。
    回傳 {context_key, scanned, matched, fallback}，不含任何聊天內容。
    """
    keys = _all_context_keys()
    best = None  # (score, updated_at, history_len, context_key)
    recent = None  # (is_group, updated_at, history_len, context_key)
    for context_key in keys:
        try:
            state = _load_state(context_key)
        except Exception:
            app.logger.exception("掃描讀狀態失敗，跳過一個 key")
            continue
        history = state.get("history") or []
        if not isinstance(history, list):
            history = []
        summary = str(state.get("summary") or "")
        updated = float(state.get("updated_at") or 0.0)
        is_group = 1 if context_key[:1] in ("C", "R") else 0
        cand_recent = (is_group, updated, len(history), context_key)
        if recent is None or cand_recent[:3] >= recent[:3]:
            recent = cand_recent
        score = -1
        if any(kw in summary for kw in _POKE_KEYWORDS):
            score = max(score, 200)
        if "vincent" in summary.lower():
            score = max(score, 100)
        for i, m in enumerate(history):
            name, content = _history_entry_text(m)
            if any(kw in content for kw in _POKE_KEYWORDS):
                score = max(score, 200 + i)
            elif "vincent" in name.lower() or "vincent" in content.lower():
                score = max(score, 100 + i)
        if score >= 0:
            cand = (score, updated, len(history), context_key)
            if best is None or cand[:3] >= best[:3]:
                best = cand
    if best is not None:
        return {"context_key": best[3], "scanned": len(keys),
                "matched": True, "fallback": False}
    if recent is not None:
        return {"context_key": recent[3], "scanned": len(keys),
                "matched": False, "fallback": True}
    return {"context_key": None, "scanned": len(keys),
            "matched": False, "fallback": False}


def _find_vincent_group() -> str | None:
    """相容舊介面：回傳 _select_poke_group 選到的 context_key。"""
    return _select_poke_group()["context_key"]


@app.route("/poke-vincent", methods=["GET"])
def poke_vincent():
    """一次性觸發：掃記憶找 Vincent 所在群組（找不到退最近群組），
    push 回嗆一句，只推一次。需 ?token= 與環境變數 POKE_TOKEN 相符。
    回傳含 scanned/matched/fallback debug（不洩漏內容與 group id）。"""
    token = request.args.get("token", "")
    if not POKE_TOKEN or not hmac.compare_digest(token, POKE_TOKEN):
        abort(403)
    with _history_lock:
        sel = _select_poke_group()
        debug = {"scanned": sel["scanned"], "matched": sel["matched"],
                 "fallback": sel["fallback"]}
        context_key = sel["context_key"]
        if not context_key:
            return {"ok": False, "reason": "no_group", **debug}, 404
        if _load_state(context_key).get("poked_vincent"):
            return {"ok": False, "reason": "already_poked", **debug}
        context = _context_block(context_key)
        # 情境事實而已，怎麼回全在人格指南
        prompt = (
            (context + "\n\n" if context else "")
            + "【情境】Vincent 剛引用你的話說「連罵你什麼都不知道你還要整頓」，"
              "又補一句「白痴」。"
        )
        text = _call_ai([{"role": "user", "content": prompt}]) or POKE_VINCENT_FALLBACK
        sent, sent_ids = push_text(context_key, text)
        if not sent:
            return {"ok": False, "reason": "push_failed", **debug}, 502
        _append_assistant(context_key, text, reset_interject=True)
        _remember_bot_message_ids(context_key, sent_ids, text)
        state = _load_state(context_key)
        state["poked_vincent"] = True  # 只推一次，防重複呼叫
        _save_state(context_key, state)
        return {"ok": True, "pushed": True, **debug}


def _latest_keyword_mention_ts(state: dict) -> float:
    """最近一次群友提到 Jack綱/月工/宸綱/綱哥的時間（epoch 秒），沒有回 0。
    Jack綱自己說的話不算（發話者前綴也不算提及），機器人自己的不算。"""
    latest = 0.0
    for m in state.get("history") or []:
        if m.get("role") != "user":
            continue
        name = str(m.get("name") or "").strip()
        if name == "Jack綱":
            continue
        content = str(m.get("content") or "")
        if name and content.startswith(name + "："):
            content = content[len(name) + 1:]
        if not any(kw in content.lower() for kw in SUMMARY_KEYWORDS):
            continue
        try:
            ts = float(m.get("ts") or 0.0)
        except (TypeError, ValueError):
            continue
        if ts > latest:
            latest = ts
    return latest


def ai_period_summary(context_key: str, note: str = "") -> str:
    """六小時檢查敲門：過去 6 小時有人提到 Jack綱/月工/宸綱/綱哥，
    把事實+最近記錄餵 Claude，照人格指南自己決定說什麼、點誰。"""
    prompt = (
        _context_block(context_key)
        + "\n\n【情境】" + (note or "過去 6 小時群組裡有人提到你。")
    )
    return _call_ai([{"role": "user", "content": prompt}]) \
        or SUMMARY_FALLBACK

@app.route("/summary", methods=["GET"])
def period_summary():
    """定時器每 6 小時檢查一次（force=1 立即敲）：掃群組記憶，
    六小時總結已取消；只有過去 6 小時內有人提到 Jack綱/月工/宸綱/綱哥、
    且那次提及還沒回過的群組，才跳出來回，沒提到就安靜。
    把事實+最近記錄餵 Claude 自主說話並 push。程式只做傳輸，
    不判斷沉默、不檢查句型；@名字 轉真 tag 在 push 時處理。
    1 小時內已敲過跳過（force=1 略過以上檢查）。需 ?token= 與 POKE_TOKEN 相符。
    回傳只含計數，不洩漏內容與 group id。"""
    token = request.args.get("token", "")
    if not POKE_TOKEN or not hmac.compare_digest(token, POKE_TOKEN):
        abort(403)
    force = request.args.get("force", "").strip().lower() in ("1", "true", "yes")
    now = time.time()
    result = {"ok": True, "scanned": 0, "pushed": 0,
              "skipped_recent_summary": 0, "skipped_no_new": 0,
              "push_failed": 0, "force": force}
    # 全程持鎖，避免定時器重敲/併發呼叫時同群組重複總結
    with _history_lock:
        for context_key in _all_context_keys():
            if context_key[:1] not in ("C", "R"):
                continue  # 只總結群組/聊天室，個人聊天不 push
            result["scanned"] += 1
            try:
                state = _load_state(context_key)
            except Exception:
                app.logger.exception("總結掃描讀狀態失敗，跳過一個群組")
                continue
            if not force and now - float(state.get("last_summary_at") or 0.0) \
                    < SUMMARY_DEDUP_SECONDS:
                result["skipped_recent_summary"] += 1
                continue
            if not (state.get("history") or []):
                result["skipped_no_new"] += 1
                continue
            if not force:
                # 只有「過去 6 小時內有人提到 Jack綱/月工/宸綱/綱哥、
                # 且那次提及還沒回過」才跳出來回，沒提到就安靜。
                latest_talk = _latest_keyword_mention_ts(state)
                last_summary = float(state.get("last_summary_at") or 0.0)
                if latest_talk <= now - SUMMARY_WINDOW_SECONDS \
                        or latest_talk <= last_summary:
                    result["skipped_no_new"] += 1
                    continue
            # 程式只傳輸：Claude 讀記錄自己決定說什麼、點誰
            text = ai_period_summary(
                context_key,
                note=request.args.get("note", "").strip()[:200])
            sent, sent_ids = push_text(context_key, text)
            if not sent:
                # push 失敗不標記，下次定時敲再試（不燒額度：失敗不計）
                result["push_failed"] += 1
                continue
            _append_assistant(context_key, text, reset_interject=True)
            _remember_bot_message_ids(context_key, sent_ids, text)
            state = _load_state(context_key)
            state["last_summary_at"] = time.time()
            _save_state(context_key, state)
            result["pushed"] += 1
    return result


@app.route("/debug", methods=["GET"])
def debug_groups():
    """診斷肅清沒個別 tag：每群實際呼叫一次 members/ids 記錄狀態碼，
    回傳 members/last_spoke/history 發話者數量。
    需 ?token= 與 POKE_TOKEN 相符；不洩漏名字、userId、group id。"""
    token = request.args.get("token", "")
    if not POKE_TOKEN or not hmac.compare_digest(token, POKE_TOKEN):
        abort(403)
    now = time.time()
    groups = []
    with _history_lock:
        for context_key in _all_context_keys():
            if context_key[:1] not in ("C", "R"):
                continue
            ids, status = _fetch_group_member_ids_with_status(context_key)
            state = _load_state(context_key)
            state["members_ids_status"] = status
            if ids is not None:
                source_key = "groupId" if context_key[:1] == "C" else "roomId"
                members = state.setdefault("members", {})
                for uid in ids:
                    name = get_display_name(
                        {source_key: context_key, "userId": uid})
                    if name and name != "群友" and name != BOT_NAME:
                        members[str(uid)] = name
                state["members_synced_at"] = now
            _save_state(context_key, state)
            groups.append({
                "members": len(state.get("members") or {}),
                "aliases": len(state.get("aliases") or {}),
                "last_spoke": len(state.get("last_spoke") or {}),
                "history_speakers": len(_history_speakers(state)),
                "members_ids_status": status,
                "members_ids_count": len(ids) if ids is not None else None,
            })
    return {"ok": True, "groups": groups}


@app.route("/", methods=["GET"])
def health():
    return f"{BOT_NAME} webhook server is running."


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port)
