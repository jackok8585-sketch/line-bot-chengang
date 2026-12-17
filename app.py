"""聊天的轉型正義 — LINE Messaging API webhook server.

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
    - 主動插話：群組累計 15 則未插話訊息時，用 push 主動插一句，
      兩次至少間隔 10 分鐘（節制 LINE 免費 push 額度）。
    - 個人聊天：一律回覆。
    - 回覆優先序：代發言 > 真正敏感資料攔截 > 誠實表明身分 > AI 回覆 > 規則 fallback。
      約嗎/邀約/承諾/價格等都交 AI 聰明即興、自己做決定式回覆，
      不提及宸綱/Chang 本人，不說等本人確認。
    - AI 的 system prompt 是 style_guide.md 全文；長期記憶存 Upstash
      （summary + 最近 60 則 history，滿了自動摘要），未設定時用記憶體。
    - join 事件（被加入群組/聊天室）：發歡迎訊息。
    - GET /summary?token=POKE_TOKEN（外部定時器每 6 小時敲一次）：
      掃所有群組記憶，近 6 小時有新訊息的群組 push 一句 AI 總結+
      歡迎/整頓；6 小時內已總結過的群組不重複。歷史每則帶 ts 時間戳，
      舊記錄無 ts 視為舊訊息（不觸發總結）。
    - 肅清/點名個別 tag：群組固定名單 SEED_ROSTER（Vincent、亞斯伯、
      公魔、吃素的、嘲凱、Jack綱；機器人不算），另用 LINE API 取得
      成員 userId 清單（members/ids 分頁，失敗 fallback 已記錄 members），
      記錄每位成員最後發言時間 last_spoke；六小時總結與被要求
      「現在就tag/點名/肅清」時，除了 Jack綱，程式先算出近 6 小時
      沒說話（或從沒說過）的名單，再交 Claude 依人格指南即興生成
      整段肅清點名（含逐一 @名字），程式只檢查名字都有出現、
      缺的補上；AI 失敗才用固定句。已知 userId 真 tag，
      未知 userId 先用 @名字 文字。
      /summary 加 force=1 可略過 6 小時防重複、立即肅清一次。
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
from urllib.parse import quote

import requests
from flask import Flask, abort, request

app = Flask(__name__)

CHANNEL_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
CHANNEL_ACCESS_TOKEN = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "")
LINE_REPLY_URL = "https://api.line.me/v2/bot/message/reply"
LINE_PUSH_URL = "https://api.line.me/v2/bot/message/push"
BOT_NAME = "聊天的轉型正義"

AI_PROVIDER = os.environ.get("AI_PROVIDER", "openai").strip().lower()
AI_API_KEY = os.environ.get("AI_API_KEY", "")
_DEFAULT_MODELS = {"openai": "gpt-4o-mini", "anthropic": "claude-haiku-4-5"}
AI_MODEL = os.environ.get("AI_MODEL", "") or _DEFAULT_MODELS.get(AI_PROVIDER, "")
AI_MAX_TOKENS = 150  # 回覆限 1-3 句，不需要長輸出
AI_TIMEOUT_SECONDS = 25  # LINE replyToken 約 1 分鐘時效，留緩衝

UPSTASH_REDIS_REST_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_REDIS_REST_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "")
UPSTASH_TIMEOUT_SECONDS = 5
HISTORY_MAX = 60       # DB 每群組/使用者保留最近 60 則（全群記錄需要較長）
HISTORY_KEEP_AFTER_SUMMARY = 30

# 主動插話：累計未插話訊息達門檻才 push，且兩次至少間隔冷卻秒數。
# LINE 免費方案 push 額度有限（每月約 200 則），門檻+冷卻雙重節制。
INTERJECT_THRESHOLD = 15
INTERJECT_COOLDOWN_SECONDS = 10 * 60

# 六小時總結：/summary 被外部定時器敲時，近此秒數內有新訊息的群組才總結，
# 且距上次總結未滿此秒數的群組跳過（防定時器重敲/手動重打造成洗版燒額度）。
SUMMARY_WINDOW_SECONDS = 6 * 3600
SUMMARY_FALLBACK = "好 這六小時我都看完了 聊得不錯 你再想想"
# 肅清點名：超過此秒數沒說話（或從沒說過）就個別 tag；成員清單同步節流
SILENCE_WINDOW_SECONDS = SUMMARY_WINDOW_SECONDS
MEMBERS_SYNC_INTERVAL_SECONDS = 3600

WELCOME_MESSAGE = "我是沈默螺旋的終結者，群組的整頓者"

# 群組固定名單（使用者提供，機器人「聊天的轉型正義」不算）。
# LINE members/ids 可能 403 拿不到全員，肅清先以這份名單為準逐一檢查；
# 已知 userId（說過話/被 tag 過）真 tag，未知先 @名字 文字。
SEED_ROSTER = ("Vincent", "亞斯伯", "公魔", "吃素的", "嘲凱", "Jack綱")
# 肅清豁免：Jack綱 不抓出來 tag（其他人近 6 小時沒說話就逐一抓）。
ROLLCALL_EXEMPT_NAMES = frozenset({"Jack綱"})

# 真正敏感資料：只攔截索取密碼/驗證碼/私人地址等祕密與個資，不洩漏。
# 約嗎/邀約/承諾/價格/感情/道歉等一律不攔截，交 AI 聰明即興回覆。
SENSITIVE_REQUEST_RE = re.compile(
    r"(密碼|驗證碼|身分證字號|身分證號碼|銀行帳號|信用卡號|api\s*key|金鑰|私人地址|住家地址)"
    r".{0,8}(是什麼|多少|給我|告訴我|傳給我|貼出來|說出來)"
    r"|(住哪裡|住哪|地址是什麼|地址給我|定位給我|即時位置)"
    r"|(給我|告訴我|傳給我).{0,8}(密碼|驗證碼|身分證|銀行帳號|信用卡號|地址|定位)",
    re.IGNORECASE,
)
SENSITIVE_REPLY = "這個不能講，換個話題，你再想想別的"
HONESTY_KEYWORDS = ("自動回覆", "機器人嗎", "是本人嗎", "本人回的嗎", "ai回的", "AI回的")
HONESTY_REPLY = "我是自動回覆的助理，不是本人即時打的"

INTERJECT_FALLBACK = "好 你們聊到這 我只問一句 你真的這麼認為嗎？"
POKE_TOKEN = os.environ.get("POKE_TOKEN", "")
POKE_VINCENT_FALLBACK = ("好 Vincent 我承認剛剛沒看記錄就回 現在看完了 "
                         "人家罵我垃圾Ai 你補一句白痴 整頓先從我不狀況外開始 "
                         "你再想想 下一句誰先冷靜")


def _load_system_prompt() -> str:
    """system prompt = style_guide.md 全文 + 身分與長度補充。"""
    guide_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "style_guide.md")
    try:
        with open(guide_path, encoding="utf-8") as f:
            guide = f.read()
    except OSError:
        app.logger.warning("讀不到 style_guide.md，AI 只用身分說明")
        guide = ""
    # 人格與行為規則全在 style_guide.md（每次完整餵給 AI），
    # 這裡只留簡短指向，不散落重複指令。
    return (
        guide
        + "\n\n---\n"
        + "以上是你的完整人格指南，照指南回覆。"
          "只輸出要傳送的訊息本身，1-3 句，不要加引號或說明。"
    )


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
_poked_vincent: dict[str, bool] = {}  # context_key -> /poke-vincent 是否已推過
_last_summary_at: dict[str, float] = {}  # context_key -> 上次六小時總結時間
_updated_at: dict[str, float] = {}  # context_key -> 最後更新時間（記憶體 fallback）
_members: dict[str, dict] = {}  # context_key -> {userId: displayName}（記憶體 fallback）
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
            "last_interject_at": 0.0, "bot_message_ids": [],
            "poked_vincent": False, "last_summary_at": 0.0,
            "updated_at": 0.0, "members": {}, "last_spoke": {},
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
                state["poked_vincent"] = bool(data.get("poked_vincent"))
                state["last_summary_at"] = float(data.get("last_summary_at") or 0.0)
                state["updated_at"] = float(data.get("updated_at") or 0.0)
                mem = data.get("members") or {}
                state["members"] = {str(k): str(v) for k, v in mem.items()
                                     if k and v} if isinstance(mem, dict) else {}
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
            "poked_vincent": bool(_poked_vincent.get(context_key)),
            "last_summary_at": float(_last_summary_at.get(context_key) or 0.0),
            "updated_at": float(_updated_at.get(context_key) or 0.0),
            "members": dict(_members.get(context_key) or {}),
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
        _poked_vincent[context_key] = bool(state.get("poked_vincent"))
        _last_summary_at[context_key] = float(state.get("last_summary_at") or 0.0)
        _updated_at[context_key] = float(state.get("updated_at") or 0.0)
        _members[context_key] = dict(state.get("members") or {})
        _last_spoke[context_key] = dict(state.get("last_spoke") or {})
        _members_synced_at[context_key] = float(
            state.get("members_synced_at") or 0.0)
        _members_ids_status[context_key] = int(
            state.get("members_ids_status") or 0)


def _load_memory(context_key: str) -> tuple[str, list[dict]]:
    state = _load_state(context_key)
    return state["summary"], state["history"]


def _get_history(context_key: str) -> list[dict]:
    return _load_memory(context_key)[1]


def _transcript(history: list[dict]) -> str:
    """把 history 轉成逐行對話紀錄，標明每句是誰說的。"""
    lines = []
    for m in history or []:
        if not isinstance(m, dict):  # 舊格式字串等，容忍不掛
            lines.append(str(m or ""))
            continue
        content = str(m.get("content") or "")
        if m.get("role") == "assistant":
            lines.append(f"聊天的轉型正義（你）：{content}")
        elif m.get("name"):
            # content 已是「名字：文字」
            lines.append(content)
        else:
            lines.append(f"對方：{content}")
    return "\n".join(lines)


def _summarize(old_summary: str, history: list[dict]) -> str | None:
    """用 AI 把舊摘要+對話濃縮成長期記憶；AI 不可用回 None。"""
    if not AI_API_KEY:
        return None
    prompt = (
        "把以下群組對話濃縮成長期記憶摘要（繁體中文，300字內）："
        "記住成員名字/綽號/個性/口頭禪、重要事件、約定、喜好。"
        "只輸出摘要本身。\n\n舊摘要：\n" + (old_summary or "（無）")
        + "\n\n新對話：\n" + _transcript(history)
    )
    messages = [{"role": "user", "content": prompt}]
    try:
        if AI_PROVIDER == "openai":
            return _call_openai(messages, system="你是記憶摘要助手。", max_tokens=400) or None
        if AI_PROVIDER == "anthropic":
            return _call_anthropic(messages, system="你是記憶摘要助手。", max_tokens=400) or None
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
            # 最後發言時間（肅清點名判斷沉默者用）；名字查不到也照記
            state.setdefault("last_spoke", {})[str(user_id)] = time.time()
            if speaker and speaker != "群友":
                state.setdefault("members", {})[str(user_id)] = speaker
        content = f"{speaker}：{text}" if speaker else text
        state["history"].append({"role": "user", "name": speaker,
                                 "content": content, "ts": time.time()})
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
        state["history"].append(
            {"role": "assistant", "name": "聊天的轉型正義", "content": text,
             "ts": time.time()})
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


def _remember_bot_message_ids(context_key: str, message_ids) -> None:
    """存 reply/push 回傳的 sentMessages id（最近 50 個），供引用觸發比對。"""
    ids = [str(i) for i in (message_ids or []) if i]
    if not ids or not context_key:
        return
    with _history_lock:
        state = _load_state(context_key)
        merged = state["bot_message_ids"] + [i for i in ids
                                             if i not in state["bot_message_ids"]]
        state["bot_message_ids"] = merged[-BOT_MESSAGE_IDS_MAX:]
        _save_state(context_key, state)


def _is_quoted_bot_message(context_key: str, message: dict) -> bool:
    """訊息引用（quotedMessageId）的是不是機器人自己發過的訊息。"""
    quoted_id = message.get("quotedMessageId")
    if not quoted_id:
        return False
    return str(quoted_id) in _load_state(context_key)["bot_message_ids"]


def _remember_member(context_key: str, user_id: str, name: str) -> None:
    """存群組成員 userId↔displayName，供之後 textV2 真 tag。"""
    if not context_key or not user_id or not name or name == "群友":
        return
    with _history_lock:
        state = _load_state(context_key)
        if state.setdefault("members", {}).get(str(user_id)) != name:
            state["members"][str(user_id)] = name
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


def _silent_members(context_key: str, now: float | None = None,
                    window: float = SILENCE_WINDOW_SECONDS,
                    sync: bool = True) -> list:
    """近 window 秒沒說話（或從沒說過）的人 [(userId, name, last_ts)]，
    沉默最久的排前面（同樣久依 SEED_ROSTER 名單順序）。

    檢查對象以固定名單 SEED_ROSTER 為準，再補已知 members 與聊天記錄
    出現過的發話者；Jack綱（ROLLCALL_EXEMPT_NAMES）與機器人不抓。
    已知 userId 的人 userId 帶值（點名時真 tag），還不知道 userId 的
    固定名單成員 userId 為 ""（點名時 @名字 文字，等他說話/被 tag
    過學到 userId 後自動變真 tag）。最後發言時間取 last_spoke 與
    聊天記錄同名發言 ts 的較新者。名單固定已知，不再回 None/@All：
    沒人沉默就回 []。"""
    now = time.time() if now is None else now
    if sync:
        _sync_group_members(context_key, force=True)
    state = _load_state(context_key)
    members = state.get("members") or {}
    last_spoke = state.get("last_spoke") or {}
    history_last_by_name = _history_speakers(state)

    # 名字 -> (userId, 最後發言 ts)：同名多個 userId 取最後發言較新者
    by_name: dict[str, tuple[str, float]] = {}
    for uid, name in members.items():
        name = str(name or "").strip()
        if not name or name == "群友" or name == BOT_NAME:
            continue
        try:
            last = float(last_spoke.get(str(uid)) or 0.0)
        except (TypeError, ValueError):
            last = 0.0
        last = max(last, history_last_by_name.get(name, 0.0))
        if name not in by_name or last > by_name[name][1]:
            by_name[name] = (str(uid), last)

    # 候選：固定名單優先，其次已知 members / 歷史發話者（名單外的人也抓）
    candidates = list(SEED_ROSTER)
    for name in list(by_name) + list(history_last_by_name):
        if name not in candidates:
            candidates.append(name)

    roster_order = {name: i for i, name in enumerate(SEED_ROSTER)}
    silent = []
    for name in candidates:
        if name in ROLLCALL_EXEMPT_NAMES or name == BOT_NAME:
            continue
        uid, last = by_name.get(name, ("", 0.0))
        last = max(last, history_last_by_name.get(name, 0.0))
        if now - last > window:
            silent.append((uid, name, last))
    silent.sort(key=lambda s: (s[2], roster_order.get(s[1], len(SEED_ROSTER)),
                               s[1]))
    return silent

def _rollcall_line(context_key: str, silent="unset") -> str:
    """固定句型肅清點名——只當 AI 失敗/不可用時的 fallback，
    平常由 ai_rollcall 交 Claude 即興生成整段。逐一 @名字 抓沉默者
    （已知 userId 真 tag、未知文字 @，Jack綱 豁免）。沒人沉默就
    稱讚一句不 tag。silent 可傳入已算好的 _silent_members 結果，
    避免重複同步。"""
    if silent == "unset":
        silent = _silent_members(context_key)
    if silent is None:
        return "@All 六小時沒講話的人 人在哪 出來說一聲 你再想想"
    if not silent:
        return "好 這六小時大家都有講話 整頓合格 用力"
    tags = " ".join(f"@{name}" for _uid, name, _last in silent[:100])
    return f"{tags} 六小時沒講話了 人在哪 出來說一聲 你再想想"


def _ensure_rollcall_mentions(text: str, silent) -> str:
    """檢查 AI 即興的肅清段落有沒有逐一 @ 到沉默名單每個人，
    缺的把 @名字 補在段落後面（只補漏，不改 AI 寫的內容）。
    名字有出現但沒加 @ 不算（沒 @ 就不是 tag）；@Vincent123
    這種黏著英數的也不算 @Vincent。silent 為 None（拿不到名單）
    時至少確保有 @All；沒人沉默就不補。"""
    text = (text or "").strip()
    if silent is None:
        names = ["All"]
    else:
        names = []
        for _uid, name, _last in silent[:100]:
            name = str(name or "").strip()
            if name and name not in names:
                names.append(name)
    missing = [name for name in names
               if not re.search(rf"@{re.escape(name)}(?![A-Za-z0-9_])", text)]
    if not missing:
        return text
    tags = " ".join(f"@{name}" for name in missing)
    return f"{text} {tags}" if text else tags


_ROLLCALL_RE = re.compile(
    r"(肅清|點名|個別\s*tag|現在就\s*tag|tag\s*人"
    r"|沒(?:講話|說話|回應)的人.{0,6}tag)",
    re.IGNORECASE,
)


def _is_rollcall_request(text: str) -> bool:
    """是不是要求現在肅清/點名個別 tag 沉默者。
    「每六小時肅清一次」是定時規則（/summary 已在做），不立即 tag，
    交 AI 確認；帶「現在」才立即點名。"""
    cleaned = (text or "").strip()
    if not _ROLLCALL_RE.search(cleaned):
        return False
    if ("每六小時" in cleaned or "每6小時" in cleaned) \
            and "現在" not in cleaned:
        return False
    return True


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

    名字對照該群組狀態 members（userId↔displayName，從每則訊息累積）；
    @All/@群組各位/@所有人/@大家/@各位 轉 mentionee type=all。
    只有群組/聊天室（context C/R 開頭）能 mention；個人聊天或沒有
    可轉的 @ 時回一般 text。textV2 的 { } 是控制字元，一般文字裡的
    大括號要跳脫成 {{ }}。placeholder key 只用英數底線，每個 key
    都至少被引用一次（LINE 規則）。"""
    text = (text or "")[:5000]
    if not context_key or context_key[:1] not in ("C", "R") or "@" not in text:
        return {"type": "text", "text": text}
    try:
        members = _load_state(context_key).get("members") or {}
    except Exception:
        members = {}
    # 名字 -> userId（同名取最後存的）；長名字優先，避免短名吃掉長名
    name_to_id = {}
    for uid, name in members.items():
        if name and name != "群友":
            name_to_id[str(name)] = str(uid)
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
            "temperature": 0.7,
        },
        timeout=AI_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"].strip()


def _call_anthropic(messages: list[dict], system: str = SYSTEM_PROMPT, max_tokens: int = AI_MAX_TOKENS) -> str:
    resp = requests.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key": AI_API_KEY,
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        },
        json={
            "model": AI_MODEL,
            "system": system,
            "messages": messages,
            "max_tokens": max_tokens,
            "temperature": 0.7,
        },
        timeout=AI_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    blocks = resp.json().get("content", [])
    return "".join(b.get("text", "") for b in blocks if b.get("type") == "text").strip()


def _call_ai(messages: list[dict]) -> str | None:
    if not AI_API_KEY:
        return None
    try:
        if AI_PROVIDER == "openai":
            return _call_openai(messages) or None
        if AI_PROVIDER == "anthropic":
            return _call_anthropic(messages) or None
        app.logger.warning("不支援的 AI_PROVIDER: %s", AI_PROVIDER)
    except Exception:
        app.logger.exception("AI 呼叫失敗（provider=%s）", AI_PROVIDER)
    return None


def _context_block(context_key: str) -> str:
    """長期摘要 + 最近完整對話紀錄，給 AI 歸納分析用。
    記錄區塊加醒目標題，強調回覆前必須先讀完。"""
    summary, history = _load_memory(context_key)
    parts = []
    if summary:
        parts.append(f"【長期記憶摘要】\n{summary}")
    if history:
        parts.append(
            "【最近群組聊天記錄——回覆前必須先逐行讀完，每行開頭是發話者，"
            "最後一行就是最新訊息】\n"
            + _transcript(history)
            + "\n【聊天記錄結束】"
        )
    return "\n\n".join(parts)


def ai_reply(text: str, context_key: str, speaker: str = "") -> str | None:
    """依完整群組對話+摘要產生回覆；AI 不可用回 None。
    人格規則全在 style_guide.md，這裡只給記錄+最新訊息+簡短指向。"""
    context = _context_block(context_key)
    latest = f"{speaker}：{text}" if speaker else text
    prompt = (
        (context + "\n\n" if context else "")
        + f"【最新訊息（發話者：{speaker or '對方'}）】\n{latest}\n\n"
        + "照人格指南，先讀完上面的聊天記錄再回應最新訊息，1-3 句。"
    )
    return _call_ai([{"role": "user", "content": prompt}])


def ai_interject(context_key: str) -> str:
    """主動插話：依最近對話插一句，AI 失敗用固定句。人格全在指南。"""
    context = _context_block(context_key)
    prompt = (
        (context + "\n\n" if context else "")
        + "【情境】群組聊得很熱鬧，沒人 tag 你，你主動跳出來插一句話。"
          "照人格指南，先讀完上面的聊天記錄再插話，1-2 句。"
    )
    return _call_ai([{"role": "user", "content": prompt}]) or INTERJECT_FALLBACK


def ai_rollcall(context_key: str, silent="unset",
                situation: str = "") -> str:
    """肅清點名：程式只算沉默名單，整段話交 Claude 依人格指南即興
    生成（含逐一 @名字），不要固定句型；程式只檢查名字都有出現、
    缺的補上（_ensure_rollcall_mentions）。AI 失敗/未設定才用
    固定句 _rollcall_line。silent 可傳入已算好的 _silent_members
    結果，避免重複同步；situation 可補充情境（如被要求現在就 tag）。"""
    if silent == "unset":
        silent = _silent_members(context_key)
    context = _context_block(context_key)
    head = (context + "\n\n" if context else "") + "【情境】肅清點名時間"
    if situation:
        head += f"（{situation}）"
    if silent is not None and not silent:
        prompt = (
            head + "，這六小時大家都有講話，沒人需要被抓出來。"
            "照人格指南即興說一句整頓合格的話，1-2 句，不要 @ 任何人，"
            "不要固定句型，依最近聊天內容變化說法。"
        )
    else:
        if silent is None:
            roster = "- @All（拿不到成員名單，只能這樣抓）"
        else:
            now = time.time()
            lines = []
            for _uid, name, last in silent[:100]:
                if last:
                    hours = max(6, int((now - last) // 3600))
                    lines.append(f"- @{name}（約 {hours} 小時沒說話）")
                else:
                    lines.append(f"- @{name}（記錄裡從沒說過話）")
            roster = "\n".join(lines)
        prompt = (
            head + "，下面這些人近六小時沒說話，要逐一抓出來：\n"
            + roster + "\n\n"
            "照人格指南，先讀完上面的聊天記錄，再即興生成整段肅清點名，"
            "1-3 句。不要固定句型、不要照抄指南範例或你上一句的說法，"
            "依最近聊天內容和這些人的狀態變化語氣與切入點。"
            "必須把名單上每個 @名字 原樣逐一寫進段落裡，一個都不能漏，"
            "不要用 @All 代替個別點名，也不要 @ 名單以外的人。"
        )
    text = _call_ai([{"role": "user", "content": prompt}])
    if not text:
        return _rollcall_line(context_key, silent=silent)
    return _ensure_rollcall_mentions(text, silent)


def maybe_interject(source: dict, context_key: str) -> bool:
    """達門檻且過冷卻才 push 插話。回傳是否已插話。push 失敗不影響記錄，
    但一樣歸零計數+記時間，避免每則訊息重試燒 push 額度。"""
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
        _remember_bot_message_ids(context_key, sent_ids)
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
            # 踢不了人，改依固定名單個別 tag 沉默者整頓（Jack綱 豁免）
            if context_key[:1] in ("C", "R"):
                return KICK_REPLY + " " + _rollcall_line(context_key)
            return KICK_REPLY
        if mention_only:
            if context_key[:1] in ("C", "R"):
                return "叫我就是要整頓是不是 " + _rollcall_line(context_key)
            return "叫我就是要整頓是不是 你再想想"
    lowered = cleaned.lower()
    if any(k in lowered for k in ("你好", "哈囉", "hi", "hello")):
        return "嗨 有事跟我說就好"
    if "你是誰" in cleaned:
        return "我是聊天的轉型正義，沈默螺旋的終結者"
    if any(k in cleaned for k in ("謝謝", "感謝")):
        return "沒事 不會"
    return "我意思是 你想問的是哪個部分"


def generate_reply(text: str, context_key: str = "default",
                   already_recorded: bool = False, speaker: str = "",
                   mention_only: bool = False, quoted: bool = False) -> str:
    """依優先序產生回覆：代發言 > 真正敏感攔截 > 誠實表明 > AI > 規則 fallback。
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

    # 2. 真正敏感資料索取：不洩漏，簡短帶過（其餘約/承諾/價格等都不攔截）
    if reply is None and SENSITIVE_REQUEST_RE.search(cleaned):
        reply = SENSITIVE_REPLY

    # 3. 被問是否自動回覆：誠實表明是自動回覆助理，不提任何人名
    if reply is None and any(k in cleaned for k in HONESTY_KEYWORDS):
        reply = HONESTY_REPLY

    # 3.5 肅清/點名：程式算沉默名單（固定名單逐一抓，Jack綱 豁免），
    #     整段交 Claude 即興生成含逐一 @名字，不要只 @All、不要固定句型；
    #     程式只檢查名字都有出現、缺的補上，AI 失敗才用固定句
    if reply is None and context_key[:1] in ("C", "R") \
            and _is_rollcall_request(cleaned):
        reply = ai_rollcall(context_key, situation="有人要求現在就肅清點名")

    # 4. AI 回覆（去掉 @機器人 前綴再送，避免 AI 把提及當內容）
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

    # 5. AI 失敗或未設定：規則 fallback（只 tag 也依記錄回答，不沉默）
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
            _remember_bot_message_ids(context_key, sent_ids)
        return

    if event_type != "message":
        return

    message = event.get("message", {})
    if message.get("type") != "text":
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
        record_text = text + "（引用了上面一則訊息）" if quoted else text
        _record_message(context_key, speaker, record_text,
                        count_interject=is_group and not triggered,
                        user_id=source.get("userId") or "" if is_group else "")
        if is_group:
            # 被 tag 的人也存 userId↔名字（之後機器人才能反過來 tag 他，
            # 就算他本人還沒說過話）
            for mentionee in ((message.get("mention") or {})
                              .get("mentionees") or []):
                mid = mentionee.get("userId") or ""
                if mid and not mentionee.get("isSelf"):
                    msrc = dict(source, userId=mid)
                    _remember_member(context_key, mid,
                                     get_display_name(msrc))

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
            _remember_bot_message_ids(context_key, sent_ids)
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
              "又補一句「白痴」。照人格指南主動回他，開頭 @Vincent，1-2 句。"
        )
        text = _call_ai([{"role": "user", "content": prompt}]) or POKE_VINCENT_FALLBACK
        sent, sent_ids = push_text(context_key, text)
        if not sent:
            return {"ok": False, "reason": "push_failed", **debug}, 502
        _append_assistant(context_key, text, reset_interject=True)
        _remember_bot_message_ids(context_key, sent_ids)
        state = _load_state(context_key)
        state["poked_vincent"] = True  # 只推一次，防重複呼叫
        _save_state(context_key, state)
        return {"ok": True, "pushed": True, **debug}


def _recent_user_messages(history: list, since: float) -> list:
    """近窗內群友（非機器人自己）的訊息；無 ts 的舊記錄視為舊，不算。"""
    recent = []
    for m in history or []:
        if not isinstance(m, dict) or m.get("role") == "assistant":
            continue
        try:
            ts = float(m.get("ts") or 0.0)
        except (TypeError, ValueError):
            continue
        if ts >= since:
            recent.append(m)
    return recent


def ai_period_summary(context_key: str, recent: list, silent="unset") -> str:
    """六小時總結+肅清：依近 6 小時記錄，交 Claude 照人格指南即興
    生成整段（總結+歡迎+逐一 @名字 點名沉默者），不要固定句型；
    程式只檢查沉默名單名字都有出現、缺的補上。AI 失敗才用
    固定總結句+固定點名句。silent 可傳入已算好的 _silent_members
    結果；沒傳就只做總結不點名（舊呼叫相容）。"""
    summary = _load_memory(context_key)[0]
    prompt = (
        (f"【長期記憶摘要】\n{summary}\n\n" if summary else "")
        + "【最近六小時群組聊天記錄——先逐行讀完，每行開頭是發話者】\n"
        + _transcript(recent)
        + "\n【聊天記錄結束】\n\n"
    )
    if silent == "unset" or (silent is not None and not silent):
        prompt += ("【情境】六小時總結時間，照人格指南即興做總結+歡迎，"
                   "1-3 句，不要固定句型，不要 @ 任何人。")
        return _call_ai([{"role": "user", "content": prompt}]) \
            or SUMMARY_FALLBACK
    if silent is None:
        roster = "- @All（拿不到成員名單，只能這樣抓）"
    else:
        now = time.time()
        lines = []
        for _uid, name, last in silent[:100]:
            if last:
                hours = max(6, int((now - last) // 3600))
                lines.append(f"- @{name}（約 {hours} 小時沒說話）")
            else:
                lines.append(f"- @{name}（記錄裡從沒說過話）")
        roster = "\n".join(lines)
    prompt += (
        "【情境】六小時總結+肅清時間，下面這些人近六小時沒說話，"
        "要逐一抓出來：\n" + roster + "\n\n"
        "照人格指南即興生成整段：先依記錄總結+歡迎，再自然接到肅清點名，"
        "共 2-4 句。不要固定句型、不要照抄指南範例或你上一句的說法，"
        "依最近聊天內容和這些人的狀態變化語氣與切入點。"
        "必須把名單上每個 @名字 原樣逐一寫進段落裡，一個都不能漏，"
        "不要用 @All 代替個別點名，也不要 @ 名單以外的人。"
    )
    text = _call_ai([{"role": "user", "content": prompt}])
    if not text:
        return SUMMARY_FALLBACK + "\n" + _rollcall_line(context_key,
                                                         silent=silent)
    return _ensure_rollcall_mentions(text, silent)


@app.route("/summary", methods=["GET"])
def period_summary():
    """六小時總結+肅清：外部定時器每 6 小時敲一次。
    掃所有群組記憶（C/R 開頭；個人聊天不總結），近 6 小時有群友
    新訊息的群組 push Claude 即興整段（總結+歡迎+逐一 @名字 真 tag
    超過 6 小時沒說話（或從沒說過）的成員，固定名單 SEED_ROSTER，
    Jack綱 豁免；程式只檢查名字都有出現、缺的補上，AI 失敗才用
    固定句）；整群近 6 小時都沒新訊息時只 push 即興肅清點名。
    6 小時內已總結過（last_summary_at）跳過不重複；加 force=1
    略過此防重複、立即肅清一次（仍更新 last_summary_at）。
    需 ?token= 與環境變數 POKE_TOKEN 相符。
    回傳只含計數（scanned/pushed/skipped_*/force），不洩漏內容與 group id。"""
    token = request.args.get("token", "")
    if not POKE_TOKEN or not hmac.compare_digest(token, POKE_TOKEN):
        abort(403)
    force = request.args.get("force", "").strip().lower() in ("1", "true", "yes")
    now = time.time()
    since = now - SUMMARY_WINDOW_SECONDS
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
                    < SUMMARY_WINDOW_SECONDS:
                result["skipped_recent_summary"] += 1
                continue
            recent = _recent_user_messages(state.get("history") or [], since)
            # 程式只算沉默名單；整段交 Claude 即興生成含逐一 @名字，
            # 缺的名字程式補上，AI 失敗才用固定句。沒人沉默且有
            # 新訊息時只發總結不點名
            silent = _silent_members(context_key, now=now)
            if not recent and silent is not None and not silent:
                # 沒新訊息、也沒沉默者可點名：不 push
                # （force=1 時也一樣：有沉默者就立即肅清）
                result["skipped_no_new"] += 1
                continue
            if recent:
                text = ai_period_summary(context_key, recent, silent=silent)
            else:
                # 整群沉默：只即興肅清點名，不做總結
                text = ai_rollcall(context_key, silent=silent,
                                   situation="六小時肅清，整群都沒新訊息")
            sent, sent_ids = push_text(context_key, text)
            if not sent:
                # push 失敗不標記，下次定時敲再試（不燒額度：失敗不計）
                result["push_failed"] += 1
                continue
            _append_assistant(context_key, text, reset_interject=True)
            _remember_bot_message_ids(context_key, sent_ids)
            state = _load_state(context_key)
            state["last_summary_at"] = time.time()
            _save_state(context_key, state)
            result["pushed"] += 1
    return result


@app.route("/debug", methods=["GET"])
def debug_groups():
    """診斷肅清沒個別 tag：每群實際呼叫一次 members/ids 記錄狀態碼，
    回傳 members/last_spoke/history 發話者/silent 數量。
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
            silent = _silent_members(context_key, now=now, sync=False)
            groups.append({
                "members": len(state.get("members") or {}),
                "last_spoke": len(state.get("last_spoke") or {}),
                "history_speakers": len(_history_speakers(state)),
                "members_ids_status": status,
                "members_ids_count": len(ids) if ids is not None else None,
                "silent": len(silent) if silent is not None else None,
                "silent_fallback_all": silent is None,
            })
    return {"ok": True, "groups": groups}


@app.route("/", methods=["GET"])
def health():
    return f"{BOT_NAME} webhook server is running."


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port)
