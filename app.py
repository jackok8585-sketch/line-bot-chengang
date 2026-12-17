"""宸綱的發言人 — LINE Messaging API webhook server.

設定（環境變數，不要把密鑰寫進程式碼）:
    LINE_CHANNEL_SECRET        LINE Developers 後台的 Channel secret
    LINE_CHANNEL_ACCESS_TOKEN  LINE Developers 後台的 Channel access token
    AI_PROVIDER                openai 或 anthropic（預設 openai）
    AI_API_KEY                 AI 服務的 API 金鑰；未設定時只用規則回覆
    AI_MODEL                   選填，預設 openai: gpt-4o-mini /
                               anthropic: claude-haiku-4-5

行為:
    - 驗證 X-Line-Signature，驗證失敗回 400。
    - 群組/聊天室：被 @提及（mention 含本機器人）或訊息含「發言人」才回覆。
    - 個人聊天：一律回覆。
    - 回覆優先序：代發言 > 高風險攔截 > 誠實表明身分 > AI 回覆 > 規則 fallback。
    - AI 的 system prompt 是 style_guide.md 全文；每群組/使用者在記憶體保留
      最近 10 則對話當上下文（重啟後清空）。
    - join 事件（被加入群組/聊天室）：發歡迎訊息。
"""

import base64
import hashlib
import hmac
import os
import threading
from collections import defaultdict, deque

import requests
from flask import Flask, abort, request

app = Flask(__name__)

CHANNEL_SECRET = os.environ.get("LINE_CHANNEL_SECRET", "")
CHANNEL_ACCESS_TOKEN = os.environ.get("LINE_CHANNEL_ACCESS_TOKEN", "")
LINE_REPLY_URL = "https://api.line.me/v2/bot/message/reply"
BOT_NAME = "宸綱的發言人"

AI_PROVIDER = os.environ.get("AI_PROVIDER", "openai").strip().lower()
AI_API_KEY = os.environ.get("AI_API_KEY", "")
_DEFAULT_MODELS = {"openai": "gpt-4o-mini", "anthropic": "claude-haiku-4-5"}
AI_MODEL = os.environ.get("AI_MODEL", "") or _DEFAULT_MODELS.get(AI_PROVIDER, "")
AI_MAX_TOKENS = 150  # 回覆限 1-3 句，不需要長輸出
AI_TIMEOUT_SECONDS = 25  # LINE replyToken 約 1 分鐘時效，留緩衝

WELCOME_MESSAGE = (
    "我是宸綱的發言人，代他回覆的助理\n"
    "群組裡 @我 或提到「發言人」我就會回\n"
    "要我代發言就說：發言人 幫我說 <內容>"
)

# 高風險關鍵字（依 style_guide.md 第 6、7 節）：承諾、付款、私人資料、
# 邀約答應、感情/道歉、醫療法律、帳號安全等，不自行決定，請宸綱本人確認。
HIGH_RISK_KEYWORDS = (
    # 承諾 / 答應 / 邀約
    "答應", "承諾", "保證", "一定會", "約嗎", "要不要來", "來不來",
    "出席", "參加嗎", "預約", "訂位", "明天見", "幾點見",
    # 付款 / 交易 / 借錢
    "付款", "匯款", "轉帳", "借錢", "借我", "還錢", "價格", "多少錢",
    "報價", "下單", "買嗎", "賣嗎", "合約", "簽約",
    # 私人資料 / 位置 / 帳號安全
    "地址", "住哪", "電話", "手機號碼", "密碼", "驗證碼", "身分證",
    "在哪裡", "位置", "定位", "帳號", "銀行",
    # 感情 / 道歉 / 重大決定
    "喜歡你", "愛你", "分手", "結婚", "道歉", "對不起是我",
    # 醫療 / 法律 / 工作機密
    "醫生", "醫院", "生病", "律師", "法院", "公司機密", "薪水",
)

NEEDS_REVIEW_REPLY = "這個我先不代他決定，等宸綱本人確認再回你"
HONESTY_KEYWORDS = ("自動回覆", "機器人嗎", "是本人嗎", "本人回的嗎", "ai回的", "AI回的")
HONESTY_REPLY = "我是代宸綱回覆的助理，不是他本人即時打的\n重要的事他會自己確認"


def _load_system_prompt() -> str:
    """system prompt = style_guide.md 全文 + 身分與長度補充。"""
    guide_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "style_guide.md")
    try:
        with open(guide_path, encoding="utf-8") as f:
            guide = f.read()
    except OSError:
        app.logger.warning("讀不到 style_guide.md，AI 只用身分說明")
        guide = ""
    return (
        guide
        + "\n\n---\n"
        + "你是「宸綱的發言人」，代宸綱在 LINE 好友群組與個人聊天回覆。"
        + "只輸出要傳送的訊息本身，1-3 句就夠，不要加引號或說明。"
    )


SYSTEM_PROMPT = _load_system_prompt()

# 對話上下文：key 為 groupId / roomId / userId，每個保留最近 10 則（記憶體，重啟清空）
_history_lock = threading.Lock()
_histories: dict[str, deque] = defaultdict(lambda: deque(maxlen=10))


def _get_history(context_key: str) -> list[dict]:
    with _history_lock:
        return list(_histories[context_key])


def _append_history(context_key: str, user_text: str, assistant_text: str) -> None:
    with _history_lock:
        history = _histories[context_key]
        history.append({"role": "user", "content": user_text})
        history.append({"role": "assistant", "content": assistant_text})


def verify_signature(body: bytes, signature: str) -> bool:
    """驗證 X-Line-Signature = base64(HMAC-SHA256(channel_secret, body))。"""
    if not CHANNEL_SECRET or not signature:
        return False
    digest = hmac.new(CHANNEL_SECRET.encode("utf-8"), body, hashlib.sha256).digest()
    expected = base64.b64encode(digest).decode("utf-8")
    return hmac.compare_digest(expected, signature)


def reply_text(reply_token: str, text: str) -> None:
    """用 replyToken 回覆一則文字訊息。"""
    if not CHANNEL_ACCESS_TOKEN or not reply_token:
        app.logger.warning("缺少 access token 或 replyToken，略過回覆")
        return
    resp = requests.post(
        LINE_REPLY_URL,
        headers={
            "Authorization": f"Bearer {CHANNEL_ACCESS_TOKEN}",
            "Content-Type": "application/json",
        },
        json={
            "replyToken": reply_token,
            "messages": [{"type": "text", "text": text[:5000]}],
        },
        timeout=10,
    )
    if resp.status_code != 200:
        app.logger.warning("LINE reply API 回應 %s: %s", resp.status_code, resp.text)


def is_mentioned(message: dict) -> bool:
    """訊息的 mention 是否包含本機器人（isSelf=True）。"""
    mention = message.get("mention") or {}
    for mentionee in mention.get("mentionees", []):
        if mentionee.get("isSelf"):
            return True
    return False


def _call_openai(messages: list[dict]) -> str:
    resp = requests.post(
        "https://api.openai.com/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {AI_API_KEY}",
            "Content-Type": "application/json",
        },
        json={
            "model": AI_MODEL,
            "messages": [{"role": "system", "content": SYSTEM_PROMPT}] + messages,
            "max_tokens": AI_MAX_TOKENS,
            "temperature": 0.7,
        },
        timeout=AI_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    return resp.json()["choices"][0]["message"]["content"].strip()


def _call_anthropic(messages: list[dict]) -> str:
    resp = requests.post(
        "https://api.anthropic.com/v1/messages",
        headers={
            "x-api-key": AI_API_KEY,
            "anthropic-version": "2023-06-01",
            "Content-Type": "application/json",
        },
        json={
            "model": AI_MODEL,
            "system": SYSTEM_PROMPT,
            "messages": messages,
            "max_tokens": AI_MAX_TOKENS,
            "temperature": 0.7,
        },
        timeout=AI_TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    blocks = resp.json().get("content", [])
    return "".join(b.get("text", "") for b in blocks if b.get("type") == "text").strip()


def ai_reply(text: str, context_key: str) -> str | None:
    """呼叫 AI 產生回覆；未設定金鑰、供應商不支援或呼叫失敗時回 None（走規則 fallback）。"""
    if not AI_API_KEY:
        return None
    messages = _get_history(context_key) + [{"role": "user", "content": text}]
    try:
        if AI_PROVIDER == "openai":
            reply = _call_openai(messages)
        elif AI_PROVIDER == "anthropic":
            reply = _call_anthropic(messages)
        else:
            app.logger.warning("不支援的 AI_PROVIDER: %s", AI_PROVIDER)
            return None
    except Exception:
        app.logger.exception("AI 呼叫失敗（provider=%s），改用規則 fallback", AI_PROVIDER)
        return None
    return reply or None


def rule_fallback(text: str) -> str:
    """AI 不可用時的簡單規則回覆（低風險：招呼、身分、致謝；其餘簡短反問）。"""
    cleaned = text.strip()
    lowered = cleaned.lower()
    if any(k in lowered for k in ("你好", "哈囉", "hi", "hello")):
        return "嗨 我是宸綱的發言人 有事跟我說就好"
    if "你是誰" in cleaned:
        return "我是宸綱的發言人，代他回訊息的助理"
    if any(k in cleaned for k in ("謝謝", "感謝")):
        return "沒事 不會"
    return "我意思是 你想問的是哪個部分"


def generate_reply(text: str, context_key: str = "default") -> str:
    """依優先序產生回覆：代發言 > 高風險攔截 > 誠實表明 > AI > 規則 fallback。"""
    cleaned = text.strip()

    # 1. 代發言模式：「發言人 幫我說 <內容>」→ 以發言人身分複述（宸綱本人指令，優先）
    for prefix in ("發言人 幫我說", "發言人幫我說", "@宸綱的發言人 幫我說"):
        if cleaned.startswith(prefix):
            content = cleaned[len(prefix):].strip(" ：:")
            if content:
                return f"宸綱表示：{content}"
            return "要幫你說什麼 格式是 發言人 幫我說 <內容>"

    # 2. 高風險訊息：不自行決定，請宸綱本人確認（指南第 7 節，優先於 AI）
    if any(k in cleaned for k in HIGH_RISK_KEYWORDS):
        return NEEDS_REVIEW_REPLY

    # 3. 被問是否自動回覆：誠實表明是代回助理，不謊稱本人即時打字（指南第 6 節）
    if any(k in cleaned for k in HONESTY_KEYWORDS):
        return HONESTY_REPLY

    # 4. AI 回覆（去掉 @機器人 前綴再送，避免 AI 把提及當內容）
    ai_text = cleaned.replace("@宸綱的發言人", "").strip() or cleaned
    reply = ai_reply(ai_text, context_key)
    if reply:
        _append_history(context_key, ai_text, reply)
        return reply

    # 5. AI 失敗或未設定：規則 fallback
    return rule_fallback(cleaned)


def handle_event(event: dict) -> None:
    event_type = event.get("type")
    reply_token = event.get("replyToken", "")

    if event_type == "join":
        # 被加入群組/聊天室
        reply_text(reply_token, WELCOME_MESSAGE)
        return

    if event_type == "follow":
        reply_text(reply_token, WELCOME_MESSAGE)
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

    # 個人聊天：一律回覆。群組/聊天室：被 @ 或提到「發言人」才回覆，避免吵群組。
    if source_type == "user" or is_mentioned(message) or "發言人" in text:
        reply_text(reply_token, generate_reply(text, context_key))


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


@app.route("/", methods=["GET"])
def health():
    return f"{BOT_NAME} webhook server is running."


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    app.run(host="0.0.0.0", port=port)
