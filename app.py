# -*- coding: utf-8 -*-
"""
بوت MansJob للرد على رسائل صفحات فيسبوك (Messenger Platform).

منطق الرد مُحدَّث بقواعد رودينا النهائية (2026-12-06):
- ٣ مسارات لكل مرسل: ١ باحث عن عمل / ٢ صاحب إعلان / ٣ استفسار آخر.
  المسار الثالث لا يُردّ عليه أبدًا — يُسجَّل ويُعلَّم للإدارة فقط.
- «اقرأ أولًا»: البوت يقرأ كل ما أرسله الشخص في المحادثة ويستخرج
  الموجود، ولا يسأل أبدًا عن بند مذكور أصلًا — يسأل عن الناقص فقط.
- «يا ترد رد عقلاني يا متردش»: لو لا يوجد رد منطقي مناسب، لا يُرسَل
  شيء وتُسجَّل المحادثة «تُركت بدون رد».
- محادثة قديمة (آخر رسالة من ١١ شهر أو أكتر): لا رد أبدًا، وتُسجَّل
  «قديمة — اتسابت» ولا تدخل أي مسار استكمال.
- التحية «أهلاً بحضرتك» مرة واحدة فقط في المحادثة، وبدون حشو.
- الباحث: سؤال واحد في كل مرة بالترتيب (السن ← المؤهل ← الوظيفة ←
  الخبرة ← السكن ← وسيلة التواصل بموافقته). بياناته لا تُنشر أبدًا،
  ومنشوره لا يُنشر إلا بموافقته الصريحة — وحتى بعدها يُعلَّم للإدارة
  ولا ينشره البوت بنفسه.
- صاحب الإعلان: رسالة واحدة نظيفة بالبنود الناقصة فعلًا فقط، بالتنسيق
  المعتمد في templates.py. عند الاكتمال يُعلَّم الإعلان «جاهز للنشر»
  ويُسجَّل للإدارة (فحص التكرار + النشر + رسالتا الإغلاق خطوات
  تشغيلية خارج البوت — انظر mark_published).
- لا يُردّ أبدًا (تسجيل وتعليم للإدارة فقط): القرارات المهمة، الشكاوى
  واتهامات الاحتيال، أسئلة بلا إجابة معروفة، صاحب عمل مجهول الهوية
  تمامًا، سائل عن معاد انترفيو، وتواصل غامض بلا مرجع/وظيفة مسماة.

كل حدث يُسجَّل في logs/conversations.jsonl، وكل قرار في سجل من نوع
"decision" فيه: track + decision + rule.
كل الأسرار من متغيرات البيئة فقط — لا توكنات في الكود:
  VERIFY_TOKEN, APP_SECRET, PAGE_ACCESS_TOKEN,
  PAGE_ACCESS_TOKENS (JSON اختياري: {"page_id": "token", ...})

تشغيل محلي للتجربة:
  pip install -r requirements.txt
  cp .env.example .env  (وعدّل القيم)  ثم:  python app.py
"""

import hashlib
import hmac
import json
import os
import re
import threading
from datetime import datetime, timedelta, timezone

import requests
from flask import Flask, abort, request

import templates as T

# ---------------------------------------------------------------
# الإعدادات من البيئة
# ---------------------------------------------------------------
VERIFY_TOKEN = os.environ.get("VERIFY_TOKEN", "")
APP_SECRET = os.environ.get("APP_SECRET", "")
GRAPH_VERSION = os.environ.get("GRAPH_VERSION", "v21.0")
PORT = int(os.environ.get("PORT", "5000"))

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(BASE_DIR, "data", "state.json")
LOG_FILE = os.path.join(BASE_DIR, "logs", "conversations.jsonl")
PUBLISHED_FILE = os.path.join(BASE_DIR, "data", "published_ads.json")

os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)

# محادثة آخر رسالة فيها أقدم من كده = قديمة (١١ شهر تقريبًا)
STALE_DAYS = 335


def page_tokens():
    """خريطة page_id -> Page Access Token من البيئة."""
    raw = os.environ.get("PAGE_ACCESS_TOKENS", "").strip()
    tokens = {}
    if raw:
        try:
            tokens = json.loads(raw)
        except json.JSONDecodeError:
            pass
    single = os.environ.get("PAGE_ACCESS_TOKEN", "").strip()
    if single:
        tokens.setdefault("_default", single)
    return tokens


def token_for(page_id):
    tokens = page_tokens()
    return tokens.get(page_id) or tokens.get("_default")


# ---------------------------------------------------------------
# التسجيل المنظم (JSONL) — كل حدث في سطر
# ---------------------------------------------------------------
_log_lock = threading.Lock()


def log_event(event):
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        **event,
    }
    with _log_lock:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")


def log_decision(conv, decision, rule, detail=None):
    """سجل قرار: ماذا فُعل بالمحادثة وبأي قاعدة.

    decision: replied / left_unanswered / escalated / flagged_ready /
              out_of_scope / stale / duplicate
    """
    record = {
        "type": "decision",
        "page_id": conv["page_id"],
        "sender_id": conv["sender_id"],
        "track": conv.get("track"),
        "decision": decision,
        "rule": rule,
    }
    if detail:
        record["detail"] = detail
    log_event(record)


def escalate(conv, kind, summary, extra=None):
    """تسجيل حالة لصندوق وارد الإدارة (تعليم للإدارة) في سجل الأحداث."""
    record = {
        "type": "escalation",
        "escalation_type": kind,
        "page_id": conv["page_id"],
        "sender_id": conv["sender_id"],
        "track": conv.get("track"),
        "summary": summary,
        "member_data": conv.get("data", {}),
        "status": "جديد",
    }
    if extra:
        record.update(extra)
    log_event(record)


# ---------------------------------------------------------------
# حالة المحادثات (محفوظة على القرص، مفتاحها page_id:sender_id)
# ---------------------------------------------------------------
_state_lock = threading.Lock()


def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError):
            return {}
    return {}


def save_state(state):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE_FILE)


def get_conversation(page_id, sender_id):
    with _state_lock:
        state = load_state()
        key = f"{page_id}:{sender_id}"
        conv = state.get(key)
        if conv is None:
            conv = {
                "page_id": page_id,
                "sender_id": sender_id,
                "state": "START",
                "track": None,
                "data": {},
                "greeted": False,
                "stale": False,
                "messages": [],
                "last_message_at": None,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            state[key] = conv
            save_state(state)
        return conv


def update_conversation(conv, **changes):
    with _state_lock:
        state = load_state()
        key = f"{conv['page_id']}:{conv['sender_id']}"
        conv.update(changes)
        conv["updated_at"] = datetime.now(timezone.utc).isoformat()
        state[key] = conv
        save_state(state)


# ---------------------------------------------------------------
# الإرسال عبر Graph API (Send API)
# ---------------------------------------------------------------
def send_message(page_id, recipient_id, text, quick_replies=None):
    token = token_for(page_id)
    if not token:
        log_event({"type": "send_failed", "reason": "no_page_token",
                   "page_id": page_id, "recipient_id": recipient_id})
        return None
    payload = {
        "recipient": {"id": recipient_id},
        "messaging_type": "RESPONSE",
        "message": {"text": text},
    }
    if quick_replies:
        payload["message"]["quick_replies"] = quick_replies
    url = f"https://graph.facebook.com/{GRAPH_VERSION}/me/messages"
    try:
        resp = requests.post(url, params={"access_token": token},
                             json=payload, timeout=20)
        result = resp.json() if resp.content else {}
        log_event({"type": "message_sent", "page_id": page_id,
                   "recipient_id": recipient_id, "text": text,
                   "graph_status": resp.status_code, "graph_result": result})
        return result
    except requests.RequestException as exc:
        log_event({"type": "send_failed", "reason": str(exc),
                   "page_id": page_id, "recipient_id": recipient_id})
        return None


def reply(conv, text, quick_replies=None):
    """إرسال رد مع مراعاة قاعدة التحية مرة واحدة.

    النصوص المارة هنا يجب ألا تبدأ بالتحية بنفسها؛ الدالة تضيف
    «أهلاً بحضرتك، » فقط لو دي أول مرة نرد في المحادثة.
    (الرسائل ذات التنسيق المعتمد حرفيًا — بنود صاحب الإعلان واعتذار
    خارج النطاق ورسالتا الإغلاق — تُبنى جاهزة بالتحية/بدونها في
    templates.py وتُرسل بـ send_message مباشرة مع تحديث greeted.)
    """
    if not conv.get("greeted"):
        text = f"{T.GREETING_WORD}، " + text
        update_conversation(conv, greeted=True)
    return send_message(conv["page_id"], conv["sender_id"], text,
                        quick_replies=quick_replies)


def send_recommendation(page_id, seeker_psid, ad_link):
    """ترشيح وظيفة: رابط الإعلان الأصلي فقط.

    لا يُستدعى تلقائيًا من تدفق المحادثة — المطابقة والترشيح إجراء
    تشغيلي، وبشرط موافقة الباحث المسجلة على الترشيحات.
    """
    return send_message(page_id, seeker_psid,
                        T.RECOMMENDATION.format(ad_link=ad_link))


# ---------------------------------------------------------------
# سجل الإعلانات الجاهزة/المنشورة (لفحص التكرار)
# ---------------------------------------------------------------
def load_published():
    if os.path.exists(PUBLISHED_FILE):
        try:
            with open(PUBLISHED_FILE, encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError):
            return []
    return []


def save_published(records):
    tmp = PUBLISHED_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(records, f, ensure_ascii=False, indent=1)
    os.replace(tmp, PUBLISHED_FILE)


def ad_key(phone, title):
    phone_digits = re.sub(r"\D", "", phone or "")
    title_norm = re.sub(r"\s+", " ", (title or "").strip())
    return f"{phone_digits}|{title_norm}"


def find_duplicate(phone, title, exclude_sender=None):
    """إعلان بنفس وسيلة التواصل ونفس المسمى اتسجل قبل كده؟"""
    key = ad_key(phone, title)
    if key == "|":
        return None
    for rec in load_published():
        if rec.get("key") == key and rec.get("sender_id") != exclude_sender:
            return rec
        if rec.get("key") == key and rec.get("status") == "published":
            return rec
    return None


def register_ad(conv, fields, status):
    records = load_published()
    key = ad_key(fields.get("phone"), fields.get("title"))
    records.append({
        "key": key,
        "page_id": conv["page_id"],
        "sender_id": conv["sender_id"],
        "phone": fields.get("phone"),
        "title": fields.get("title"),
        "status": status,  # ready / published
        "ts": datetime.now(timezone.utc).isoformat(),
    })
    save_published(records)


def mark_published(page_id, sender_id, post_link):
    """خطوة تشغيلية تُستدعى بعد نشر إعلان مكتمل في الجروب فعليًا.

    ترسل رسالتي الإغلاق المعتمدتين بالترتيب (الاستلام ثم الرابط)
    وتحدّث سجل الإعلانات إلى «منشور». البوت نفسه لا ينشر أبدًا.
    """
    conv = get_conversation(page_id, sender_id)
    fields = (conv.get("data") or {}).get("employer_fields") or {}
    records = load_published()
    key = ad_key(fields.get("phone"), fields.get("title"))
    for rec in records:
        if rec.get("key") == key and rec.get("sender_id") == sender_id:
            rec["status"] = "published"
            rec["post_link"] = post_link
    save_published(records)
    send_message(page_id, sender_id, T.PUBLISH_RECEIPT)
    send_message(page_id, sender_id, T.PUBLISH_LINK.format(link=post_link))
    update_conversation(conv, state="DONE")
    log_decision(conv, "replied", "رسالتا الإغلاق بعد النشر التشغيلي",
                 {"post_link": post_link})


# ---------------------------------------------------------------
# فهم الردود العامية + الاستخراج (قاعدة «اقرأ أولًا»)
# ---------------------------------------------------------------
ARABIC_DIGITS = str.maketrans("٠١٢٣٤٥٦٧٨٩", "0123456789")


def normalize(text):
    return (text or "").translate(ARABIC_DIGITS).strip()


def is_skip(text):
    return normalize(text) in T.SKIP_WORDS


def is_yes(text):
    return normalize(text) in T.YES_WORDS


def is_no(text):
    return normalize(text) in T.NO_WORDS


PHONE_RE = re.compile(r"(\+?2?0?1[0125]\d{8})")


def extract_phone(text):
    m = PHONE_RE.search(normalize(text).replace(" ", ""))
    return m.group(1) if m else None


AGE_RE = re.compile(r"(\d{2})\s*(?:سنة|سنه|عام|أعوام|اعوام)")
AGE_LABEL_RE = re.compile(r"(?:السن|سن|العمر|عمر)\s*:?\s*(\d{2})")
AGE_RANGE_RE = re.compile(r"(\d{2})\s*(?:-|–|الى|إلى|لـ|ل)\s*(\d{2})")
EXP_RE = re.compile(r"خبر[ةه]\s*(?:قد ايه|كام)?\s*:?\s*(\d+)")


def extract_age(text):
    t = normalize(text)
    for rx in (AGE_RE, AGE_LABEL_RE):
        m = rx.search(t)
        if m and 14 <= int(m.group(1)) <= 75:
            return int(m.group(1))
    return None


def extract_qualification(text):
    t = normalize(text)
    for hint in T.QUALIFICATION_HINTS:
        if hint in t:
            return hint
    return None


def has_any(text, hints):
    t = normalize(text)
    return any(h in t for h in hints)


def looks_like_complaint(text):
    return has_any(text, T.COMPLAINT_HINTS)


def asks_interview_time(text):
    return has_any(text, T.INTERVIEW_TIME_HINTS)


def needs_admin_decision(text):
    return has_any(text, T.DECISION_HINTS)


def is_vague(text):
    """تواصل غامض: تحية/طلب عام بلا وظيفة مسماة ولا بيانات."""
    t = normalize(text).strip(" .!،,")
    if t in T.VAGUE_EXACT:
        return True
    if len(t) <= 2:
        return True
    return False


def classify(text, attachments):
    """تصنيف أول رسالة ذات محتوى.

    يرجع: seeker / employer / other / vague / None (محتوى غير واضح المسار)
    """
    t = normalize(text)
    if is_vague(t) and not attachments:
        return "vague"
    if "مطلوب" in t or has_any(t, T.EMPLOYER_INTENT_HINTS) \
            or has_any(t, T.EMPLOYER_HINTS):
        return "employer"
    if has_any(t, T.SEEKER_VERB_HINTS):
        # باحث حقيقي = سمّى وظيفة أو مؤهل أو خبرة أو سن؛ غير كده غامض
        if has_any(t, T.JOB_KEYWORDS) or extract_qualification(t) \
                or extract_age(t) or "خبرة" in t or "خبره" in t:
            return "seeker"
        return "vague"
    if has_any(t, T.JOB_KEYWORDS) and ("شغل" in t or "وظيفة" in t
                                       or "وظيفه" in t):
        return "seeker"
    if has_any(t, T.OTHER_HINTS):
        return "other"
    if attachments:
        return None
    return None


# ---------------------------------------------------------------
# استخراج بيانات صاحب الإعلان من كل ما أرسله
# ---------------------------------------------------------------
def extract_employer_fields(full_text):
    t = normalize(full_text)
    f = {}
    f["phone"] = extract_phone(t)
    f["has_whatsapp"] = "واتساب" in t or "واتس" in t
    f["contact"] = f["phone"] or ("واتساب" if f["has_whatsapp"] else None)
    f["employer_type"] = next(
        (x for x in T.EMPLOYER_TYPES if x in t), None)
    places_in = [p for p in T.IN_SCOPE_PLACES if p in t]
    places_out = [p for p in T.OUT_OF_SCOPE_PLACES if p in t]
    f["in_scope"] = bool(places_in)
    f["out_of_scope"] = bool(places_out) and not places_in
    f["location_stated"] = bool(places_in or places_out)
    m = re.search(r"مطلوب\s+([^\n،,.]{2,40})", t)
    if m:
        f["title"] = m.group(1).strip()
    else:
        f["title"] = next((k for k in T.JOB_KEYWORDS if k in t), None)
    f["req_age"] = bool(AGE_RE.search(t) or AGE_RANGE_RE.search(t)
                        or "السن" in t)
    f["req_exp"] = "خبرة" in t or "خبره" in t
    f["req_gender"] = has_any(t, T.GENDER_HINTS)
    f["requirements"] = f["req_age"] or f["req_exp"] or f["req_gender"]
    f["salary_period"] = has_any(t, T.SALARY_PERIODS)
    f["salary_type"] = has_any(t, T.SALARY_TYPES)
    f["salary_complete"] = f["salary_period"] and f["salary_type"]
    f["hours"] = bool(re.search(r"ساعات|شيفت|شفت|وردية|ورديه", t))
    f["apply_method"] = has_any(t, T.APPLY_HINTS) or bool(f["phone"])
    return f


def missing_employer_items(f):
    """البنود الناقصة فعلًا فقط، بترتيب القائمة المعتمدة."""
    items = []
    if not f["employer_type"] and not f["location_stated"]:
        items.append("type_location")
    if not f["title"]:
        items.append("title")
    if not f["requirements"]:
        items.append("requirements")
    if not f["hours"]:
        items.append("hours")
    if not f["salary_complete"]:
        items.append("salary")
    if not f["apply_method"]:
        items.append("apply")
    if not f["contact"]:
        items.append("contact")
    return [k for k in T.EMPLOYER_ITEM_ORDER if k in items]


# ---------------------------------------------------------------
# مسار الباحث
# ---------------------------------------------------------------
def seeker_extract(data, text):
    """استخراج ما يمكن من رسالة الباحث (لا نسأل عنه تاني)."""
    age = extract_age(text)
    if age and not data.get("age"):
        data["age"] = age
    edu = extract_qualification(text)
    if edu and not data.get("edu"):
        data["edu"] = edu
    phone = extract_phone(text)
    if phone and not data.get("phone"):
        data["phone"] = phone
        data["phone_consent"] = True
        data["phone_private"] = True  # ممنوع النشر/المشاركة دون موافقة
    if not data.get("job"):
        job = next((k for k in T.JOB_KEYWORDS if k in normalize(text)), None)
        if job:
            data["job"] = job
    if not data.get("exp"):
        m = EXP_RE.search(normalize(text))
        if m:
            data["exp"] = m.group(0)
    if not data.get("residence"):
        t = normalize(text)
        if "ساكن" in t or "مقيم" in t or "سكني" in t or "سكنى" in t:
            place = next((p for p in T.IN_SCOPE_PLACES if p in t), None)
            if place:
                data["residence"] = place
    return data


def seeker_next_missing(data):
    for field in T.SEEKER_ORDER:
        if field == "phone":
            if not data.get("phone") and not data.get("phone_declined"):
                return "phone"
        elif not data.get(field):
            return field
    return None


def draft_seeker_post(data):
    """مسودة منشور بحث عن عمل من بيانات الباحث — للعرض عليه للموافقة.

    لا تحتوي أي بيانات خاصة (الهاتف والـCV لا يدخلان المنشور أبدًا)،
    والبوت لا ينشرها بنفسه في أي حال.
    """
    lines = ["ببحث عن فرصة عمل مناسبة."]
    if data.get("job"):
        lines.append(f"الوظيفة المطلوبة: {data['job']}.")
    details = []
    if data.get("age"):
        details.append(f"السن: {data['age']}")
    if data.get("edu"):
        details.append(f"المؤهل: {data['edu']}")
    if data.get("exp"):
        details.append(f"الخبرة: {data['exp']}")
    if data.get("residence"):
        details.append(f"مكان السكن: {data['residence']}")
    if details:
        lines.append("، ".join(details) + ".")
    lines.append("لمن لديه فرصة مناسبة، برجاء ترك تعليق على المنشور.")
    return "\n".join(lines)


def handle_seeker_message(conv, text, attachments):
    page_id, sid = conv["page_id"], conv["sender_id"]
    data = dict(conv.get("data", {}))
    if attachments:
        data.setdefault("cv_attachments", []).extend(attachments)
    data = seeker_extract(data, text)

    state = conv["state"]
    if state == "SEEKER_POST_OFFER":
        if is_yes(text):
            post_text = draft_seeker_post(data)
            data["draft_post"] = post_text
            update_conversation(conv, data=data, state="SEEKER_POST_REVIEW")
            send_message(page_id, sid,
                         T.SEEKER_POST_SHOW.format(post_text=post_text))
            log_decision(conv, "replied", "عرض مسودة منشور الباحث لموافقته")
        else:
            update_conversation(conv, data=data, state="DONE")
            send_message(page_id, sid, T.SEEKER_NO_POST)
            log_decision(conv, "replied", "الباحث لا يريد منشورًا")
        return
    if state == "SEEKER_POST_REVIEW":
        if is_yes(text) or normalize(text) == "موافق":
            # الموافقة سُجلت — النشر إجراء تشغيلي بعد مراجعة الإدارة
            update_conversation(conv, data=data, state="DONE")
            escalate(conv, "منشور باحث بانتظار النشر",
                     "باحث وافق على صيغة منشوره؛ بانتظار النشر التشغيلي "
                     "وإرسال الرابط له",
                     {"draft_post": data.get("draft_post")})
            send_message(page_id, sid, T.SEEKER_POST_APPROVED_ACK)
            log_decision(conv, "escalated",
                         "منشور باحث لا يُنشر إلا بموافقته — عُلّم للإدارة")
        else:
            data["draft_post"] = (data.get("draft_post", "") +
                                  f"\nملاحظة: {text}")
            update_conversation(conv, data=data, state="SEEKER_POST_REVIEW")
            send_message(page_id, sid,
                         T.SEEKER_POST_SHOW.format(
                             post_text=data["draft_post"]))
            log_decision(conv, "replied", "تعديل مسودة منشور الباحث")
        return

    # جمع البيانات: الرد الحالي إجابة عن آخر سؤال اتسأل (لو لسه فاضي)
    awaiting = data.get("awaiting")
    if awaiting and awaiting != "phone" and not data.get(awaiting) \
            and text and not is_skip(text):
        data[awaiting] = text.strip()
    if awaiting == "phone":
        if is_skip(text) or is_no(text):
            data["phone_declined"] = True
            data["phone_consent"] = False
        elif not data.get("phone"):
            data["phone_declined"] = True  # رد غير واضح = لا موافقة
            data["phone_consent"] = False

    nxt = seeker_next_missing(data)
    if nxt is None:
        data.pop("awaiting", None)
        update_conversation(conv, data=data, state="SEEKER_POST_OFFER")
        log_event({"type": "seeker_registered", "page_id": page_id,
                   "sender_id": sid, "track": "seeker",
                   "member_data": data})
        send_message(page_id, sid, T.SEEKER_DONE)
        send_message(page_id, sid, T.SEEKER_POST_OFFER_Q)
        log_decision(conv, "replied", "اكتملت بيانات الباحث")
        return
    data["awaiting"] = nxt
    update_conversation(conv, data=data, state="SEEKER_COLLECT")
    reply(conv, T.SEEKER_QUESTIONS[nxt])
    log_decision(conv, "replied", "سؤال واحد للباحث عن البند الناقص التالي",
                 {"field": nxt})


# ---------------------------------------------------------------
# مسار صاحب الإعلان
# ---------------------------------------------------------------
def handle_employer_message(conv, text, attachments):
    page_id, sid = conv["page_id"], conv["sender_id"]
    data = dict(conv.get("data", {}))
    if attachments:
        data["has_image"] = True

    # إعلان جديد بعد إعلان جاهز سابق = نبدأ تجميع من الصفر
    if conv["state"] == "EMPLOYER_READY" and "مطلوب" not in normalize(text) \
            and not attachments:
        log_decision(conv, "left_unanswered",
                     "لا يوجد رد عقلاني مناسب — الإعلان جاهز أصلًا")
        return
    if conv["state"] == "EMPLOYER_READY":
        data["ad_text"] = ""
        data.pop("last_missing_sent", None)
        data.pop("out_of_scope_sent", None)

    data["ad_text"] = (data.get("ad_text", "") + "\n" + (text or "")).strip()
    update_conversation(conv, data=data, state="EMPLOYER_COLLECT")

    full = "\n".join(
        m.get("text", "") for m in conv.get("messages", [])) + "\n" + text
    fields = extract_employer_fields(full)
    data["employer_fields"] = fields

    # خارج النطاق: اعتذار واحد معتمد فقط
    if fields["out_of_scope"]:
        if not data.get("out_of_scope_sent"):
            send_message(page_id, sid,
                         T.out_of_scope_text(conv.get("greeted", False)))
            update_conversation(conv, data={**data, "out_of_scope_sent": True},
                                greeted=True, state="DONE")
            log_decision(conv, "out_of_scope",
                         "مكان العمل خارج المنصورة/الدقهلية — اعتذار معتمد")
        else:
            update_conversation(conv, data=data)
            log_decision(conv, "left_unanswered",
                         "اعتذار خارج النطاق اتبعت قبل كده")
        return

    # نية نشر بدون محتوى إعلان لسه: نطلب الإعلان نفسه
    has_any_field = any([fields["employer_type"], fields["title"],
                         fields["contact"], fields["location_stated"]])
    if not has_any_field and not attachments and len(normalize(text)) < 60:
        update_conversation(conv, data=data)
        reply(conv, T.EMPLOYER_SEND_AD_ASK)
        log_decision(conv, "replied", "طلب إرسال نص الإعلان كاملًا")
        return

    # مجهول الهوية تمامًا: لا نوع ولا تواصل ولا مكان ولا طريقة تقديم
    if not fields["employer_type"] and not fields["contact"] \
            and not fields["location_stated"] and not fields["apply_method"]:
        update_conversation(conv, data=data, state="DONE")
        escalate(conv, "صاحب عمل مجهول الهوية",
                 "إعلان بلا نوع جهة عمل ولا وسيلة تواصل ولا مكان — "
                 "لا يدخل مسار الاستكمال")
        log_decision(conv, "escalated",
                     "صاحب عمل مجهول الهوية تمامًا — لا رد")
        return

    missing = missing_employer_items(fields)
    if not missing:
        # اكتمل: فحص تكرار ثم تعليم «جاهز للنشر» للإدارة — بدون نشر
        dup = find_duplicate(fields.get("phone"), fields.get("title"),
                             exclude_sender=sid)
        update_conversation(conv, data=data, state="EMPLOYER_READY")
        if dup:
            escalate(conv, "إعلان مكرر ومنشور قبل كده",
                     "نفس صاحب العمل ونفس الوظيفة سُجلت/نُشرت قبل كده؛ "
                     "لا يُعاد نشرها")
            log_decision(conv, "duplicate",
                         "إعلان مكرر — لا يُعاد نشره أبدًا")
            return
        register_ad(conv, fields, status="ready")
        escalate(conv, "إعلان مكتمل جاهز للنشر",
                 "بيانات الإعلان كاملة؛ بانتظار فحص التكرار/النطاق والنشر "
                 "التشغيلي ثم رسالتي الإغلاق")
        log_decision(conv, "flagged_ready",
                     "إعلان مكتمل — عُلّم جاهزًا للنشر للإدارة")
        return

    # لسه ناقص: رسالة واحدة بالبنود الناقصة — وبس لو القائمة اتغيرت
    if data.get("last_missing_sent") == missing:
        update_conversation(conv, data=data)
        log_decision(conv, "left_unanswered",
                     "الرسالة لم تضف بيانات جديدة — لا تكرار للطلب")
        return
    first = not conv.get("greeted")
    msg = T.missing_items_message(missing, first_reply=first,
                                  has_image=bool(data.get("has_image")))
    data["last_missing_sent"] = missing
    update_conversation(conv, data=data, greeted=True)
    send_message(page_id, sid, msg)
    log_decision(conv, "replied",
                 "رسالة واحدة بالبنود الناقصة فعلًا بالتنسيق المعتمد",
                 {"missing": missing})


# ---------------------------------------------------------------
# مسار الاستفسار الآخر: لا رد أبدًا — تسجيل وتعليم للإدارة فقط
# ---------------------------------------------------------------
def handle_other_message(conv, text):
    data = dict(conv.get("data", {}))
    data["inquiry"] = text
    update_conversation(conv, data=data, state="DONE")
    escalate(conv, "استفسار آخر", text)
    log_decision(conv, "escalated",
                 "المسار الثالث لا يُردّ عليه تلقائيًا — للإدارة فقط")


# ---------------------------------------------------------------
# رسائل حرة بعد انتهاء التدفق (طلبات على منشور الباحث المنشور)
# ---------------------------------------------------------------
def handle_free_message(conv, text, attachments):
    page_id, sid = conv["page_id"], conv["sender_id"]
    t = normalize(text)

    if any(w in t for w in T.RESTART_WORDS):
        update_conversation(conv, state="AWAITING_TRACK", track=None,
                            data={})
        send_message(page_id, sid, T.TRACK_ASK_PLAIN,
                     quick_replies=T.TRACK_QUICK_REPLIES)
        log_decision(conv, "replied", "إعادة بداية بطلب صريح من الشخص")
        return True
    if "حصلت على وظيفة" in t or "لقيت شغل" in t or "اشتغلت" in t:
        update_conversation(conv, state="SEEKER_GOT_JOB_DECISION")
        send_message(page_id, sid, T.SEEKER_GOT_JOB)
        log_decision(conv, "replied", "باحث أبلغ بحصوله على وظيفة")
        return True
    if conv.get("state") == "SEEKER_GOT_JOB_DECISION":
        if is_yes(t):
            escalate(conv, "حذف منشور باحث بعد حصوله على وظيفة",
                     "باحث أبلغ بحصوله على وظيفة ووافق على حذف منشوره")
            send_message(page_id, sid, T.SEEKER_GOT_JOB_DELETED)
        else:
            send_message(page_id, sid, T.SEEKER_GOT_JOB_KEPT)
        update_conversation(conv, state="DONE")
        log_decision(conv, "replied", "قرار الباحث بخصوص حذف منشوره")
        return True
    if "تعديل المنشور" in t or "عدّل المنشور" in t or "عدل المنشور" in t:
        send_message(page_id, sid, T.SEEKER_EDIT_REQUEST_ACK)
        log_decision(conv, "replied", "طلب تعديل منشور")
        return True
    if "حذف المنشور" in t or "احذف المنشور" in t:
        update_conversation(conv, state="SEEKER_DELETE_CONFIRM")
        send_message(page_id, sid, T.SEEKER_DELETE_CONFIRM_ASK)
        log_decision(conv, "replied", "طلب حذف منشور — طلب تأكيد")
        return True
    if conv.get("state") == "SEEKER_DELETE_CONFIRM" and t == "تأكيد الحذف":
        escalate(conv, "حذف منشور باحث",
                 "باحث أكد حذف منشوره بعبارة «تأكيد الحذف»")
        send_message(page_id, sid, T.SEEKER_DELETE_DONE)
        update_conversation(conv, state="DONE")
        log_decision(conv, "escalated", "حذف منشور باحث — للإدارة")
        return True
    return False


# ---------------------------------------------------------------
# المعالجة الرئيسية لرسالة واردة
# ---------------------------------------------------------------
def _event_datetime(event_ts_ms):
    if event_ts_ms:
        try:
            return datetime.fromtimestamp(event_ts_ms / 1000,
                                          tz=timezone.utc)
        except (ValueError, OSError, OverflowError):
            pass
    return datetime.now(timezone.utc)


def handle_message(page_id, sender_id, text, attachments=None, payload=None,
                   event_ts=None):
    conv = get_conversation(page_id, sender_id)
    attachments = attachments or []
    msg_dt = _event_datetime(event_ts)
    msg_iso = msg_dt.isoformat()

    log_event({"type": "message_received", "page_id": page_id,
               "sender_id": sender_id, "track": conv.get("track"),
               "state_before": conv["state"], "text": text,
               "payload": payload, "attachments": attachments})

    # ---- قاعدة القدم: آخر رسالة من ١١ شهر أو أكتر = لا رد أبدًا ----
    prev_at = conv.get("last_message_at")
    is_stale = conv.get("stale", False)
    if prev_at and not is_stale:
        try:
            prev_dt = datetime.fromisoformat(prev_at)
            if (msg_dt - prev_dt) >= timedelta(days=STALE_DAYS):
                is_stale = True
        except ValueError:
            pass
    messages = list(conv.get("messages", []))
    messages.append({"ts": msg_iso, "text": text or "",
                     "attachments": attachments})
    update_conversation(conv, messages=messages,
                        last_message_at=msg_iso, stale=is_stale)
    if is_stale:
        log_decision(conv, "stale", "قديمة — اتسابت",
                     {"last_message_at": prev_at})
        return

    text = text or ""
    t = normalize(text)

    # ---- أزرار/Postbacks ----
    if payload:
        if payload in ("GET_STARTED", "RESTART"):
            update_conversation(conv, state="AWAITING_TRACK", track=None,
                                data={})
            # reply() تضيف التحية مرة واحدة لو لسه متقالتش في المحادثة
            reply(conv, T.TRACK_ASK_PLAIN,
                  quick_replies=T.TRACK_QUICK_REPLIES)
            log_decision(conv, "replied", "بدء المحادثة من زر البدء")
            return
        if payload == "TRACK_SEEKER":
            update_conversation(conv, track="seeker", state="SEEKER_COLLECT",
                                data={})
            handle_seeker_message(conv, "", [])
            return
        if payload == "TRACK_EMPLOYER":
            update_conversation(conv, track="employer",
                                state="EMPLOYER_COLLECT", data={})
            reply(conv, T.EMPLOYER_SEND_AD_ASK)
            log_decision(conv, "replied", "طلب إرسال نص الإعلان كاملًا")
            return
        if payload == "TRACK_OTHER":
            update_conversation(conv, track="other")
            handle_other_message(conv, text or "استفسار آخر (من زر)")
            return

    # ---- فئات لا يُردّ عليها أبدًا (تسجيل + تعليم للإدارة) ----
    if text and looks_like_complaint(text):
        escalate(conv, "شكوى", text)
        log_decision(conv, "escalated",
                     "شكوى/اتهام — لا رد تلقائي، للإدارة فقط")
        return
    if text and asks_interview_time(text):
        escalate(conv, "سؤال عن معاد انترفيو",
                 "سأل عن معاد انترفيو — يُترك بدون رد تمامًا حتى تحدده "
                 "الإدارة", {"text": text})
        log_decision(conv, "left_unanswered",
                     "سؤال معاد انترفيو — لا رد أبدًا")
        return
    if text and needs_admin_decision(text):
        escalate(conv, "يحتاج قرار إداري", text)
        log_decision(conv, "escalated",
                     "قرار مهم (توظيف/راتب/استثناء/التزام) — للإدارة فقط")
        return

    state = conv["state"]

    # ---- بداية جديدة / تحديد المسار ----
    if state in ("START", "AWAITING_TRACK"):
        if state == "AWAITING_TRACK" and payload is None:
            track = classify(text, attachments)
            if track in (None, "vague"):
                attempts = (conv.get("data") or {}).get("routing_attempts", 0)
                if attempts < 1:
                    data = dict(conv.get("data", {}))
                    data["routing_attempts"] = attempts + 1
                    update_conversation(conv, data=data)
                    send_message(page_id, sender_id, T.TRACK_ASK_PLAIN,
                                 quick_replies=T.TRACK_QUICK_REPLIES)
                    log_decision(conv, "replied",
                                 "إعادة سؤال المسار مرة واحدة")
                else:
                    log_decision(conv, "left_unanswered",
                                 "مسار غير واضح بعد إعادة السؤال — لا رد")
                return
        else:
            track = classify(text, attachments)
        if track == "vague":
            log_decision(conv, "left_unanswered",
                         "تواصل غامض بلا وظيفة مسماة أو بيانات — لا رد")
            return
        if track is None:
            if not conv.get("greeted"):
                update_conversation(conv, state="AWAITING_TRACK")
                reply(conv, T.TRACK_ASK_PLAIN,
                      quick_replies=T.TRACK_QUICK_REPLIES)
                log_decision(conv, "replied",
                             "محتوى غير واضح المسار — سؤال تحديد مسار")
            else:
                log_decision(conv, "left_unanswered",
                             "لا يوجد رد عقلاني مناسب — تُركت بدون رد")
            return
        if track == "seeker":
            update_conversation(conv, track="seeker", state="SEEKER_COLLECT",
                                data={})
            handle_seeker_message(conv, text, attachments)
            return
        if track == "employer":
            update_conversation(conv, track="employer",
                                state="EMPLOYER_COLLECT", data={})
            handle_employer_message(conv, text, attachments)
            return
        if track == "other":
            update_conversation(conv, track="other")
            handle_other_message(conv, text)
            return

    # ---- داخل مسار نشط ----
    if conv.get("track") == "seeker" and state in (
            "SEEKER_COLLECT", "SEEKER_POST_OFFER", "SEEKER_POST_REVIEW"):
        handle_seeker_message(conv, text, attachments)
        return
    if conv.get("track") == "employer" and state in (
            "EMPLOYER_COLLECT", "EMPLOYER_READY"):
        handle_employer_message(conv, text, attachments)
        return

    # ---- محادثة منتهية: طلبات حرة أو بداية موضوع جديد ----
    if handle_free_message(conv, text, attachments):
        return
    update_conversation(conv, state="START", track=None, data={})
    handle_message(page_id, sender_id, text, attachments=attachments,
                   event_ts=event_ts)


# ---------------------------------------------------------------
# Flask — Webhook
# ---------------------------------------------------------------
app = Flask(__name__)


def verify_signature(raw_body):
    if not APP_SECRET:
        return True  # بيئة تطوير فقط — في الإنتاج APP_SECRET إلزامي
    signature = request.headers.get("X-Hub-Signature-256", "")
    if not signature.startswith("sha256="):
        return False
    expected = hmac.new(APP_SECRET.encode("utf-8"), raw_body,
                        hashlib.sha256).hexdigest()
    return hmac.compare_digest(signature[7:], expected)


@app.get("/webhook")
def webhook_verify():
    mode = request.args.get("hub.mode")
    token = request.args.get("hub.verify_token")
    challenge = request.args.get("hub.challenge", "")
    if mode == "subscribe" and token and token == VERIFY_TOKEN:
        return challenge, 200
    abort(403)


@app.post("/webhook")
def webhook_receive():
    raw = request.get_data()
    if not verify_signature(raw):
        abort(403)
    body = request.get_json(force=True, silent=True) or {}
    if body.get("object") != "page":
        return "ignored", 200
    for entry in body.get("entry", []):
        page_id = entry.get("id")
        for event in entry.get("messaging", []):
            sender_id = (event.get("sender") or {}).get("id")
            if not sender_id:
                continue
            event_ts = event.get("timestamp")
            if "message" in event:
                msg = event["message"]
                if msg.get("is_echo"):
                    continue  # تجاهل صدى رسائل الصفحة نفسها
                attachments = [
                    {"type": a.get("type"),
                     "url": (a.get("payload") or {}).get("url")}
                    for a in msg.get("attachments", [])
                ]
                quick = (msg.get("quick_reply") or {}).get("payload")
                handle_message(page_id, sender_id, msg.get("text", ""),
                               attachments=attachments, payload=quick,
                               event_ts=event_ts)
            elif "postback" in event:
                handle_message(page_id, sender_id, "",
                               payload=event["postback"].get("payload"),
                               event_ts=event_ts)
            else:
                log_event({"type": "event_ignored", "page_id": page_id,
                           "sender_id": sender_id,
                           "keys": list(event.keys())})
    return "EVENT_RECEIVED", 200


@app.get("/health")
def health():
    return {"status": "ok", "pages_configured": list(page_tokens().keys())}, 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT)
