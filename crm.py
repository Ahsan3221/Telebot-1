"""Pure formatting, case-insensitive matching, raw command parsing, and staff template helpers."""
import hashlib
import html
import re
from dataclasses import dataclass

from settings import GAMES, LABELS, TRAFFIC_SOURCES, WORKFLOW
from telegram_errors import (
    classify_telegram_error,
    is_ambiguous_send_error,
    is_definitive_api_rejection,
    is_not_closed,
    is_not_modified,
    is_permanent_error,
    is_permission_error,
    is_profile_message_missing,
    is_source_message_missing,
    is_topic_closed,
    is_topic_definitively_missing,
    is_topic_missing,
    is_transient_network_error,
    is_unreachable_player,
    normalized_telegram_error,
    redact_secrets,
    retry_after_seconds,
    sanitize_error,
)

# Account suffixes used by staff; any positive number of consecutive '3's.
SUFFIX_GAMES = {
    's': 'Orionstars', 'fk': 'Firekirin', 'v': 'Vblink', 'u': 'Ultrapanda',
    'r': 'Riversweeps', 'j': 'Juwa', 'gv': 'GameVault', 'mw': 'Milkyway',
    'cm': 'CashMaster',
}
GAME_ALIASES = {
    'orion stars': 'Orionstars', 'fire kirin': 'Firekirin',
    'ultra panda': 'Ultrapanda', 'river sweeps': 'Riversweeps',
    'game vault': 'GameVault', 'milky way': 'Milkyway',
    'cash master': 'CashMaster',
}


def short(value, limit=120):
    return re.sub(r'\s+', ' ', str(value or '')).strip()[:limit]


def _clean_custom(value, label, limit):
    value = re.sub(r'\s+', ' ', str(value or '')).strip()
    if not value or len(value) > limit or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError(f'{label} must contain 1-{limit} printable characters')
    return value


def parse_game(args):
    if not args:
        return None
    key = short(args[0], 70).casefold()
    return next((g for g in GAMES if g.casefold() == key), GAME_ALIASES.get(key))


def parse_source(args):
    if not args:
        return None
    source = args[0].strip().casefold().removeprefix('src_')
    return TRAFFIC_SOURCES.get(source)


def normalize_label(value):
    """Identity key for case-insensitive labels; no predefined label restriction."""
    return _clean_custom(value, 'Label', 60).casefold()


def label_display(value, display=None):
    key = normalize_label(value)
    return LABELS.get(key, _clean_custom(display or value, 'Label', 60))


def normalize_game(value):
    v = _clean_custom(value, 'Game name', 60)
    return parse_game([v]) or v


def normalize_workflow(value):
    # Known statuses use snake_case; unknown staff-entered statuses are also allowed.
    v = _clean_custom(value, 'Workflow status', 60).casefold().replace('-', '_').replace(' ', '_')
    return v


def safe_username(value):
    """Allow user-defined usernames; preserve casing, normalize whitespace."""
    name = _clean_custom(value, 'Account username', 80).lstrip('@')
    if not name:
        raise ValueError('Account username cannot be blank')
    return name


def infer_game(username):
    name = safe_username(username)
    match = re.search(r'(?i)3+(fk|gv|mw|cm|s|v|u|r|j)$', name)
    if not match or match.start() == 0:
        return None
    return SUFFIX_GAMES[match.group(1).casefold()]


@dataclass(frozen=True)
class CapturedAccount:
    game: str
    username: str
    password: str | None = None


# Require both credential lines to avoid mistaking ordinary messages for accounts.
_USER_LINE = re.compile(r'^\s*(?:[^\w\n]{0,8}\s*)?(?:user\s*name|username|login\s*id)\s*[:：]\s*(.+?)\s*$', re.I | re.M)
_PASS_LINE = re.compile(r'^\s*(?:[^\w\n]{0,8}\s*)?(?:pass\s*word|password|passcode)\s*[:：]\s*(.*?)\s*$', re.I | re.M)
_PASS_LINE_REDACT = re.compile(r'^(\s*(?:[^\w\n]{0,8}\s*)?(?:pass\s*word|password|passcode)\s*[:：]\s*)(.*)$', re.I | re.M)
_GAME_LINE = re.compile(r'^\s*(?:[^\w\n]{0,8}\s*)?(?:game|platform)\s*[:：]\s*(.+?)\s*$', re.I | re.M)


def parse_account_template(text):
    """Parse outbound staff template only. Never parse free-form customer messages."""
    text = str(text or '')
    if len(text) > 4096:
        return None
    users, passes = _USER_LINE.findall(text), _PASS_LINE.findall(text)
    if len(users) != 1 or len(passes) != 1:
        return None
    try:
        username = safe_username(users[0])
        password = passes[0].strip()
        if not password or len(password) > 256 or any(ord(c) < 32 for c in password):
            return None
        # Explicit Game: overrides inference for custom/non-suffixed account names.
        games = _GAME_LINE.findall(text)
        game = normalize_game(games[0]) if len(games) == 1 else infer_game(username)
        if not game:
            return None
        return CapturedAccount(game, username, password)
    except ValueError:
        return None


def redact_account_credentials(text):
    """Mask password lines and secret patterns before any diagnostic or log output."""
    masked = _PASS_LINE_REDACT.sub(r'\1[REDACTED]', str(text or ''))
    return redact_secrets(masked)


def extract_raw_command_body(text, command='broadcast'):
    """Extract raw body after /<command>[@BotName], preserving newlines and spacing."""
    pattern = (
        r'^/'
        + re.escape(command)
        + r'(?:@[A-Za-z0-9_]+)?'
        + r'(?=\s|$)'
    )
    match = re.match(pattern, text or '', flags=re.IGNORECASE)
    if not match:
        raise ValueError('Invalid command')
    return (text or '')[match.end():].lstrip(' \t\r\n')


_LABEL_QUOTED_RE = re.compile(
    r'^--label=(?:"([^"]+)"|\'([^\']+)\')(?:[ \t]*\r?\n|[ \t]+|$)',
    re.IGNORECASE,
)
_LABEL_PLAIN_RE = re.compile(
    r'^--label=(\S+)(?:[ \t]*\r?\n|[ \t]+|$)',
    re.IGNORECASE,
)


def parse_broadcast_command(text, command='broadcast'):
    """Parse optional --label=... without rebuilding or flattening multiline body text."""
    remainder = extract_raw_command_body(text, command=command)
    label = None
    quoted = _LABEL_QUOTED_RE.match(remainder)
    if quoted:
        raw_label = quoted.group(1) if quoted.group(1) is not None else quoted.group(2)
        label = normalize_label(raw_label)
        remainder = remainder[quoted.end():]
    else:
        plain = _LABEL_PLAIN_RE.match(remainder)
        if plain:
            label = normalize_label(plain.group(1))
            remainder = remainder[plain.end():]
    body = remainder.rstrip()
    return label, body


def topic_title(row):
    key = row.get('primary_label') or 'new'
    label = row.get('primary_label_display') or LABELS.get(key, key)
    name = short(row.get('name') or row.get('username') or str(row['user_id']), 48)
    game = short(row.get('game'), 30)
    return (f'{label} | {name}' + (f' | {game}' if game else ''))[:120]


def profile_text(row, accounts=(), labels=(), notes=(), deposits=()):
    handle = f"@{row['username']}" if row.get('username') else '(no Telegram username)'
    def tag(x):
        if isinstance(x, dict):
            return label_display(x['label'], x.get('label_display'))
        return label_display(x)
    tags = ', '.join(tag(x) for x in labels) or '🆕 New'
    acct = '\n'.join(f"  • {x['game']}: {short(x['account_username'], 80)}" for x in accounts) or '  (none saved)'
    note_lines = '\n'.join(f"  • {short(x['body'], 200)}" for x in notes[:3]) or '  (none)'
    amount = float(deposits['amount']) if deposits else 0.0
    return (
        '📌 CUSTOMER PROFILE — WISHWHEEL\n'
        '━━━━━━━━━━━━━━━━━━\n'
        f"👤 {short(row.get('name'), 90)}\n"
        f'🔗 {handle}\n🆔 {row["user_id"]}\n'
        f'🏷 {tags}\n'
        f"🎮 Selected: {row.get('game') or 'None'}\n"
        f"📋 Status: {row.get('workflow_status') or 'new'}\n"
        f"🚫 Support access: {'BLOCKED' if row.get('is_blocked') else 'ACTIVE'}\n"
        f"👨‍💼 Assigned staff ID: {row.get('assigned_staff') or 'Unassigned'}\n"
        '━━━━━━━━━━━━━━━━━━\n'
        f'🎮 SAVED GAME ACCOUNTS\n{acct}\n'
        '━━━━━━━━━━━━━━━━━━\n'
        f'📝 LATEST NOTES\n{note_lines}\n'
        '━━━━━━━━━━━━━━━━━━\n'
        f"💳 Recorded deposits: {deposits['count'] if deposits else 0} | ${amount:.2f}\n"
        f"🎁 Bonus: {row.get('bonus') or 'None'}\n"
        f"📊 Source: {row.get('source') or 'Direct'}\n"
        'ℹ️ Use /profile, /accounts, /setaccount, /label, /note.\n'
        '⚠️ Amounts are staff-entered records, not payment-provider verification.'
    )[:3950]


def profile_content_hash(body):
    """Stable digest used to skip redundant profile edit_message_text API calls."""
    return hashlib.sha256(str(body or '').encode('utf-8')).hexdigest()


def escape_text(value):
    return html.escape(str(value), quote=False)


def retry_delay(attempt):
    return min(3600, 2 ** min(int(attempt), 10))


def _percentile(sorted_values, fraction):
    if not sorted_values:
        return None
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    idx = (len(sorted_values) - 1) * float(fraction)
    lo = int(idx)
    hi = min(len(sorted_values) - 1, lo + 1)
    weight = idx - lo
    return float(sorted_values[lo] * (1.0 - weight) + sorted_values[hi] * weight)


def compute_support_latency_summary(records):
    """Aggregate Telegram transport delivery latency separately from human staff response time.

    Each record is a mapping containing:
      - direction: 'customer' | 'staff' | 'shortcut'
      - state: outbox job state
      - created_at: datetime
      - first_attempt_at: datetime | None
      - delivered_at: datetime | None
      - delivery_verified: bool | None

    Unverified historical 'sent' rows are counted separately under legacy_unverified_jobs
    and excluded from verified transport latency percentiles.
    """
    verified_e2e = []
    verified_queue_wait = []
    legacy_unverified = 0
    failed = 0
    uncertain = 0
    by_direction = {}

    for rec in records:
        direction = rec.get('direction')
        if direction not in ('customer', 'staff', 'shortcut'):
            continue
        bucket = by_direction.setdefault(direction, {
            'verified_jobs': 0,
            'legacy_unverified_jobs': 0,
            'e2e_samples': [],
            'queue_wait_samples': [],
        })
        state = rec.get('state')
        if state == 'dead':
            failed += 1
            continue
        if state == 'uncertain':
            uncertain += 1
            continue
        if state != 'sent' or rec.get('delivered_at') is None or rec.get('created_at') is None:
            continue
        if rec.get('delivery_verified') is not True:
            legacy_unverified += 1
            bucket['legacy_unverified_jobs'] += 1
            continue
        e2e = max(0.0, (rec['delivered_at'] - rec['created_at']).total_seconds())
        verified_e2e.append(e2e)
        bucket['verified_jobs'] += 1
        bucket['e2e_samples'].append(e2e)
        if rec.get('first_attempt_at') is not None:
            qwait = max(0.0, (rec['first_attempt_at'] - rec['created_at']).total_seconds())
            verified_queue_wait.append(qwait)
            bucket['queue_wait_samples'].append(qwait)

    verified_e2e.sort()
    verified_queue_wait.sort()
    per_dir = {}
    for direction, bucket in by_direction.items():
        e2e_sorted = sorted(bucket['e2e_samples'])
        qw_sorted = sorted(bucket['queue_wait_samples'])
        per_dir[direction] = {
            'verified_jobs': bucket['verified_jobs'],
            'legacy_unverified_jobs': bucket['legacy_unverified_jobs'],
            'median_transport_seconds': _percentile(e2e_sorted, 0.5),
            'p95_transport_seconds': _percentile(e2e_sorted, 0.95),
            'max_transport_seconds': float(e2e_sorted[-1]) if e2e_sorted else None,
            'median_queue_wait_seconds': _percentile(qw_sorted, 0.5),
            'p95_queue_wait_seconds': _percentile(qw_sorted, 0.95),
        }

    return {
        'metric_scope': 'telegram_transport_latency_only',
        'includes_human_response_time': False,
        'verified_delivered_jobs': len(verified_e2e),
        'legacy_unverified_jobs': legacy_unverified,
        'failed_jobs': failed,
        'uncertain_jobs': uncertain,
        'median_transport_seconds': _percentile(verified_e2e, 0.5),
        'p95_transport_seconds': _percentile(verified_e2e, 0.95),
        'max_transport_seconds': float(verified_e2e[-1]) if verified_e2e else None,
        'median_queue_wait_seconds': _percentile(verified_queue_wait, 0.5),
        'p95_queue_wait_seconds': _percentile(verified_queue_wait, 0.95),
        'by_direction': per_dir,
    }


__all__ = [
    'SUFFIX_GAMES',
    'GAME_ALIASES',
    'CapturedAccount',
    'short',
    'parse_game',
    'parse_source',
    'normalize_label',
    'label_display',
    'normalize_game',
    'normalize_workflow',
    'safe_username',
    'infer_game',
    'parse_account_template',
    'redact_account_credentials',
    'extract_raw_command_body',
    'parse_broadcast_command',
    'topic_title',
    'profile_text',
    'profile_content_hash',
    'escape_text',
    'retry_delay',
    'compute_support_latency_summary',
    'normalized_telegram_error',
    'is_not_modified',
    'is_not_closed',
    'is_topic_closed',
    'is_topic_definitively_missing',
    'is_topic_missing',
    'is_profile_message_missing',
    'is_source_message_missing',
    'is_unreachable_player',
    'is_permission_error',
    'is_permanent_error',
    'is_transient_network_error',
    'is_ambiguous_send_error',
    'is_definitive_api_rejection',
    'classify_telegram_error',
    'retry_after_seconds',
    'redact_secrets',
    'sanitize_error',
]
