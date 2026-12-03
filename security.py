"""Authenticated encryption and controlled credential handling for legacy game accounts.

Security model:
- Persistent password storage is disabled by default (ACCOUNT_SECRET_STORAGE_ENABLED=false).
- When enabled, authenticated encryption (Fernet: AES-128-CBC + HMAC-SHA256) is required
  via an externally supplied ACCOUNT_ENCRYPTION_KEY.
- Missing or invalid key configuration fails closed for secret storage/recovery while
  leaving all non-secret customer support operations fully functional.
- Decrypted credentials are never exposed in shared staff topics, logs, or exceptions.
"""
import hmac
import logging

try:
    from cryptography.fernet import Fernet, InvalidToken
    _CRYPTO_AVAILABLE = True
except ImportError:  # pragma: no cover - fallback for stripped offline test environments
    Fernet = None
    InvalidToken = Exception
    _CRYPTO_AVAILABLE = False

log = logging.getLogger(__name__)

CIPHERTEXT_PREFIX = "fernet:v1:"


class SecretStorageError(RuntimeError):
    """Base error for fail-closed credential encryption/decryption failures."""


class SecretStorageDisabledError(SecretStorageError):
    """Raised when persistent secret storage is disabled by configuration."""


class SecretKeyUnavailableError(SecretStorageError):
    """Raised when ACCOUNT_ENCRYPTION_KEY is missing, invalid, or cryptography is unavailable."""


class SecretIntegrityError(SecretStorageError):
    """Raised when ciphertext authentication or decryption fails."""


class AccountSecretVault:
    """Fail-closed authenticated encryption wrapper for legacy game account credentials."""

    def __init__(self, key: str = "", *, storage_enabled: bool = False):
        self.storage_enabled = bool(storage_enabled)
        self._fernet = None
        self._key_error = None
        raw = (key or "").strip()
        if not raw:
            self._key_error = "ACCOUNT_ENCRYPTION_KEY is not configured"
            return
        if not _CRYPTO_AVAILABLE:
            self._key_error = "cryptography package is not installed"
            return
        try:
            self._fernet = Fernet(raw.encode("ascii"))
        except Exception:
            # Never echo the key value in exceptions or logs.
            self._key_error = "ACCOUNT_ENCRYPTION_KEY is not a valid Fernet key"

    @property
    def has_valid_key(self) -> bool:
        return self._fernet is not None

    @property
    def can_store_secrets(self) -> bool:
        return self.storage_enabled and self.has_valid_key

    @property
    def status_reason(self) -> str:
        if not self.storage_enabled:
            return "disabled"
        if self.has_valid_key:
            return "enabled"
        return self._key_error or "key_unavailable"

    def encrypt(self, plaintext: str) -> str:
        """Encrypt a secret using authenticated encryption. Fails closed if disabled or unkeyed."""
        if not self.storage_enabled:
            raise SecretStorageDisabledError(
                "Persistent account secret storage is disabled (ACCOUNT_SECRET_STORAGE_ENABLED=false)."
            )
        if not self._fernet:
            raise SecretKeyUnavailableError(
                self._key_error or "Encryption key unavailable; refusing plaintext fallback."
            )
        if not isinstance(plaintext, str) or not plaintext:
            raise ValueError("Secret value must be a non-empty string")
        token = self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")
        return CIPHERTEXT_PREFIX + token

    def encrypt_for_migration(self, plaintext: str) -> str:
        """Encrypt an existing legacy plaintext row during an authorized migration run.

        Requires a valid ACCOUNT_ENCRYPTION_KEY even if new secret writes are disabled.
        """
        if not self._fernet:
            raise SecretKeyUnavailableError(
                self._key_error or "Encryption key unavailable for credential migration."
            )
        if not isinstance(plaintext, str) or not plaintext:
            raise ValueError("Secret value must be a non-empty string")
        token = self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")
        return CIPHERTEXT_PREFIX + token

    def decrypt(self, ciphertext: str) -> str:
        """Decrypt an authenticated ciphertext. Fails closed if key is missing or token invalid."""
        if not self._fernet:
            raise SecretKeyUnavailableError(
                self._key_error or "Encryption key unavailable for secret decryption."
            )
        if not isinstance(ciphertext, str) or not ciphertext.startswith(CIPHERTEXT_PREFIX):
            raise SecretIntegrityError("Unsupported or malformed encrypted credential format.")
        payload = ciphertext[len(CIPHERTEXT_PREFIX):].encode("ascii")
        try:
            return self._fernet.decrypt(payload).decode("utf-8")
        except InvalidToken as exc:
            raise SecretIntegrityError("Encrypted credential failed authentication check.") from exc
        except Exception as exc:
            raise SecretIntegrityError("Encrypted credential could not be decrypted.") from exc

    def verify_encrypted_match(self, plaintext: str, ciphertext: str) -> bool:
        """Constant-time verification that ciphertext decrypts back to plaintext."""
        try:
            decrypted = self.decrypt(ciphertext)
        except SecretStorageError:
            return False
        return hmac.compare_digest(decrypted.encode("utf-8"), str(plaintext).encode("utf-8"))


async def migrate_legacy_account_passwords(
    db,
    vault: AccountSecretVault,
    *,
    batch_size: int = 100,
    clear_plaintext: bool = False,
    approved_by: int | None = None,
) -> dict:
    """Explicit, resumable migration for existing plaintext account passwords.

    Phase 1: Encrypt rows with plaintext passwords lacking encrypted ciphertext.
    Phase 2: Verify every migrated row decrypts back to the exact plaintext.
    Phase 3 (opt-in only): Clear plaintext ONLY when clear_plaintext=True,
    approved_by is provided, and verification succeeds with zero mismatches.
    """
    if not vault.has_valid_key:
        raise SecretKeyUnavailableError(
            vault._key_error or "Cannot migrate legacy credentials without ACCOUNT_ENCRYPTION_KEY."
        )
    if clear_plaintext and not approved_by:
        raise ValueError("Authorized approver ID is required before clearing legacy plaintext credentials.")

    encrypted_count = 0
    verified_count = 0
    mismatched_ids = []
    cleared_count = 0

    while True:
        batch = await db.legacy_plaintext_accounts_batch(limit=batch_size, unencrypted_only=True)
        if not batch:
            break
        updates = []
        for row in batch:
            ciphertext = vault.encrypt_for_migration(row["account_password"])
            updates.append((int(row["id"]), ciphertext))
        encrypted_count += await db.store_encrypted_account_batch(updates)

    # Verify all rows that have both plaintext and encrypted values before clearing anything.
    all_verified_ids = []
    last_id = 0
    while True:
        batch = await db.legacy_plaintext_accounts_batch(
            limit=batch_size, unencrypted_only=False, after_id=last_id
        )
        if not batch:
            break
        for row in batch:
            row_id = int(row["id"])
            last_id = max(last_id, row_id)
            ciphertext = row.get("account_password_encrypted")
            if not ciphertext or not vault.verify_encrypted_match(row["account_password"], ciphertext):
                mismatched_ids.append(row_id)
            else:
                verified_count += 1
                all_verified_ids.append(row_id)

    if clear_plaintext and all_verified_ids and not mismatched_ids:
        for start in range(0, len(all_verified_ids), batch_size):
            chunk = all_verified_ids[start:start + batch_size]
            cleared_count += await db.clear_verified_plaintext_accounts(chunk, actor_id=approved_by)

    remaining = await db.count_legacy_plaintext_accounts()
    log.info(
        "legacy_credential_migration_completed encrypted=%d verified=%d mismatched=%d cleared=%d remaining_plaintext=%d",
        encrypted_count,
        verified_count,
        len(mismatched_ids),
        cleared_count,
        remaining,
    )
    return {
        "encrypted": encrypted_count,
        "verified": verified_count,
        "mismatched_ids": mismatched_ids,
        "cleared": cleared_count,
        "remaining_plaintext": remaining,
    }


def generate_encryption_key() -> str:
    """Utility helper for operators generating a new ACCOUNT_ENCRYPTION_KEY offline."""
    if not _CRYPTO_AVAILABLE:
        raise SecretKeyUnavailableError("cryptography package is required to generate a Fernet key.")
    return Fernet.generate_key().decode("ascii")
