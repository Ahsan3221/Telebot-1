"""Brand, game catalog, and legacy unprefixed schema compatibility checks for WishWheel."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from crm import parse_account_template, parse_game, profile_text
from database import A, B, C, D, H, L, M, N, O, P, PROFILE_QUEUE, Q, S, T, U
from settings import BRAND, GAMES, PREFIX


def test_brand_and_cashmaster():
    assert BRAND == "WishWheel"
    assert PREFIX == "wishwheel"
    assert "CashMaster" in GAMES
    assert parse_game(["CASHMASTER"]) == "CashMaster"
    a = parse_account_template("👤 Username: Sarah333CM\n🔑 Password: 009988")
    assert (a.game, a.username, a.password) == ("CashMaster", "Sarah333CM", "009988")
    card = profile_text({"user_id": 42, "name": "Sarah", "username": "sarah"})
    assert "📌 CUSTOMER PROFILE — WISHWHEEL" in card


def test_legacy_unprefixed_and_wishwheel_table_names_preserved():
    assert U == "users"
    assert T == "topics"
    assert S == "staff"
    assert A == "wishwheel_accounts"
    assert L == "wishwheel_labels"
    assert N == "wishwheel_notes"
    assert D == "wishwheel_deposits"
    assert H == "wishwheel_activity"
    assert O == "wishwheel_outbox"
    assert Q == "wishwheel_shortcuts"
    assert B == "wishwheel_broadcasts"
    assert C == "wishwheel_account_captures"
    assert M == "wishwheel_broadcasts_mirrors"
    assert PROFILE_QUEUE == "wishwheel_profile_queue"
    assert P == PROFILE_QUEUE
