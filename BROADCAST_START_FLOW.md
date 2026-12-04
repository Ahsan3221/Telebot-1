# Broadcast Eligibility & Onboarding Workflow

**Operational behavior**
- Customers are transferred from Facebook to Telegram after promotional notification consent has already been obtained during onboarding.
- First-time users who send `/start` or a private support message receive **no extra Telegram opt-in prompt, popup, or buttons**. Existing welcome text and bonus/game selection menus remain unchanged.
- Customer-facing `/optin` and `/optout` commands have been removed from command handlers, Telegram public command menus, `/help`, and `/privacy`.
- Registration creates or updates customer metadata without fabricating synthetic `marketing_opt_in = TRUE` / `consent_updated_at` timestamps and never resets a previously recorded `marketing_opted_out = TRUE` withdrawal.
- Broadcast preview (`broadcast_draft`), confirmation (`broadcast_confirm`), and transactional pre-send delivery authorization (`outbox_authorize_and_mark_sending` / `_check_eligibility_row`) share one consistent predicate: `NOT is_blocked AND NOT bot_blocked AND NOT marketing_opted_out`.
- Pre-existing non-opted-out customer records (`marketing_opt_in = FALSE, marketing_opted_out = FALSE`) remain eligible without requiring duplicate Telegram enrollment or mutating stored legacy flags.
- Manual unsubscribe requests and customer removals are managed by the owner: setting `marketing_opted_out = TRUE` via `Database.opt_in(uid, False)` stops future broadcasts and cancels pending/pre-sending queued broadcast jobs while keeping support active; `/block` suspends both support and broadcasts; customer `/delete_data` removes the customer profile, queued jobs, and support topic.
- Sending a broadcast still requires the authorized staff member who drafted it to confirm the preview before queueing; customer broadcast deliveries remain paced at a minimum of `1.0` second (`BROADCAST_GAP_SECONDS`) on the dedicated notification worker.

**Important operational assumption**
Telegram does not provide cryptographic proof that a user who discovers the bot outside the Facebook onboarding link (for example via organic username search or a website referral link) previously granted Facebook consent. Restricting bot onboarding links to consented transfers and promptly recording manual removal requests remain operator responsibilities.
