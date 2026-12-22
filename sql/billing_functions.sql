-- Billing's only cross-tenant surface.
--
-- SECURITY DEFINER, owned by platoon_owner, SET search_path FROM CURRENT,
-- EXECUTE revoked from PUBLIC and granted to platoon_app: the pattern of
-- sql/auth_functions.sql and sql/admin_functions.sql. The webhook has no
-- session and no tenant — Stripe is the caller — so it cannot go through RLS
-- and must go through these instead. Nothing else may call them:
-- tests/test_billing.py greps server.py and fails the build if
-- billing_find_by_customer / billing_apply_stripe / billing_record_event are
-- reached from anywhere but the webhook, or billing_set_mode from anywhere
-- but a route behind @platform_admin_required, or billing_trial_get /
-- billing_trial_record (the trial ledger, below) with anything but the
-- signed-in caller's own Clerk id.
--
-- billing_apply_stripe writes ONLY the mirrored Stripe columns. It cannot
-- touch billing_mode or the trial stamps: those are ours, and a payload off
-- the wire must never be able to comp an account or extend a trial.
--
-- Dropped before recreated, like admin_functions.sql: CREATE OR REPLACE
-- cannot change a RETURNS TABLE column list, and a failing statement here
-- would stop the app booting.
DROP FUNCTION IF EXISTS billing_find_by_customer(text);
DROP FUNCTION IF EXISTS billing_apply_stripe(text, text, text, text, timestamptz, boolean);
DROP FUNCTION IF EXISTS billing_record_event(text);
DROP FUNCTION IF EXISTS billing_set_mode(int, text, text);
DROP FUNCTION IF EXISTS billing_trial_get(text);
DROP FUNCTION IF EXISTS billing_trial_record(text, timestamptz, timestamptz, timestamptz);

-- stripe_subscription_id comes back too: the webhook has to know which
-- subscription the account already holds before billing_apply_stripe adopts a
-- newer one, so the superseded one can be cancelled at Stripe instead of
-- quietly billing the same card forever. Reading it here keeps every
-- cross-tenant read inside the enumerated functions.
CREATE OR REPLACE FUNCTION billing_find_by_customer(p_customer text)
RETURNS TABLE (user_id int, root_id int, stripe_subscription_id text)
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  SELECT s.user_id, s.root_id, s.stripe_subscription_id
    FROM subscriptions s WHERE s.stripe_customer_id = p_customer;
$$;

-- A subscription event for an id other than the stored one is applied only
-- when it opens access (a new subscription supersedes the old) or when
-- nothing is stored yet. A late `deleted` for a subscription the account has
-- since replaced therefore cannot lock it — the shape of Resyrv's
-- cancellation incident. NULL arguments keep the stored value (the
-- invoice.payment_failed path knows only the customer and the status).
CREATE OR REPLACE FUNCTION billing_apply_stripe(p_customer text, p_subscription text, p_status text,
                                                p_lookup_key text, p_period_end timestamptz, p_cancel boolean)
RETURNS int
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  UPDATE subscriptions s
     SET stripe_subscription_id  = COALESCE(p_subscription, s.stripe_subscription_id),
         stripe_status           = p_status,
         stripe_price_lookup_key = COALESCE(p_lookup_key, s.stripe_price_lookup_key),
         current_period_end      = COALESCE(p_period_end, s.current_period_end),
         cancel_at_period_end    = COALESCE(p_cancel, s.cancel_at_period_end),
         updated_at              = now()
   WHERE s.stripe_customer_id = p_customer
     AND (p_subscription IS NULL
          OR s.stripe_subscription_id IS NULL
          OR s.stripe_subscription_id = p_subscription
          OR p_status IN ('active', 'trialing'))
     -- ...and a failed invoice never downgrades a locked status back into an
     -- open one. past_due is OPEN, so without this a late or one-off
     -- invoice.payment_failed would re-open a cancelled account.
     -- COALESCE, not a bare column: s.stripe_status is NULL until the first
     -- subscription event lands, and `NULL IN (...)` is NULL, so `NOT NULL`
     -- is NULL and the row silently fails to match -- a payment failure that
     -- beat customer.subscription.created was dropped without a trace.
     AND NOT (p_status = 'past_due' AND COALESCE(s.stripe_status, '') IN ('canceled', 'unpaid', 'incomplete_expired'))
     -- ...and a subscription that has ended stays ended. canceled and
     -- incomplete_expired are terminal at Stripe, but deliveries are not
     -- ordered, so a late or retried `active`/`trialing` event for that SAME
     -- subscription id used to re-open the account through the A14 adoption
     -- branch above. A different id is a genuinely new subscription (a
     -- re-subscribe through Checkout) and is still adopted. (unpaid is not
     -- terminal: paying the invoice really does make it active again.)
     AND NOT (COALESCE(s.stripe_status, '') IN ('canceled', 'incomplete_expired')
              AND (p_subscription IS NULL OR p_subscription = COALESCE(s.stripe_subscription_id, ''))
              AND p_status IS DISTINCT FROM s.stripe_status)
  RETURNING s.user_id;
$$;

-- true when this delivery is new; NULL (falsy) when it was already recorded.
CREATE OR REPLACE FUNCTION billing_record_event(p_event_id text)
RETURNS boolean
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  INSERT INTO stripe_events (event_id) VALUES (p_event_id)
  ON CONFLICT (event_id) DO NOTHING
  RETURNING true;
$$;

-- The /admin comp toggle. Creates the row if the account has not signed in
-- attached yet. Returns the account's root_id so the caller can audit it in
-- that tenant; no row when the user does not exist or belongs to no unit.
CREATE OR REPLACE FUNCTION billing_set_mode(p_user_id int, p_mode text, p_by text)
RETURNS int
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  INSERT INTO subscriptions (user_id, root_id, billing_mode, comped_by, updated_at)
  SELECT u.id, u.root_id, p_mode, p_by, now() FROM users u
   WHERE u.id = p_user_id AND u.root_id IS NOT NULL
  ON CONFLICT (user_id) DO UPDATE
     SET billing_mode = EXCLUDED.billing_mode, comped_by = EXCLUDED.comped_by, updated_at = now()
  RETURNING subscriptions.root_id;
$$;

-- The trial follows the login, not the users row. trial_ledger (created in
-- init_db(), no grants to platoon_app) holds the trial stamps every Clerk
-- identity has ever had, across tenants, so deleting an account and
-- re-inviting the same login -- or joining another organization -- inherits
-- the old trial instead of starting a fresh one. server.py calls these two
-- ONLY with the signed-in caller's own clerk_user_id, never one from a
-- request body or a backup file (tests/test_billing.py greps for it). An
-- empty id reads nothing and records nothing.
CREATE OR REPLACE FUNCTION billing_trial_get(p_clerk_user_id text)
RETURNS TABLE (trial_started_at timestamptz, trial_ends_at timestamptz, extended_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  SELECT t.trial_started_at, t.trial_ends_at, t.extended_at
    FROM trial_ledger t WHERE t.clerk_user_id = p_clerk_user_id AND p_clerk_user_id <> '';
$$;

-- Merge, never overwrite: the start only ever moves earlier, a used
-- extension is never cleared, and the end only ever moves earlier -- except
-- on the one write that records the extension itself, which is the only
-- thing that legitimately makes a trial longer. Once an extension is on
-- record its end is fixed. billing_rules.inherit_trial() is the same rule.
CREATE OR REPLACE FUNCTION billing_trial_record(p_clerk_user_id text, p_started timestamptz,
                                                p_ends timestamptz, p_extended timestamptz)
RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path FROM CURRENT AS $$
  INSERT INTO trial_ledger (clerk_user_id, trial_started_at, trial_ends_at, extended_at, updated_at)
  SELECT p_clerk_user_id, p_started, p_ends, p_extended, now()
   WHERE p_clerk_user_id <> '' AND p_started IS NOT NULL
  ON CONFLICT (clerk_user_id) DO UPDATE
     SET trial_started_at = LEAST(trial_ledger.trial_started_at, EXCLUDED.trial_started_at),
         extended_at      = LEAST(trial_ledger.extended_at, EXCLUDED.extended_at),
         trial_ends_at    = CASE
                              WHEN trial_ledger.extended_at IS NOT NULL THEN trial_ledger.trial_ends_at
                              WHEN EXCLUDED.extended_at IS NOT NULL
                                THEN COALESCE(EXCLUDED.trial_ends_at, trial_ledger.trial_ends_at)
                              ELSE LEAST(trial_ledger.trial_ends_at, EXCLUDED.trial_ends_at)
                            END,
         updated_at       = now();
$$;

DO $$
DECLARE f text;
BEGIN
  FOREACH f IN ARRAY ARRAY[
    'billing_find_by_customer(text)',
    'billing_apply_stripe(text, text, text, text, timestamptz, boolean)',
    'billing_record_event(text)',
    'billing_set_mode(int, text, text)',
    'billing_trial_get(text)',
    'billing_trial_record(text, timestamptz, timestamptz, timestamptz)']
  LOOP
    EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', f);
    EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO platoon_app', f);
  END LOOP;
END $$;
