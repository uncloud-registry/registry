"use client";

import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { InviteAcceptResult } from "../../lib/api/types";
import { getDefaultClient, useSessionStore } from "../../lib/stores/session";
import { Button } from "../ui/Button";

const GENERIC_FAILURE = "This invitation can't be accepted. It may be invalid or expired.";
const MIN_TOKEN_LENGTH = 16;
const acceptInFlight = new Map<string, Promise<InviteAcceptResult>>();

export function AcceptInvite({ token, client = getDefaultClient(), onConsumed }: { readonly token: string | null; readonly client?: ApiClient; readonly onConsumed?: () => void }) {
  const generation = useRef(0); const consumed = useRef(false); const [state, setState] = useState<"loading" | "success" | "failure">("loading");
  const status = useSessionStore((session) => session.status);
  const csrfToken = useSessionStore((session) => session.csrfToken);
  const userId = useSessionStore((session) => session.user?.id ?? null);
  useEffect(() => {
    const current = ++generation.current;
    if (!token || token.length < MIN_TOKEN_LENGTH) { if (!consumed.current) setState("failure"); return; }
    if (status === "anonymous") return;
    if (status !== "authenticated" || !csrfToken || userId === null) return;
    const key = `${token}:${userId}:${csrfToken}`;
    let request = acceptInFlight.get(key);
    if (!request) {
      request = client.call("acceptInvite", { body: { token } });
      acceptInFlight.set(key, request);
      void request.then(
        () => { if (acceptInFlight.get(key) === request) acceptInFlight.delete(key); },
        () => { if (acceptInFlight.get(key) === request) acceptInFlight.delete(key); },
      );
    }
    let active = true;
    // The token is used exactly once. It is never read from the URL here.
    void request.then((result) => {
      if (active && current === generation.current) setState(result.accepted ? "success" : "failure");
    }).catch(() => {
      if (active && current === generation.current) setState("failure");
    }).finally(() => { if (active && current === generation.current) { consumed.current = true; onConsumed?.(); } });
    return () => { active = false; };
  }, [client, csrfToken, onConsumed, status, token, userId]);
  if (state === "loading" && status !== "anonymous" && token && token.length >= MIN_TOKEN_LENGTH) return <section data-testid="accept-invite"><p role="status">Checking invitation…</p></section>;
  if (state === "success") return <section data-testid="accept-invite"><h2>Invitation accepted</h2><p>You can now access the registry.</p></section>;
  return <section data-testid="accept-invite"><h2>Invitation unavailable</h2><p role="alert">{status === "anonymous" ? "Sign in to accept this invitation." : GENERIC_FAILURE}</p>{status === "anonymous" ? <Button onClick={() => { window.history.pushState({}, "", "/login?returnTo=%2Faccept"); window.dispatchEvent(new PopStateEvent("popstate")); }}>Go to sign in</Button> : null}</section>;
}
