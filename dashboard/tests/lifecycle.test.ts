import { describe, expect, it } from "vitest";
import {
  BUY_PROGRESS_STEPS,
  CUSTODY_STATEMENT,
  custodyCopy,
  formatCountdown,
  isQuoteExpired,
  isResumableLifecycleState,
  lifecycleProgressIndex,
  remainingQuoteSeconds,
  resumeTargetForState,
} from "../lib/lifecycle";
import type { LifecycleState } from "../lib/api/types";

describe("BUY_PROGRESS_STEPS", () => {
  it("covers every non-failed lifecycle state in order", () => {
    expect(BUY_PROGRESS_STEPS.map((step) => step.id)).toEqual([
      "created",
      "awaiting_funds",
      "funded",
      "buying",
      "publishing",
      "ready",
    ]);
    for (const step of BUY_PROGRESS_STEPS) {
      expect(step.label.length).toBeGreaterThan(0);
    }
  });
});

describe("lifecycleProgressIndex", () => {
  it("maps each approved lifecycle state to its progress index", () => {
    const expected: Record<LifecycleState, number> = {
      created: 0,
      awaiting_funds: 1,
      funded: 2,
      buying: 3,
      publishing: 4,
      ready: 5,
      failed: -1,
    };
    for (const [state, index] of Object.entries(expected) as Array<
      [LifecycleState, number]
    >) {
      expect(lifecycleProgressIndex(state)).toBe(index);
    }
  });
});

describe("quote validity", () => {
  const EXPIRES_AT = "2026-10-17T09:35:00Z";
  const NOW = new Date("2026-10-17T09:30:00Z").getTime();

  it("returns whole remaining seconds before expiry", () => {
    expect(remainingQuoteSeconds(EXPIRES_AT, NOW)).toBe(300);
  });

  it("clamps to zero once the quote has expired", () => {
    expect(
      remainingQuoteSeconds(EXPIRES_AT, new Date("2026-10-17T09:40:00Z").getTime()),
    ).toBe(0);
  });

  it("accepts a Date or an epoch-millisecond number", () => {
    expect(remainingQuoteSeconds(EXPIRES_AT, NOW)).toBe(
      remainingQuoteSeconds(EXPIRES_AT, new Date(NOW)),
    );
  });

  it("flags expiry only once time passes the boundary", () => {
    expect(isQuoteExpired(EXPIRES_AT, NOW)).toBe(false);
    expect(
      isQuoteExpired(EXPIRES_AT, new Date("2026-10-17T09:35:00Z").getTime()),
    ).toBe(true);
  });

  it("formats a whole-second countdown as MM:SS", () => {
    expect(formatCountdown(300)).toBe("05:00");
    expect(formatCountdown(59)).toBe("00:59");
    expect(formatCountdown(0)).toBe("00:00");
    expect(formatCountdown(-5)).toBe("00:00");
  });
});

describe("resume helpers", () => {
  it("marks only nonterminal states as resumable", () => {
    for (const state of ["created", "awaiting_funds", "funded", "buying", "publishing"] as const) {
      expect(isResumableLifecycleState(state), state).toBe(true);
    }
    expect(isResumableLifecycleState("ready")).toBe(false);
    expect(isResumableLifecycleState("failed")).toBe(false);
  });

  it("maps each resumable state to its owning wizard step", () => {
    expect(resumeTargetForState("created")).toBe("storage");
    expect(resumeTargetForState("awaiting_funds")).toBe("fund");
    expect(resumeTargetForState("funded")).toBe("progress");
    expect(resumeTargetForState("buying")).toBe("progress");
    expect(resumeTargetForState("publishing")).toBe("progress");
    expect(resumeTargetForState("ready")).toBeNull();
    expect(resumeTargetForState("failed")).toBeNull();
  });
});

describe("custody copy", () => {
  it("selects the approved custody statement for both UI contexts", () => {
    expect(custodyCopy("fund")).toBe(CUSTODY_STATEMENT);
    expect(custodyCopy("settings")).toBe(CUSTODY_STATEMENT);
  });

  it("carries the required custody disclosures verbatim", () => {
    expect(CUSTODY_STATEMENT).toContain("held by the control plane");
    expect(CUSTODY_STATEMENT).toContain("no withdraw button");
    expect(CUSTODY_STATEMENT).toContain("spent only on batches whose owner is that key");
  });
});
