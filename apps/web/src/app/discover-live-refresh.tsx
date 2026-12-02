"use client";

import { useEffect, useRef, useState, useTransition } from "react";
import { useRouter } from "next/navigation";

/**
 * Each refresh re-renders the whole server page, which is not cheap. The delay grows from a quick
 * first check to a slow one, and refreshing stops altogether after a while: a state that has not
 * settled by then is stuck, and the operator can still refresh by hand.
 */
const initialDelayMs = 2_500;
const maxDelayMs = 30_000;
const backoffFactor = 1.5;
const maxLiveRefreshMs = 5 * 60 * 1000;

export function DiscoverLiveRefresh(props: { active: boolean; reason: string | null }) {
  const { active, reason } = props;
  const router = useRouter();
  const [refreshCount, setRefreshCount] = useState(0);
  const [paused, setPaused] = useState(false);
  const [isPending, startTransition] = useTransition();
  const isPendingRef = useRef(false);

  useEffect(() => {
    isPendingRef.current = isPending;
  }, [isPending]);

  useEffect(() => {
    if (!active) {
      return;
    }

    setPaused(false);

    const startedAt = Date.now();
    let delayMs = initialDelayMs;
    let timer: number | undefined;

    const schedule = () => {
      if (Date.now() - startedAt + delayMs > maxLiveRefreshMs) {
        setPaused(true);
        return;
      }

      timer = window.setTimeout(() => {
        if (!isPendingRef.current) {
          startTransition(() => {
            router.refresh();
            setRefreshCount((current) => current + 1);
          });
        }

        delayMs = Math.min(Math.round(delayMs * backoffFactor), maxDelayMs);
        schedule();
      }, delayMs);
    };

    schedule();

    return () => {
      window.clearTimeout(timer);
    };
  }, [active, router, startTransition]);

  if (!active) {
    return null;
  }

  return (
    <div className="live-refresh" aria-live="polite">
      <div>
        <strong>{paused ? "Live refresh paused" : "Live refresh active"}</strong>
        <p>
          {reason ?? "Waiting for MongoDB state changes and refreshed media assets."}
          {paused ? " This has not settled for a few minutes, so automatic refreshing stopped." : ""}
        </p>
      </div>
      <button
        type="button"
        className="ghost-button"
        onClick={() => {
          startTransition(() => {
            router.refresh();
            setRefreshCount((current) => current + 1);
          });
        }}
      >
        {isPending ? "Refreshing..." : `Refresh now${refreshCount > 0 ? ` (${refreshCount})` : ""}`}
      </button>
    </div>
  );
}
