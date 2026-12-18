"use client";

import styles from "./StorageBanner.module.css";
import { useEffect, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Stamp } from "../../lib/api/types";
import { selectWorstStamp, stampExpiryCopy, formatStampUtilization } from "../../lib/storage";
import { getDefaultClient } from "../../lib/stores/session";
import { useSessionStore } from "../../lib/stores/session";
import { subscribeTopUpCompletion } from "../../lib/top-up-attempt";
import { Button } from "../ui/Button";

export interface StorageBannerProps {
  readonly registryId: number;
  readonly client?: ApiClient;
  readonly onTopUp?: (stamp: Stamp) => void;
  readonly refreshKey?: number;
}

export function StorageBanner({ registryId, client, onTopUp, refreshKey = 0 }: StorageBannerProps) {
  const [stamp, setStamp] = useState<Stamp | null>(null);
  const [canTopUp, setCanTopUp] = useState(false);
  const [completionGeneration, setCompletionGeneration] = useState(0);
  const userId = useSessionStore((state) => state.user?.id);
  useEffect(() => subscribeTopUpCompletion(() => setCompletionGeneration((value) => value + 1)), []);
  useEffect(() => {
    const controller = new AbortController();
    const api = client ?? getDefaultClient();
    void Promise.all([
      api.call("listStamps", { pathParams: { registryId }, signal: controller.signal }),
      api.call("listMembers", { pathParams: { registryId }, signal: controller.signal }),
    ])
      .then(([result, members]) => {
        if (controller.signal.aborted || result.registryId !== registryId || members.registryId !== registryId) return;
        setStamp(selectWorstStamp(result.stamps));
        setCanTopUp(members.members.find((member) => member.userId === userId)?.capabilities.canTopUp ?? false);
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, [client, registryId, userId, refreshKey, completionGeneration]);
  if (!stamp) return null;
  return (
    <aside className={`${styles.banner} ${stamp.status === "active" ? styles.neutral : styles.warning}`} data-testid="storage-banner" role="status">
      <strong>{stamp.status === "active" ? "Storage is healthy" : "Storage needs attention"}</strong>
      <span data-testid="storage-banner-stamp"> {stamp.label}: {stampExpiryCopy(stamp)}; {formatStampUtilization(stamp)}</span>
      {onTopUp && canTopUp ? <Button variant="secondary" data-testid="storage-banner-top-up" onClick={() => onTopUp(stamp)}>Top up</Button> : null}
    </aside>
  );
}
