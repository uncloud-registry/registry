"use client";

import { useEffect, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Stamp } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { formatStampUtilization, stampExpiryCopy } from "../../lib/storage";
import { Button } from "../ui/Button";
import { CapacityBar } from "../ui/CapacityBar";
import { EmptyState } from "../ui/EmptyState";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";
import { Panel } from "../ui/Panel";
import styles from "./StampTable.module.css";

export interface StampTableProps {
  readonly registryId: number;
  readonly client?: ApiClient;
  readonly onTopUp?: (stamp: Stamp) => void;
  readonly canTopUp?: boolean;
}

export function StampTable({ registryId, client, onTopUp, canTopUp = false }: StampTableProps) {
  const [stamps, setStamps] = useState<Stamp[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [error, setError] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    void (client ?? getDefaultClient()).call("listStamps", { pathParams: { registryId }, signal: controller.signal })
      .then((result) => {
        if (controller.signal.aborted || result.registryId !== registryId) return;
        setStamps(result.stamps);
        setLoaded(true);
        setError(false);
      })
      .catch(() => {
        if (!controller.signal.aborted) { setError(true); setLoaded(true); }
      });
    return () => controller.abort();
  }, [client, registryId]);

  return <section className={styles.section}>
    <h2>Storage</h2>
    {!loaded ? <LoadingState testId="stamps-loading" message="Loading storage stamps…" />
      : error ? <ErrorState testId="stamps-error" message="We couldn't load storage stamps. Try again." />
        : stamps.length === 0 ? <EmptyState testId="stamps-empty" message="No storage stamps yet." />
          : <div className={styles.grid} data-testid="stamp-table">
            {stamps.map((stamp) => <Panel key={stamp.batchId}>
              <div className={styles.card} data-stamp-status={stamp.status}>
                <div className={styles.header}>
                  <h3>{stamp.label}{stamp.management ? " (management)" : ""}</h3>
                  <span className={styles[stamp.status]}>{stamp.status}</span>
                </div>
                <p className={styles.batchId}>{stamp.batchId}</p>
                <div className={styles.capacity}>
                  <span>Capacity</span>
                  <span>{formatStampUtilization(stamp)}</span>
                  <CapacityBar used={Math.round(stamp.capacityBytes * stamp.utilizationBps / 10000)} total={stamp.capacityBytes} />
                </div>
                <p className={styles.meta}>Expires <time dateTime={stamp.estimatedExpiryAt}>{stamp.estimatedExpiryAt}</time> · {stampExpiryCopy(stamp)}</p>
                {onTopUp && canTopUp ? <Button variant="secondary" aria-label={`Top up ${stamp.label}`} onClick={() => onTopUp(stamp)}>Top up</Button> : null}
              </div>
            </Panel>)}
          </div>}
  </section>;
}
