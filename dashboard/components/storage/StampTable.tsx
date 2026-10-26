"use client";
import { useEffect, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Stamp } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { formatStampUtilization, stampExpiryCopy } from "../../lib/storage";
import { Button } from "../ui/Button";
export interface StampTableProps { readonly registryId: number; readonly client?: ApiClient; readonly onTopUp?: (stamp: Stamp) => void; readonly canTopUp?: boolean; }
export function StampTable({ registryId, client, onTopUp, canTopUp = false }: StampTableProps) { const [stamps, setStamps] = useState<Stamp[]>([]); const [error, setError] = useState(false); useEffect(() => { const c = new AbortController(); void (client ?? getDefaultClient()).call("listStamps", { pathParams: { registryId }, signal: c.signal }).then((r) => setStamps(r.stamps)).catch(() => setError(true)); return () => c.abort(); }, [client, registryId]); return <section data-testid="stamp-table"><h2>Storage</h2>{error ? <p role="alert">We couldn&apos;t load storage stamps. Try again.</p> : null}<table><thead><tr><th>Stamp</th><th>Utilization</th><th>Expiry</th><th /></tr></thead><tbody>{stamps.map((stamp) => <tr key={stamp.batchId} data-stamp-status={stamp.status}><td>{stamp.label}{stamp.management ? " (management)" : ""}</td><td>{formatStampUtilization(stamp)}</td><td>{stampExpiryCopy(stamp)}</td><td>{onTopUp && canTopUp ? <Button variant="secondary" onClick={() => onTopUp(stamp)}>Top up</Button> : null}</td></tr>)}</tbody></table></section>; }
