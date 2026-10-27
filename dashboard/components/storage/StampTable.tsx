"use client";
import { useEffect, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Stamp } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { formatStampUtilization, stampExpiryCopy } from "../../lib/storage";
import { Button } from "../ui/Button";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";
import { EmptyState } from "../ui/EmptyState";
export interface StampTableProps { readonly registryId: number; readonly client?: ApiClient; readonly onTopUp?: (stamp: Stamp) => void; readonly canTopUp?: boolean; }
export function StampTable({ registryId, client, onTopUp, canTopUp = false }: StampTableProps) { const [stamps, setStamps] = useState<Stamp[]>([]); const [loaded, setLoaded] = useState(false); const [error, setError] = useState(false); useEffect(() => { const c = new AbortController(); void (client ?? getDefaultClient()).call("listStamps", { pathParams: { registryId }, signal: c.signal }).then((r) => { setStamps(r.stamps); setLoaded(true); }).catch(() => { if (!c.signal.aborted) { setError(true); setLoaded(true); } }); return () => c.abort(); }, [client, registryId]); return <section data-testid="stamp-table"><h2>Storage</h2>{!loaded ? <LoadingState testId="stamps-loading" message="Loading storage stamps…" /> : error ? <ErrorState testId="stamps-error" message="We couldn't load storage stamps. Try again." /> : stamps.length === 0 ? <EmptyState testId="stamps-empty" message="No storage stamps yet." /> : <div className="table-scroll"><table><thead><tr><th>Stamp</th><th>Utilization</th><th>Expiry</th><th /></tr></thead><tbody>{stamps.map((stamp) => <tr key={stamp.batchId} data-stamp-status={stamp.status}><td>{stamp.label}{stamp.management ? " (management)" : ""}</td><td>{formatStampUtilization(stamp)}</td><td>{stampExpiryCopy(stamp)}</td><td>{onTopUp && canTopUp ? <Button variant="secondary" onClick={() => onTopUp(stamp)}>Top up</Button> : null}</td></tr>)}</tbody></table></div>}</section>; }
