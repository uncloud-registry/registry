"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Repository, Tag, TagPage } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { Button } from "../ui/Button";
import { CommandBox } from "../ui/CommandBox";
import { EmptyState } from "../ui/EmptyState";
import { ErrorState } from "../ui/ErrorState";
import { Icon } from "../ui/Icon";
import { LoadingState } from "../ui/LoadingState";
import { formatTimestamp } from "../../lib/dates";
import styles from "./RepositoryPage.module.css";

export interface RepositoryPageProps {
  readonly registryId: number;
  readonly repositoryName: string;
  readonly client?: ApiClient;
}

function formatSize(bytes: number): string {
  if (bytes < 1000) return `${bytes} B`;
  if (bytes < 1_000_000) return `${Number((bytes / 1000).toFixed(1))} KB`;
  if (bytes < 1_000_000_000) return `${Number((bytes / 1_000_000).toFixed(1))} MB`;
  return `${Number((bytes / 1_000_000_000).toFixed(1))} GB`;
}

export function RepositoryPage({ registryId, repositoryName, client }: RepositoryPageProps) {
  const [host, setHost] = useState("");
  const [repository, setRepository] = useState<Repository | null>(null);
  const [tags, setTags] = useState<Tag[]>([]);
  const [updatedAt, setUpdatedAt] = useState<string | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [loaded, setLoaded] = useState(false);
  const [error, setError] = useState(false);
  const [moreError, setMoreError] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [copiedTag, setCopiedTag] = useState<string | null>(null);
  const requestId = useRef(0);

  const load = useCallback(() => {
    const current = ++requestId.current;
    const api = client ?? getDefaultClient();
    setLoaded(false);
    setError(false);
    void Promise.all([
      api.call("getRegistry", { pathParams: { registryId } }),
      api.call("listRepositories", { pathParams: { registryId } }),
      api.call("listRepositoryTags", { pathParams: { registryId, repoName: repositoryName }, query: { limit: 50 } }),
    ]).then(([detail, list, page]) => {
      if (current !== requestId.current) return;
      setHost(detail.registry.host);
      setRepository(list.repositories.find((item) => item.name === repositoryName) ?? null);
      setTags(page.tags);
      setUpdatedAt(page.repoUpdatedAt);
      setCursor(page.nextCursor);
      setLoaded(true);
    }).catch(() => {
      if (current !== requestId.current) return;
      setError(true);
      setLoaded(true);
    });
  }, [client, registryId, repositoryName]);

  useEffect(() => {
    let cancelled = false;
    void Promise.resolve().then(() => { if (!cancelled) load(); });
    return () => { cancelled = true; requestId.current += 1; };
  }, [load]);

  function loadMore() {
    if (!cursor || loadingMore) return;
    const current = requestId.current;
    const nextCursor = cursor;
    setLoadingMore(true);
    setMoreError(false);
    const api = client ?? getDefaultClient();
    void api.call("listRepositoryTags", { pathParams: { registryId, repoName: repositoryName }, query: { limit: 50, cursor: nextCursor } })
      .then((page: TagPage) => {
        if (current !== requestId.current) return;
        setTags((previous) => [...previous, ...page.tags]);
        setUpdatedAt(page.repoUpdatedAt);
        setCursor(page.nextCursor);
        setLoadingMore(false);
      }).catch(() => {
        if (current !== requestId.current) return;
        setMoreError(true);
        setLoadingMore(false);
      });
  }

  async function copyTag(tag: string) {
    const current = requestId.current;
    try {
      await navigator.clipboard.writeText(`docker pull ${host}/${repositoryName}:${tag}`);
      if (current === requestId.current) setCopiedTag(tag);
    } catch { if (current === requestId.current) setCopiedTag(null); }
  }

  const lastPush = repository ? repository.lastPushAt : updatedAt;
  const tagCount = repository?.tagCount ?? tags.length;
  return <section className={styles.page} data-testid="repository-page">
    {loaded && !error ? <div className={styles.summary}>
      <span className={styles.badge}>{repository?.mode === "dedicated" ? "Dedicated" : "Management"}</span>
      <span>{tagCount} {tagCount === 1 ? "tag" : "tags"}</span>
      <span>Last push: {lastPush ? <time dateTime={lastPush} title={lastPush}>{formatTimestamp(lastPush)}</time> : tagCount > 0 ? "Unknown" : "Never"}</span>
    </div> : null}
    {!loaded ? <LoadingState message="Loading repository…" testId="tags-loading" /> : error ? <ErrorState testId="tags-error" message="We couldn't load this repository. Try again." retry={load} /> : <div className={styles.layout}>
      <div className={styles.tags}>
        <h2>Tags</h2>
        {tags.length === 0 ? <EmptyState testId="tags-empty" message="No tags yet. Use the commands to push your first image." /> : <div className={styles.scroll}><table className={styles.table}><thead><tr><th>Tag</th><th>Digest</th><th>Size</th><th><span className="visually-hidden">Pull command</span></th></tr></thead><tbody>{tags.map((tag) => <tr key={tag.tag}>
          <td>{tag.tag}</td><td className={styles.digest} title={tag.digest}>{tag.digest.slice(0, 19)}…</td><td>{tag.platform === "multi" ? <span className={styles.badge}>multi</span> : tag.sizeBytes === null ? "—" : formatSize(tag.sizeBytes)}</td>
          <td><button className={styles.copy} data-testid={`tag-copy-${tag.tag}`} type="button" onClick={() => void copyTag(tag.tag)} aria-label={`Copy pull command for ${tag.tag}`}><Icon name={copiedTag === tag.tag ? "check" : "copy"} /></button></td>
        </tr>)}</tbody></table></div>}
        <span className="visually-hidden" aria-live="polite">{copiedTag ? `Copied ${copiedTag} pull command` : ""}</span>
        {cursor ? <div className={styles.more}><Button variant="secondary" data-testid="tags-load-more" onClick={loadMore} disabled={loadingMore}>{loadingMore ? "Loading…" : "Load more"}</Button>{moreError ? <p role="alert">Couldn&apos;t load more tags. Try again.</p> : null}</div> : null}
      </div>
      <aside className={styles.panel} aria-label="Use this repository">
        <h2>Use this repository</h2>
        <CommandBox label="Pull" value={`docker pull ${host}/${repositoryName}:latest`} />
        <CommandBox label="Login" value={`docker login ${host}`} />
        <CommandBox label="Push" value={`docker push ${host}/${repositoryName}:TAG`} />
      </aside>
    </div>}
  </section>;
}
