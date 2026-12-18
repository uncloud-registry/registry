"use client";

import type { RegistrySummary } from "../../lib/api/types";
import { isResumableLifecycleState } from "../../lib/lifecycle";
import styles from "./RegistryCard.module.css";

export interface RegistryCardProps {
  readonly registry: RegistrySummary;
  readonly onNavigate: (path: string) => void;
}

export function registryRepositoriesPath(registryId: number): string {
  return `/registries/${registryId}/repositories`;
}

export function RegistryCard({ registry, onNavigate }: RegistryCardProps) {
  const href = registryRepositoriesPath(registry.id);
  const setupPath = `/registries/new?resume=${registry.id}`;
  return (
    <div className={styles.name}>
      <a
        className={styles.link}
        href={href}
        data-testid="registry-row-link"
        onClick={(event) => {
          event.preventDefault();
          onNavigate(href);
        }}
      >
        {registry.slug}
      </a>
      {isResumableLifecycleState(registry.lifecycleState) ? (
        <a
          className={styles.continue}
          href={setupPath}
          data-testid="registry-continue"
          onClick={(event) => {
            event.preventDefault();
            onNavigate(setupPath);
          }}
        >
          Continue setup
        </a>
      ) : null}
    </div>
  );
}
