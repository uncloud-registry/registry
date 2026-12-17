"use client";

import type { RegistrySummary } from "../../lib/api/types";
import { LifecycleState } from "../ui/LifecycleState";

export interface RegistryCardProps {
  readonly registry: RegistrySummary;
  readonly onNavigate: (path: string) => void;
}

export function registryRepositoriesPath(registryId: number): string {
  return `/registries/${registryId}/repositories`;
}

export function RegistryCard({ registry, onNavigate }: RegistryCardProps) {
  const href = registryRepositoriesPath(registry.id);
  return (
    <li className="registry-card" data-testid="registry-card" data-registry-id={registry.id}>
      <h2 className="registry-card__title">
        <a
          href={href}
          onClick={(event) => {
            event.preventDefault();
            onNavigate(href);
          }}
        >
          {registry.slug}
        </a>
      </h2>
      <p className="registry-card__meta">{registry.host}</p>
      {registry.ensName !== null ? <p className="registry-card__meta">{registry.ensName}</p> : null}
      <LifecycleState state={registry.lifecycleState} />
      <p className="registry-card__meta">
        Anonymous pull: {registry.anonymousPull ? "enabled" : "disabled"}
      </p>
    </li>
  );
}
