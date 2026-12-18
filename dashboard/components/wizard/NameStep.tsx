"use client";

import { useState } from "react";
import type { FormEvent } from "react";
import { validateRegistryName } from "../../lib/registry";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import { TextField } from "../ui/TextField";
import styles from "./NameStep.module.css";

export interface RegistryNameFields {
  readonly slug: string;
}

export interface NameStepProps {
  readonly busy: boolean;
  readonly error: string | null;
  readonly registryDomain: string;
  readonly ensSuffix: string | null;
  readonly namingError?: boolean;
  readonly onRetryNaming?: () => void;
  readonly onSubmit: (fields: RegistryNameFields) => void;
}

/**
 * First wizard step. Collects the registry name; the server derives host and
 * ENS name (contract 1.1.0).
 */
export function NameStep({ busy, error, registryDomain, ensSuffix, namingError, onRetryNaming, onSubmit }: NameStepProps) {
  const [slug, setSlug] = useState("");
  const [fieldError, setFieldError] = useState<string | null>(null);

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    const slugError = validateRegistryName(slug);
    if (slugError !== null) {
      setFieldError(slugError);
      return;
    }
    setFieldError(null);
    onSubmit({ slug });
  }

  return (
    <section className={styles.section} data-testid="wizard-name-step" aria-labelledby="wizard-name-heading">
      <h2 id="wizard-name-heading">Name your registry</h2>
      {error ? (
        <Callout tone="danger" testId="wizard-name-error">
          {error}
        </Callout>
      ) : null}
      {namingError ? <Callout tone="danger" testId="wizard-naming-error">Naming configuration unavailable. <Button type="button" onClick={onRetryNaming}>Retry</Button></Callout> : null}
      <form onSubmit={handleSubmit} noValidate>
        <TextField
          id="registry-name"
          data-testid="wizard-name-input"
          label="Registry name"
          hint="Lowercase letters, numbers, and hyphens. Starts and ends with a letter or number."
          error={fieldError}
          value={slug}
          onChange={(event) => {
            setSlug(event.target.value);
            if (fieldError) setFieldError(null);
          }}
          autoComplete="off"
          spellCheck={false}
        />
        <p className={styles.preview}>Host {slug ? `${slug}.${registryDomain}` : ""}</p>
        {ensSuffix && <p className={styles.preview}>ENS {slug ? `${slug}.${ensSuffix}` : ""}</p>}
        <Button
          type="submit"
          variant="primary"
          data-testid="wizard-name-submit"
          disabled={busy}
          aria-busy={busy}
        >
          {busy ? "Loading…" : "Continue"}
        </Button>
      </form>
    </section>
  );
}
