"use client";

import { useState } from "react";
import type { FormEvent } from "react";
import {
  validateRegistryEnsName,
  validateRegistryHost,
  validateRegistryName,
} from "../../lib/registry";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import { TextField } from "../ui/TextField";

export interface RegistryNameFields {
  readonly slug: string;
  readonly host: string;
  readonly ensName: string;
}

export interface NameStepProps {
  readonly busy: boolean;
  readonly error: string | null;
  readonly onSubmit: (fields: RegistryNameFields) => void;
}

/**
 * First wizard step. Collects and validates exactly the frozen
 * `RegistryCreateRequest` fields — `slug`, `host`, and `ensName` — and passes
 * the entered values through unchanged. No identifier is derived or
 * fabricated client-side.
 */
export function NameStep({ busy, error, onSubmit }: NameStepProps) {
  const [slug, setSlug] = useState("");
  const [host, setHost] = useState("");
  const [ensName, setEnsName] = useState("");
  const [fieldError, setFieldError] = useState<string | null>(null);

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    const slugError = validateRegistryName(slug);
    const hostError = validateRegistryHost(host);
    const ensError = validateRegistryEnsName(ensName);
    if (slugError !== null) {
      setFieldError(slugError);
      return;
    }
    if (hostError !== null) {
      setFieldError(hostError);
      return;
    }
    if (ensError !== null) {
      setFieldError(ensError);
      return;
    }
    setFieldError(null);
    onSubmit({ slug, host, ensName });
  }

  return (
    <section data-testid="wizard-name-step" aria-labelledby="wizard-name-heading">
      <h2 id="wizard-name-heading">Name your registry</h2>
      {error ? (
        <Callout tone="danger" testId="wizard-name-error">
          {error}
        </Callout>
      ) : null}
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
        <TextField
          id="registry-host"
          data-testid="wizard-host-input"
          label="Host"
          hint="The host this registry serves, up to 253 characters."
          value={host}
          onChange={(event) => {
            setHost(event.target.value);
            if (fieldError) setFieldError(null);
          }}
          autoComplete="off"
          spellCheck={false}
        />
        <TextField
          id="registry-ens"
          data-testid="wizard-ens-input"
          label="ENS name"
          hint="The ENS name for this registry, up to 253 characters."
          value={ensName}
          onChange={(event) => {
            setEnsName(event.target.value);
            if (fieldError) setFieldError(null);
          }}
          autoComplete="off"
          spellCheck={false}
        />
        <Button
          type="submit"
          variant="primary"
          data-testid="wizard-name-submit"
          disabled={busy}
          aria-busy={busy}
        >
          {busy ? "Creating…" : "Continue"}
        </Button>
      </form>
    </section>
  );
}
