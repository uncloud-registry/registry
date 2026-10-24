"use client";

import { useState } from "react";
import type { FormEvent } from "react";
import { validateRegistryName } from "../../lib/registry";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import { TextField } from "../ui/TextField";

export interface NameStepProps {
  readonly busy: boolean;
  readonly error: string | null;
  readonly onSubmit: (name: string) => void;
}

/**
 * First wizard step. Validates the registry name against exactly the frozen
 * contract slug grammar/limits; the host and ENS name are derived by the
 * wizard from this name, never collected as separate free-form inputs.
 */
export function NameStep({ busy, error, onSubmit }: NameStepProps) {
  const [name, setName] = useState("");
  const [fieldError, setFieldError] = useState<string | null>(null);

  function handleSubmit(event: FormEvent<HTMLFormElement>): void {
    event.preventDefault();
    const validation = validateRegistryName(name);
    if (validation !== null) {
      setFieldError(validation);
      return;
    }
    setFieldError(null);
    onSubmit(name);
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
          value={name}
          onChange={(event) => {
            setName(event.target.value);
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
