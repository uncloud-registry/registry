"use client";

import styles from "./TextField.module.css";
import { forwardRef } from "react";
import type { InputHTMLAttributes } from "react";

export interface TextFieldProps extends InputHTMLAttributes<HTMLInputElement> {
  readonly id: string;
  readonly label: string;
  readonly hint?: string;
  readonly error?: string | null;
}

/**
 * A labeled input. The label is always associated by id, and hints/errors are
 * wired through aria-describedby so assistive tech announces them. `name`,
 * `type`, and `autoComplete` are forwarded so password managers can recognise
 * and fill the field.
 *
 * The field is uncontrolled on purpose: React then never writes the typed
 * value back into the DOM `value` attribute, so a serialized DOM snapshot
 * cannot capture a password.
 */
export const TextField = forwardRef<HTMLInputElement, TextFieldProps>(function TextField(
  { id, label, hint, error, className, ...rest },
  ref,
) {
  const hintId = hint ? `${id}-hint` : undefined;
  const errorId = error ? `${id}-error` : undefined;
  const describedBy = [hintId, errorId].filter(Boolean).join(" ") || undefined;

  return (
    <div className={styles.field}>
      <label htmlFor={id}>{label}</label>
      {hint ? (
        <p className={styles.hint} id={hintId}>
          {hint}
        </p>
      ) : null}
      <input
        className={[styles.input, className].filter(Boolean).join(" ")}
        ref={ref}
        id={id}
        aria-invalid={error ? true : undefined}
        aria-describedby={describedBy}
        {...rest}
      />
      {error ? (
        <p className={styles.error} id={errorId}>
          {error}
        </p>
      ) : null}
    </div>
  );
});
