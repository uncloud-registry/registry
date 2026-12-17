"use client";

import { useState } from "react";
import { Icon } from "./Icon";
import styles from "./CommandBox.module.css";

export function CommandBox({ value, label }: { readonly value: string; readonly label: string }) {
  return <CommandLine key={value} value={value} label={label} />;
}

function CommandLine({ value, label }: { readonly value: string; readonly label: string }) {
  const [copied, setCopied] = useState(false);
  async function copy() {
    try { await navigator.clipboard.writeText(value); setCopied(true); } catch { setCopied(false); }
  }
  return <div className={styles.container}><span className={styles.label}>{label}</span><div className={styles.box}><span className={styles.value} title={value}>{value}</span><button className={styles.copy} type="button" onClick={copy} aria-label={`Copy ${label}`}><Icon name={copied ? "check" : "copy"} /></button><span className={styles.announcement} aria-live="polite">{copied ? "Copied" : ""}</span></div></div>;
}
