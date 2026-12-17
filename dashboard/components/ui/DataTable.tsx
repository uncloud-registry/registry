import type { ReactNode } from "react";
import styles from "./DataTable.module.css";

export interface DataColumn<T> { key: string; heading: string; cell: (row: T) => ReactNode }
export interface DataTableProps<T> {
  columns: readonly DataColumn<T>[];
  rows: readonly T[];
  rowKey: (row: T) => string;
  loading?: boolean;
  error?: string | null;
  emptyMessage: string;
}
export function DataTable<T>({ columns, rows, rowKey, loading, error, emptyMessage }: DataTableProps<T>) {
  const message = loading ? "Loading…" : error ?? (rows.length === 0 ? emptyMessage : null);
  return <div className={styles.scroll}><table className={styles.table}><thead><tr>{columns.map(c => <th key={c.key} scope="col">{c.heading}</th>)}</tr></thead><tbody>{message ? <tr><td colSpan={columns.length} role={error && !loading ? "alert" : "status"}>{message}</td></tr> : rows.map(row => <tr key={rowKey(row)}>{columns.map(c => <td key={c.key}>{c.cell(row)}</td>)}</tr>)}</tbody></table></div>;
}
