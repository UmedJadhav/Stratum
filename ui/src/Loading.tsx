/** Decorative placeholders: never interpreted as observed values or progress. */
export default function Loading({ label, rows = 4 }: { label: string; rows?: number }) {
  return <div className="loading-placeholder" aria-busy="true" aria-label={label}>
    <span className="sr-only">{label}</span>
    <div aria-hidden="true" className="skeleton-lines">{Array.from({ length: rows }, (_, i) => <div className="skeleton-row" key={i}><span className="skeleton skeleton-label"/><span className="skeleton skeleton-value"/></div>)}</div>
  </div>;
}
