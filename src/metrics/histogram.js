/**
 * A process-local Prometheus histogram with one label. Observations go into cumulative buckets
 * (`le`), plus `_sum` and `_count`, per label value; the text exposition is what `/metrics` prints.
 */
export class Histogram {
  /**
   * @param {string} name   Metric name, without a suffix.
   * @param {string} help
   * @param {string} label  Label name (`queue`).
   * @param {number[]} buckets  Upper bounds, ascending; `+Inf` is implied.
   */
  constructor(name, help, label, buckets) {
    this.name = name;
    this.help = help;
    this.label = label;
    this.buckets = buckets;
    /** @type {Map<string, { counts: number[], sum: number, count: number }>} */
    this.series = new Map();
  }

  /** @param {string} value Label value. @param {number} x Observation (seconds). */
  observe(value, x) {
    let s = this.series.get(value);
    if (!s) { s = { counts: this.buckets.map(() => 0), sum: 0, count: 0 }; this.series.set(value, s); }
    for (let i = 0; i < this.buckets.length; i++) if (x <= this.buckets[i]) s.counts[i]++;
    s.sum += x;
    s.count++;
  }

  /** Prometheus text lines; empty when nothing was observed yet. */
  lines() {
    if (this.series.size === 0) return [];
    const esc = (/** @type {string} */ v) => v.replace(/[\\"\n]/g, '\\$&');
    /** @type {string[]} */
    const out = [`# HELP ${this.name} ${this.help}`, `# TYPE ${this.name} histogram`];
    for (const [value, s] of this.series) {
      const l = `${this.label}="${esc(value)}"`;
      this.buckets.forEach((b, i) => out.push(`${this.name}_bucket{${l},le="${b}"} ${s.counts[i]}`));
      out.push(`${this.name}_bucket{${l},le="+Inf"} ${s.count}`, `${this.name}_sum{${l}} ${s.sum}`, `${this.name}_count{${l}} ${s.count}`);
    }
    return out;
  }
}
