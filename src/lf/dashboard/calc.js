// Pure calculations behind the dashboard's controls (D-042). Inlined into the page by
// lf.dashboard.page; tested with node in tests/test_dashboard.py against hand-checked values
// and against the Python results (lf.stress.cost, lf.validate.stats).
const LF = (() => {
  "use strict";
  const DAYS_TOLERANCE = 1e-9; // lf.stress.cost.DAYS_TOLERANCE

  // ---------------------------------------------------------------- cost model (Appendix A)
  // Cost of selling size x ADV0, as a fraction of the position, when sigma = k sigma0 and
  // ADV = (1 - s) ADV0: 0.5 S + Y k sigma0 sqrt(size / (1 - s)) (lf.stress.sensitivity.event_cost).
  function cost(S, sigma0, size, k, s, Y) {
    return 0.5 * S + Y * (k * sigma0) * Math.sqrt(size / (1 - s));
  }
  // Trading days to sell size x ADV0 at participation p of the stressed ADV (lf.stress.grid).
  function days(size, p, s) {
    return Math.ceil(size / (1 - s) / p - DAYS_TOLERANCE);
  }

  // ---------------------------------------------------------------- summaries
  const finite = v => typeof v === "number" && Number.isFinite(v);
  // Linear interpolation between order statistics (numpy's default quantile method).
  function quantile(values, q) {
    const a = Float64Array.from(values.filter(finite)).sort();
    if (!a.length) return null;
    const pos = (a.length - 1) * q, lo = Math.floor(pos), hi = Math.ceil(pos);
    return a[lo] + (a[hi] - a[lo]) * (pos - lo);
  }
  const median = values => quantile(values, 0.5);
  const mean = values => {
    const a = values.filter(finite);
    return a.length ? a.reduce((x, y) => x + y, 0) / a.length : null;
  };
  // The (x, y) pairs where both are finite numbers (pandas dropna on both columns).
  function pairs(x, y) {
    const a = [], b = [], keep = [];
    for (let i = 0; i < x.length; i++) {
      if (finite(x[i]) && finite(y[i])) { a.push(x[i]); b.push(y[i]); keep.push(i); }
    }
    return {x: a, y: b, index: keep};
  }

  // ---------------------------------------------------------------- rank correlation
  // Ranks 1..n, ties get their average rank (scipy.stats.rankdata "average").
  function rank(values) {
    const n = values.length, order = Array.from({length: n}, (_, i) => i);
    order.sort((i, j) => values[i] - values[j]);
    const r = new Float64Array(n);
    for (let g = 0; g < n;) {
      let h = g;
      while (h + 1 < n && values[order[h + 1]] === values[order[g]]) h++;
      const avg = (g + h) / 2 + 1;
      for (let m = g; m <= h; m++) r[order[m]] = avg;
      g = h + 1;
    }
    return r;
  }
  // Pearson correlation with integer weights w (copies of each pair); w omitted = all 1.
  function pearson(x, y, w) {
    let sw = 0, sx = 0, sy = 0;
    for (let i = 0; i < x.length; i++) { const c = w ? w[i] : 1; sw += c; sx += c * x[i]; sy += c * y[i]; }
    const mx = sx / sw, my = sy / sw;
    let sxy = 0, sxx = 0, syy = 0;
    for (let i = 0; i < x.length; i++) {
      const c = w ? w[i] : 1, dx = x[i] - mx, dy = y[i] - my;
      sxy += c * dx * dy; sxx += c * dx * dx; syy += c * dy * dy;
    }
    return sxx > 0 && syy > 0 ? sxy / Math.sqrt(sxx * syy) : NaN;
  }
  // Spearman rho = Pearson correlation of the average ranks (scipy.stats.spearmanr).
  function spearman(x, y) {
    return pearson(rank(x), rank(y));
  }
  // Seeded uniform [0, 1) generator, so a shared link always shows the same interval.
  function mulberry32(seed) {
    let a = seed >>> 0;
    return () => {
      a = (a + 0x6d2b79f5) >>> 0;
      let t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }
  // Ranks of a resample in which index j appears counts[j] times: copies share their tie
  // group's average rank. `order` sorts the values once, so each resample costs O(n).
  function weightedRanks(values, order, counts) {
    const r = new Float64Array(values.length);
    let placed = 0;
    for (let g = 0; g < order.length;) {
      let h = g, total = 0;
      while (h < order.length && values[order[h]] === values[order[g]]) { total += counts[order[h]]; h++; }
      const avg = placed + (total + 1) / 2;
      for (let m = g; m < h; m++) r[order[m]] = avg;
      placed += total;
      g = h;
    }
    return r;
  }
  // Spearman rho of nBoot resamples of the stocks (with replacement), drawn with mulberry32.
  function bootstrapDraws(x, y, nBoot, seed) {
    const n = x.length, rng = mulberry32(seed), out = new Float64Array(nBoot);
    const ox = Array.from({length: n}, (_, i) => i).sort((i, j) => x[i] - x[j]);
    const oy = Array.from({length: n}, (_, i) => i).sort((i, j) => y[i] - y[j]);
    const counts = new Float64Array(n);
    for (let b = 0; b < nBoot; b++) {
      counts.fill(0);
      for (let i = 0; i < n; i++) counts[Math.floor(rng() * n)] += 1;
      out[b] = pearson(weightedRanks(x, ox, counts), weightedRanks(y, oy, counts), counts);
    }
    return out;
  }
  // Spearman rho with a percentile bootstrap interval, as lf.validate.stats.spearman_ci
  // (which uses numpy's generator: the interval agrees up to resampling noise).
  function spearmanCI(x, y, nBoot = 1000, seed = 20261130, alpha = 0.05) {
    const n = x.length;
    if (n < 3) return {estimate: null, lo: null, hi: null, n};
    const boot = Array.from(bootstrapDraws(x, y, nBoot, seed));
    return {estimate: spearman(x, y), lo: quantile(boot, alpha / 2), hi: quantile(boot, 1 - alpha / 2), n};
  }

  // ---------------------------------------------------------------- deciles
  // Mean target per score decile, decile q = highest scores: pd.qcut(score.rank("first"), q)
  // as lf.validate.stats.deciles. Ties in the score keep their input order.
  function deciles(score, target, q = 10) {
    const n = score.length;
    const order = Array.from({length: n}, (_, i) => i).sort((i, j) => score[i] - score[j] || i - j);
    const sum = new Float64Array(q), cnt = new Float64Array(q);
    order.forEach((i, pos) => {
      const r = pos + 1;
      let d = 1;
      while (d < q && r > 1 + (n - 1) * (d / q)) d++;
      sum[d - 1] += target[i];
      cnt[d - 1] += 1;
    });
    return Array.from({length: q}, (_, k) => ({decile: k + 1, n: cnt[k], mean: cnt[k] ? sum[k] / cnt[k] : null}));
  }

  return {DAYS_TOLERANCE, cost, days, quantile, median, mean, pairs, rank, pearson, spearman,
          mulberry32, weightedRanks, bootstrapDraws, spearmanCI, deciles};
})();
if (typeof module !== "undefined") module.exports = LF;
