const med = (a) => { const s = [...a].sort((x, y) => x - y), n = s.length >> 1; return s.length % 2 ? s[n] : (s[n - 1] + s[n]) / 2; };
// Median ratio 130/117 with a bootstrap 95% interval.
export function report(rows) { const by = {}; for (const r of rows) ((by[r.bench] ??= {})[r.v] ??= []).push(r.ms);
  for (const [k, g] of Object.entries(by)) { const a = g["117"], b = g["130"]; if (!a || !b) continue; const pick = (x) => med(x.map(() => x[(Math.random() * x.length) | 0]));
    const t = Array.from({ length: 4000 }, () => pick(b) / pick(a)).sort((x, y) => x - y); const p = (x) => ((x - 1) * 100).toFixed(1) + "%";
    console.log(`BENCH ${k} | n=${a.length}/${b.length} | 117 ${med(a).toFixed(2)} ms | 130 ${med(b).toFixed(2)} ms | ${p(med(b) / med(a))} [${p(t[100])}, ${p(t[3899])}]`); } }
