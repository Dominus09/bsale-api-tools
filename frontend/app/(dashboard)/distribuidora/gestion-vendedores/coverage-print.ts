// The report is a direct child of body, outside of the dashboard's scrolling layout.
export const printStyles = `
#coverage-report {display:none}
@media print {
  @page coverage {size:A4 portrait; margin:13mm 13mm 12mm}
  body > *:not(#coverage-report) {display:none !important}
  html, body {height:auto!important;overflow:visible!important;background:white!important;margin:0!important;padding:0!important;color-scheme:light}
  #coverage-report {
    --ink:#172336; --muted:#46566b; --accent:#ad1639; --rule:#d4dce3;
    page:coverage; display:block; color:var(--ink); background:white;
    font:10pt/1.35 var(--coverage-font, Arial),sans-serif; font-variant-numeric:tabular-nums;
    overflow-wrap:anywhere; -webkit-print-color-adjust:exact; print-color-adjust:exact
  }
  #coverage-report * {box-sizing:border-box}
  #coverage-report :is(h1,h2,h3,p) {margin:0; padding:0; line-height:1.28}
  #coverage-report :is(b,strong,h1,h2,h3,th) {font-weight:700}
  #coverage-report h1 {font-size:24pt;letter-spacing:-.045em;margin-top:5.5mm}
  #coverage-report h2 {font-size:14pt;letter-spacing:-.03em}
  #coverage-report h3 {font-size:10.5pt;margin-bottom:1.5mm}
  #coverage-report :is(h1,h2,h3,.cr-section) {break-after:avoid}
  #coverage-report :is(.cr-lead,.cr-focus,.cr-method,.cr-source,tr) {break-inside:avoid}
  #coverage-report .cr-brand, #coverage-report .cr-section {display:flex;justify-content:space-between;align-items:center;gap:3mm}
  #coverage-report .cr-brand {border-bottom:1.4pt solid var(--ink);padding:0 0 3mm;color:var(--muted);font-size:9pt}
  #coverage-report .cr-brand > div:first-child {display:flex;align-items:center;gap:2mm}
  #coverage-report .cr-brand img {width:11.5mm;height:11.5mm;border-radius:2mm}
  #coverage-report .cr-brand b {color:var(--ink);font-size:14pt;letter-spacing:-.03em}
  #coverage-report .cr-brand span {font-size:9.5pt;border-left:1px solid #b8c1cd;padding-left:2.5mm}
  #coverage-report .cr-brand > div:last-child {font-size:9pt;font-weight:700;text-align:right;color:var(--accent);letter-spacing:.04em;text-transform:uppercase}
  #coverage-report .cr-period {font-size:10.5pt;color:var(--muted);margin-top:1mm}
  #coverage-report .cr-period span {padding:0 1.5mm}
  #coverage-report .cr-warning {border-left:2pt solid #ba7200;padding:2mm 3mm;margin-top:3mm;color:#774600;font-size:9pt}
  #coverage-report .cr-lead {margin:6mm 0 7mm;background:#f2f5f8;border-radius:3mm;padding:5mm 5.5mm}
  #coverage-report .cr-label {font-size:8.2pt;letter-spacing:.13em;text-transform:uppercase;font-weight:700;color:var(--accent)}
  #coverage-report .cr-lead h2 {font-size:16pt;margin:1.4mm 0 1mm}
  #coverage-report .cr-lead em {font-style:normal;color:var(--accent)}
  #coverage-report .cr-lead p {color:var(--muted);font-size:9.5pt;margin-bottom:4mm}
  #coverage-report .cr-compare {display:grid;grid-template-columns:21mm 61mm 1fr 16mm;align-items:center;gap:2mm;font-size:9.3pt;margin-top:2mm}
  #coverage-report .cr-compare strong {text-align:right;font-size:10.6pt}
  #coverage-report .cr-track, #coverage-report .cr-track div {height:3mm;border-radius:1.5mm;background:#dce2e9}
  #coverage-report .cr-track div {background:#526e88}
  #coverage-report .cr-compare:last-child .cr-track div {background:var(--accent)}
  #coverage-report .cr-section strong {font-size:9pt;color:var(--muted)}
  #coverage-report table {border-collapse:collapse;table-layout:fixed;width:100%;margin-top:3mm;font-size:10.5pt}
  #coverage-report thead {display:table-header-group}
  #coverage-report :is(td,th) {padding:3mm 1mm;text-align:right;border-bottom:1px solid var(--rule);vertical-align:middle}
  #coverage-report th:first-child {text-align:left;padding-left:0}
  #coverage-report tr > :last-child {padding-right:0;white-space:nowrap}
  #coverage-report thead th {font-size:8.5pt;color:var(--muted);padding:2mm 1mm;border-bottom:1pt solid var(--ink)}
  #coverage-report .cr-owners th:first-child {width:39%}
  #coverage-report .cr-owners th:last-child {width:20%}
  #coverage-report .cr-owners th:nth-child(2) {width:8%}
  #coverage-report .cr-owners th > span {display:block;color:var(--muted);font-size:8.9pt;font-weight:400;margin-top:.75mm}
  #coverage-report .cr-sector {display:inline-block;max-width:100%;white-space:pre-wrap}
  #coverage-report tbody :is(td,th) {color:var(--ink)}
  #coverage-report tbody td.cr-emphasis {font-weight:700;color:var(--accent)}
  #coverage-report .cr-total > * {font-weight:700;border-top:1pt solid var(--ink);border-bottom:0;padding:2.6mm 1mm}
  #coverage-report .cr-focus {display:flex;align-items:center;gap:4mm;padding:3mm 4mm;margin:3mm 0 5mm;background:#fbf1f3;border-left:2.5pt solid var(--accent)}
  #coverage-report .cr-focus > b {flex:0 0 27%;color:var(--accent)}
  #coverage-report .cr-method {font-size:8.9pt;color:var(--muted);margin-top:4mm}
  #coverage-report .cr-method :is(h3,b) {color:var(--ink)}
  #coverage-report .cr-method p+p {margin-top:1.2mm}
  #coverage-report .cr-source {margin-top:4mm;padding-top:2.6mm;font-size:8pt;border-top:1px solid var(--rule);color:var(--muted)}
  #coverage-report .cr-source p+p {margin-top:.6mm}
  #coverage-report .cr-appendix {break-before:page}
  #coverage-report .cr-appendix h2 {margin:2mm 0}
  #coverage-report .cr-appendix table {font-size:8.5pt}
  #coverage-report .cr-appendix :is(td,th) {text-align:left;padding:2mm 1mm}
  #coverage-report .cr-appendix tr > :first-child {width:19%}
  #coverage-report .cr-appendix tr > :nth-child(5) {width:9%;text-align:center}
  #coverage-report .cr-appendix tr > :nth-child(6) {width:15%;white-space:nowrap}
  #coverage-report .cr-appendix tr > :last-child {width:16%;text-align:right}
}
`
