import '@fontsource-variable/inter/wght.css';
import './style.css';

export const metadata = {
  title: 'Quillotana Chat · Melinka',
  robots: { index: false, follow: false },
};

// Run before first paint. FastAPI hashes the exported inline scripts for CSP.
const initialTheme = `(() => {
  let pref;
  try { pref = localStorage.getItem('qc.theme'); } catch {}
  const dark = pref === 'dark' || (pref !== 'light' && matchMedia('(prefers-color-scheme: dark)').matches);
  document.documentElement.dataset.theme = dark ? 'dark' : 'light';
})();`;

export default function Layout({children}) {
  return <html lang="es-CL" suppressHydrationWarning>
    <head><script dangerouslySetInnerHTML={{ __html: initialTheme }}/></head>
    <body>{children}</body>
  </html>;
}
